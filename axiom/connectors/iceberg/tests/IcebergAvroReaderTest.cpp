/*
 * Copyright (c) Meta Platforms, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "axiom/connectors/iceberg/IcebergAvroReader.h"

#include <algorithm>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <regex>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <nanoarrow/nanoarrow.hpp>
#include <avro/Compiler.hh>
#include <avro/DataFile.hh>
#include <avro/Decoder.hh>
#include <avro/Generic.hh>
#include <avro/Stream.hh>

#include "iceberg/encryption/encrypted_file.h"
#include "iceberg/encryption/encryption_manager.h"
#include "iceberg/encryption/in_memory_kms.h"
#include "iceberg/encryption/standard_encryption_manager.h"
#include "iceberg/expression/expressions.h"
#include "iceberg/expression/literal.h"
#include "iceberg/expression/manifest_evaluator.h"
#include "iceberg/file_io.h"
#include "iceberg/file_reader.h"
#include "iceberg/inheritable_metadata.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/name_mapping.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/table_metadata.h"
#include "iceberg/table_properties.h"
#include "iceberg/transform.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/partition_value_util.h"
#include "iceberg/util/uuid.h"

namespace iceberg {
// Match the test clock used by iceberg-cpp's StandardEncryptionManager tests.
struct StandardEncryptionManagerTestAccess {
  static void SetTimeShift(
      StandardEncryptionManager& manager,
      std::chrono::milliseconds shift) {
    std::lock_guard lock(manager.mutex_);
    manager.test_time_shift_ = shift;
  }
};
} // namespace iceberg

namespace facebook::axiom::connector::iceberg {
namespace {

constexpr int32_t kPartitionValue = 1234;
constexpr std::string_view kManifestPath = "manifest.avro";
constexpr std::string_view kDataFilePath = "data.parquet";

using ManifestBytes = std::shared_ptr<const std::vector<uint8_t>>;

class ManifestStream final : public ::iceberg::SeekableInputStream {
 public:
  explicit ManifestStream(
      ManifestBytes bytes,
      std::shared_ptr<int> closeCount = nullptr)
      : bytes_(std::move(bytes)), closeCount_(std::move(closeCount)) {}

  ::iceberg::Result<int64_t> Position() const override {
    return position_;
  }

  ::iceberg::Status Seek(int64_t position) override {
    if (position < 0 || std::cmp_greater(position, bytes_->size())) {
      return ::iceberg::IOError("Invalid manifest position {}", position);
    }
    position_ = position;
    return {};
  }

  ::iceberg::Result<int64_t> Read(std::span<std::byte> out) override {
    const auto remaining = std::as_bytes(std::span(*bytes_)).subspan(position_);
    const auto size = std::min(out.size(), remaining.size());
    std::ranges::copy(remaining.first(size), out.begin());
    position_ += size;
    return size;
  }

  ::iceberg::Status ReadFully(int64_t position, std::span<std::byte> out)
      override {
    ICEBERG_RETURN_UNEXPECTED(Seek(position));
    ICEBERG_ASSIGN_OR_RAISE(auto size, Read(out));
    if (!std::cmp_equal(size, out.size())) {
      return ::iceberg::IOError("Incomplete manifest read");
    }
    return {};
  }

  ::iceberg::Status Close() override {
    if (closeCount_) {
      ++*closeCount_;
    }
    return {};
  }

 private:
  ManifestBytes bytes_;
  std::shared_ptr<int> closeCount_;
  int64_t position_{0};
};

class ManifestInputFile final : public ::iceberg::InputFile {
 public:
  ManifestInputFile(
      ManifestBytes bytes,
      std::string location,
      std::shared_ptr<int> closeCount = nullptr)
      : bytes_(std::move(bytes)),
        location_(std::move(location)),
        closeCount_(std::move(closeCount)) {}

  std::string_view location() const override {
    return location_;
  }

  ::iceberg::Result<int64_t> Size() const override {
    return bytes_->size();
  }

  ::iceberg::Result<std::unique_ptr<::iceberg::SeekableInputStream>> Open()
      override {
    return std::make_unique<ManifestStream>(bytes_, closeCount_);
  }

 private:
  ManifestBytes bytes_;
  std::string location_;
  std::shared_ptr<int> closeCount_;
};

class ManifestFileIO final : public ::iceberg::FileIO {
 public:
  explicit ManifestFileIO(
      ManifestBytes bytes,
      std::string_view location = kManifestPath,
      std::shared_ptr<int> closeCount = nullptr)
      : bytes_(std::move(bytes)),
        location_(location),
        closeCount_(std::move(closeCount)) {}

  ::iceberg::Result<std::unique_ptr<::iceberg::InputFile>> NewInputFile(
      std::string path) override {
    if (path != location_) {
      return ::iceberg::IOError("Unexpected fixture path {}", path);
    }
    return std::make_unique<ManifestInputFile>(
        bytes_, std::move(path), closeCount_);
  }

 private:
  ManifestBytes bytes_;
  std::string location_;
  std::shared_ptr<int> closeCount_;
};

class IcebergAvroReaderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    registerIcebergManifestReaders();
  }
};

ManifestBytes writeAvro(
    const char* schemaJson,
    const std::vector<std::string_view>& records,
    const avro::Metadata& metadata = {},
    avro::Codec codec = avro::NULL_CODEC) {
  const auto schema = avro::compileJsonSchemaFromString(schemaJson);
  auto stream = avro::memoryOutputStream();
  auto* output = stream.get();
  avro::DataFileWriter<avro::GenericDatum> writer(
      std::move(stream), schema, 16 * 1024, codec, metadata);
  for (auto record : records) {
    auto input = avro::memoryInputStream(
        reinterpret_cast<const uint8_t*>(record.data()), record.size());
    auto decoder = avro::jsonDecoder(schema);
    decoder->init(*input);
    avro::GenericDatum datum(schema);
    avro::GenericReader::read(*decoder, datum);
    writer.write(datum);
  }
  writer.flush();
  return avro::snapshot(*output);
}

// The partition field uses a plain Avro int so it can also exercise legacy
// day partitions and historical identity partitions with a dropped source.
constexpr char kManifestSchema[] = R"({
  "type": "record",
  "name": "manifest_entry",
  "fields": [
    {"name": "status", "type": "int", "field-id": 0},
    {"name": "data_file", "field-id": 2, "type": {
      "type": "record",
      "name": "data_file",
      "fields": [
        {"name": "file_path", "type": "string", "field-id": 100},
        {"name": "file_format", "type": "string", "field-id": 101},
        {"name": "partition", "field-id": 102, "type": {
          "type": "record",
          "name": "partition",
          "fields": [{"name": "part", "type": "int", "field-id": 1000}]
        }},
        {"name": "record_count", "type": "long", "field-id": 103},
        {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
        {"name": "value_counts", "field-id": 109, "type": ["null", {
          "type": "array", "logicalType": "map",
          "items": {"type": "record", "name": "value_count", "fields": [
            {"name": "key", "type": "int", "field-id": 119},
            {"name": "value", "type": "long", "field-id": 120}
          ]}
        }]},
        {"name": "split_offsets", "field-id": 132, "type": ["null", {
          "type": "array", "element-id": 133, "items": "long"
        }]}
      ]
    }}
  ]
})";

constexpr char kManifestRecord[] = R"({
  "status": 1,
  "data_file": {
    "file_path": "data.parquet",
    "file_format": "PARQUET",
    "partition": {"part": 1234},
    "record_count": 12,
    "file_size_in_bytes": 128,
    "value_counts": {"array": [{"key": 1, "value": 12}, {"key": 2, "value": 12}]},
    "split_offsets": {"array": [4, 64]}
  }
})";

constexpr char kManifestListSchema[] = R"({
  "type": "record",
  "name": "manifest_file",
  "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "field-id": 504},
    {"name": "sequence_number", "type": "long", "field-id": 515},
    {"name": "content", "type": "int", "field-id": 517},
    {"name": "partitions", "field-id": 507, "type": ["null", {
      "type": "array",
      "element-id": 508,
      "items": {"type": "record", "name": "partition_summary", "fields": [
        {"name": "contains_null", "type": "boolean", "field-id": 509},
        {"name": "lower_bound", "type": ["null", "bytes"], "field-id": 510},
        {"name": "upper_bound", "type": ["null", "bytes"], "field-id": 511}
      ]}
    }]}
  ]
})";

::iceberg::Result<std::unique_ptr<::iceberg::ManifestReader>>
makeManifestReader(
    ManifestBytes bytes,
    std::shared_ptr<::iceberg::Schema> schema,
    std::shared_ptr<::iceberg::PartitionSpec> spec) {
  ::iceberg::ManifestFile manifest;
  manifest.manifest_path = kManifestPath;
  manifest.manifest_length = bytes->size();
  manifest.added_snapshot_id = 1;
  return ::iceberg::ManifestReader::Make(
      manifest,
      std::make_shared<ManifestFileIO>(std::move(bytes)),
      std::move(schema),
      std::move(spec));
}

void expectPartition(
    std::shared_ptr<::iceberg::Schema> schema,
    std::shared_ptr<::iceberg::Transform> transform,
    const ::iceberg::Literal& expected,
    ManifestBytes bytes) {
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema,
      /*spec_id=*/0,
      {{/*source_id=*/1, /*field_id=*/1000, "part", std::move(transform)}},
      /*allow_missing_fields=*/true);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;

  auto reader =
      makeManifestReader(std::move(bytes), std::move(schema), std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;

  auto entries = (*reader)->LiveEntries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 1);
  ASSERT_TRUE(entries->front().data_file);
  EXPECT_EQ(entries->front().data_file->file_path, kDataFilePath);
  const auto& partition = entries->front().data_file->partition;
  ASSERT_EQ(partition.num_fields(), 1);
  auto value = partition.ValueAt(0);
  ASSERT_TRUE(value.has_value()) << value.error().message;
  const auto& partitionValue = value->get();
  EXPECT_EQ(partitionValue.type()->type_id(), expected.type()->type_id());
  if (expected.IsNull()) {
    EXPECT_TRUE(partitionValue.IsNull());
  } else {
    EXPECT_EQ(partitionValue, expected);
  }

  auto selected = std::make_shared<::iceberg::PartitionSet>();
  selected->add(0, ::iceberg::PartitionValues({expected}));
  auto filtered = (*reader)->FilterPartitions(selected).LiveEntries();
  ASSERT_TRUE(filtered.has_value()) << filtered.error().message;
  ASSERT_EQ(filtered->size(), 1);
  EXPECT_EQ(filtered->front().data_file->file_path, kDataFilePath);
}

TEST_F(IcebergAvroReaderTest, fixedWidthPartition) {
  std::string schemaJson(kManifestSchema);
  constexpr std::string_view field = R"("type": "int", "field-id": 1000)";
  schemaJson.replace(
      schemaJson.find(field),
      field.size(),
      R"("type": {"type": "fixed", "name": "code", "size": 3}, "field-id": 1000)");
  std::string record(kManifestRecord);
  constexpr std::string_view value = R"("part": 1234)";
  record.replace(record.find(value), value.size(), R"("part": "abc")");
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::fixed(3))});
  expectPartition(
      std::move(schema),
      ::iceberg::Transform::Identity(),
      ::iceberg::Literal::Fixed({'a', 'b', 'c'}),
      writeAvro(schemaJson.c_str(), {record}));
}

TEST_F(IcebergAvroReaderTest, liveEntriesAndMetrics) {
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32()),
      ::iceberg::SchemaField::MakeOptional(2, "payload", ::iceberg::string())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema,
      /*spec_id=*/0,
      {{/*source_id=*/1,
        /*field_id=*/1000,
        "part",
        ::iceberg::Transform::Identity()}},
      /*allow_missing_fields=*/false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;

  constexpr char kDeletedRecord[] = R"({
    "status": 2,
    "data_file": {
      "file_path": "deleted.parquet",
      "file_format": "PARQUET",
      "partition": {"part": 2345},
      "record_count": 3,
      "file_size_in_bytes": 128,
      "value_counts": null,
      "split_offsets": null
    }
  })";
  constexpr char kExistingRecord[] = R"({
    "status": 0,
    "data_file": {
      "file_path": "existing.parquet",
      "file_format": "PARQUET",
      "partition": {"part": 3456},
      "record_count": 5,
      "file_size_in_bytes": 128,
      "value_counts": null,
      "split_offsets": null
    }
  })";
  auto reader = makeManifestReader(
      writeAvro(
          kManifestSchema, {kManifestRecord, kDeletedRecord, kExistingRecord}),
      std::move(schema),
      std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;

  auto entries = (*reader)->Entries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 3);
  EXPECT_EQ(entries->at(1).status, ::iceberg::ManifestStatus::kDeleted);
  EXPECT_EQ(entries->at(2).status, ::iceberg::ManifestStatus::kExisting);
  for (size_t i = 0; i < entries->size(); ++i) {
    ASSERT_TRUE(entries->at(i).data_file);
    EXPECT_EQ(entries->at(i).data_file->file_ordinal, i);
    EXPECT_EQ(entries->at(i).data_file->manifest_location, kManifestPath);
  }

  auto liveEntries = (*reader)->LiveEntries();
  ASSERT_TRUE(liveEntries.has_value()) << liveEntries.error().message;
  ASSERT_EQ(liveEntries->size(), 2);
  ASSERT_TRUE(liveEntries->front().data_file);
  EXPECT_EQ(liveEntries->back().data_file->file_ordinal, 2);
  const auto& file = *liveEntries->front().data_file;
  EXPECT_EQ(file.file_path, kDataFilePath);
  EXPECT_EQ(file.file_format, ::iceberg::FileFormatType::kParquet);
  EXPECT_EQ(file.record_count, 12);
  const std::map<int32_t, int64_t> expectedCounts{{1, 12}, {2, 12}};
  EXPECT_EQ(file.value_counts, expectedCounts);
  EXPECT_EQ(file.split_offsets, (std::vector<int64_t>{4, 64}));

  auto projected = (*reader)->Select({"file_path"}).LiveEntries();
  ASSERT_TRUE(projected.has_value()) << projected.error().message;
  ASSERT_EQ(projected->size(), 2);
  ASSERT_TRUE(projected->front().data_file);
  EXPECT_EQ(projected->front().data_file->file_path, kDataFilePath);
  EXPECT_TRUE(projected->front().data_file->value_counts.empty());
  EXPECT_TRUE(projected->front().data_file->split_offsets.empty());
  EXPECT_EQ(projected->back().data_file->file_ordinal, 2);
  EXPECT_EQ(projected->back().data_file->manifest_location, kManifestPath);
}

// Reader-side cases from Iceberg Java 1.11 TestManifestReader and
// TestManifestWriterVersions use the normal manifest reader factory.
TEST_F(IcebergAvroReaderTest, manifestEntryInheritance) {
  std::string schemaJson(kManifestSchema);
  constexpr std::string_view dataField = R"({"name": "data_file")";
  schemaJson.insert(
      schemaJson.find(dataField),
      R"({"name":"snapshot_id","field-id":1,"type":["null","long"]},
         {"name":"sequence_number","field-id":3,"type":["null","long"]},
         {"name":"file_sequence_number","field-id":4,"type":["null","long"]},)");
  constexpr std::string_view splitField = R"({"name": "split_offsets")";
  schemaJson.insert(
      schemaJson.find(splitField),
      R"({"name":"first_row_id","field-id":142,"type":["null","long"]},)");
  std::string added(kManifestRecord);
  added.insert(
      added.find(R"("data_file")"),
      R"("snapshot_id":null,"sequence_number":null,"file_sequence_number":null,)");
  added.insert(added.find(R"("split_offsets")"), R"("first_row_id":null,)");
  std::string existing(added);
  existing.replace(
      existing.find(R"("status": 1)"),
      std::string_view(R"("status": 1)").size(),
      R"("status": 0)");
  existing.replace(
      existing.find(R"("snapshot_id":null)"),
      std::string_view(R"("snapshot_id":null)").size(),
      R"("snapshot_id":{"long":123})");
  existing.replace(
      existing.find(R"("first_row_id":null)"),
      std::string_view(R"("first_row_id":null)").size(),
      R"("first_row_id":{"long":42})");
  auto bytes = writeAvro(schemaJson.c_str(), {added, existing});
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  std::shared_ptr<::iceberg::PartitionSpec> sharedSpec = std::move(*spec);
  auto io = std::make_shared<ManifestFileIO>(bytes);
  ::iceberg::ManifestFile manifest;
  manifest.manifest_path = kManifestPath;
  manifest.manifest_length = bytes->size();
  EXPECT_FALSE(
      ::iceberg::ManifestReader::Make(manifest, io, schema, sharedSpec)
          .has_value());
  manifest.added_snapshot_id = 1000;
  // V1 list inheritance: missing sequence numbers are 0, even for EXISTING.
  for (int64_t sequence : {-1, 0, 7}) {
    manifest.sequence_number = sequence;
    for (bool committed : {false, true}) {
      SCOPED_TRACE(sequence);
      SCOPED_TRACE(committed);
      auto reader = ::iceberg::ManifestReader::Make(
          manifest, io, schema, sharedSpec, committed);
      ASSERT_TRUE(reader.has_value()) << reader.error().message;
      auto entries = (*reader)->Entries();
      ASSERT_TRUE(entries.has_value()) << entries.error().message;
      ASSERT_EQ(entries->size(), 2);
      EXPECT_EQ(entries->at(0).snapshot_id, 1000);
      EXPECT_EQ(entries->at(0).sequence_number, sequence);
      EXPECT_EQ(entries->at(0).file_sequence_number, sequence);
      EXPECT_EQ(entries->at(1).snapshot_id, 123);
      EXPECT_EQ(entries->at(1).status, ::iceberg::ManifestStatus::kExisting);
      const auto expectedSequence =
          sequence == 0 ? std::optional<int64_t>(0) : std::nullopt;
      EXPECT_EQ(entries->at(1).sequence_number, expectedSequence);
      EXPECT_EQ(entries->at(1).file_sequence_number, expectedSequence);
      EXPECT_EQ(
          entries->at(1).data_file->first_row_id,
          committed ? std::nullopt : std::optional<int64_t>(42));
      EXPECT_EQ(entries->at(1).data_file->file_ordinal, 1);
      EXPECT_EQ(entries->at(1).data_file->manifest_location, kManifestPath);
    }
  }

  // TestRowLineageAssignment.testRewritePreservesExistingFileFirstRowIds:
  // only live entries without persisted row IDs consume the manifest range.
  std::string deleted(added);
  constexpr std::string_view status = R"("status": 1)";
  deleted.replace(deleted.find(status), status.size(), R"("status": 2)");
  auto mixed = writeAvro(schemaJson.c_str(), {existing, added, deleted, added});
  manifest.manifest_length = mixed->size();
  manifest.first_row_id = 100;
  auto reader = ::iceberg::ManifestReader::Make(
      manifest, std::make_shared<ManifestFileIO>(mixed), schema, sharedSpec);
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->Select({"file_path", "first_row_id"}).Entries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 4);
  EXPECT_EQ(entries->at(0).data_file->first_row_id, 42);
  EXPECT_EQ(entries->at(1).data_file->first_row_id, 100);
  EXPECT_FALSE(entries->at(2).data_file->first_row_id.has_value());
  EXPECT_EQ(entries->at(3).data_file->first_row_id, 112);
  auto live = (*reader)->LiveEntries();
  ASSERT_TRUE(live.has_value()) << live.error().message;
  ASSERT_EQ(live->size(), 3);
  EXPECT_EQ(live->back().data_file->file_ordinal, 3);
  EXPECT_EQ(live->back().data_file->first_row_id, 112);
}

TEST_F(IcebergAvroReaderTest, splitOffsetsOutsideFile) {
  // Iceberg Java TestManifestReader.testDataFileSplitOffsetsNullWhenInvalid.
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  std::shared_ptr<::iceberg::PartitionSpec> sharedSpec = std::move(*spec);
  constexpr std::string_view original =
      R"("split_offsets": {"array": [4, 64]})";
  for (const auto& [offsets, expected] :
       std::vector<std::pair<std::string, std::vector<int64_t>>>{
           {"[4, 127]", {4, 127}},
           {"[4, 128]", {}},
           {"[4, 1000]", {}},
           {"[]", {}}}) {
    SCOPED_TRACE(offsets);
    std::string record(kManifestRecord);
    record.replace(
        record.find(original),
        original.size(),
        R"("split_offsets":{"array":)" + offsets + "}");
    auto reader = makeManifestReader(
        writeAvro(kManifestSchema, {record}), schema, sharedSpec);
    ASSERT_TRUE(reader.has_value()) << reader.error().message;
    auto entries = (*reader)->Entries();
    ASSERT_TRUE(entries.has_value()) << entries.error().message;
    ASSERT_EQ(entries->size(), 1);
    EXPECT_EQ(entries->front().data_file->split_offsets, expected);
  }
}

TEST_F(IcebergAvroReaderTest, partitionFiltersSkipEmptyFiles) {
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  std::shared_ptr<::iceberg::PartitionSpec> sharedSpec = std::move(*spec);
  std::string empty(kManifestRecord);
  empty.replace(
      empty.find(kDataFilePath), kDataFilePath.size(), "empty.parquet");
  constexpr std::string_view count = R"("record_count": 12)";
  empty.replace(empty.find(count), count.size(), R"("record_count": 0)");
  auto bytes = writeAvro(kManifestSchema, {empty, kManifestRecord});
  auto reader = makeManifestReader(bytes, schema, sharedSpec);
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto all = (*reader)->Entries();
  ASSERT_TRUE(all.has_value()) << all.error().message;
  ASSERT_EQ(all->size(), 2);
  auto expr = (*reader)
                  ->FilterPartitions(
                      ::iceberg::Expressions::Equal(
                          "part", ::iceberg::Literal::Int(kPartitionValue)))
                  .LiveEntries();
  ASSERT_TRUE(expr.has_value()) << expr.error().message;
  ASSERT_EQ(expr->size(), 1);
  EXPECT_EQ(expr->front().data_file->file_path, kDataFilePath);
  auto setReader = makeManifestReader(bytes, schema, sharedSpec);
  ASSERT_TRUE(setReader.has_value()) << setReader.error().message;
  auto partitionSet = std::make_shared<::iceberg::PartitionSet>();
  partitionSet->add(
      0,
      ::iceberg::PartitionValues({::iceberg::Literal::Int(kPartitionValue)}));
  auto filtered = (*setReader)->FilterPartitions(partitionSet).LiveEntries();
  ASSERT_TRUE(filtered.has_value()) << filtered.error().message;
  ASSERT_EQ(filtered->size(), 1);
  EXPECT_EQ(filtered->front().data_file->file_path, kDataFilePath);
}

TEST_F(IcebergAvroReaderTest, manifestStatsProjection) {
  // Iceberg Java TestManifestReaderStats: filtering needs all metrics even
  // when the user projects only a path or a single stats column.
  std::string schemaJson(kManifestSchema);
  schemaJson.insert(schemaJson.find(R"({"name": "split_offsets")"), R"(
    {"name":"null_value_counts","field-id":110,"type":{"type":"array","logicalType":"map","items":{"type":"record","name":"null_count","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]}}},
    {"name":"nan_value_counts","field-id":137,"type":{"type":"array","logicalType":"map","items":{"type":"record","name":"nan_count","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]}}},
    {"name":"lower_bounds","field-id":125,"type":{"type":"array","logicalType":"map","items":{"type":"record","name":"lower_bound","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]}}},
    {"name":"upper_bounds","field-id":128,"type":{"type":"array","logicalType":"map","items":{"type":"record","name":"upper_bound","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]}}},)");
  std::string record(kManifestRecord);
  record.insert(record.find(R"("split_offsets")"), R"(
    "null_value_counts":[{"key":2,"value":1}],
    "nan_value_counts":[{"key":2,"value":0}],
    "lower_bounds":[{"key":2,"value":"\u0002\u0000\u0000\u0000"}],
    "upper_bounds":[{"key":2,"value":"\u0004\u0000\u0000\u0000"}],)");
  auto bytes = writeAvro(schemaJson.c_str(), {record});
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32()),
      ::iceberg::SchemaField::MakeOptional(2, "id", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  std::shared_ptr<::iceberg::PartitionSpec> sharedSpec = std::move(*spec);
  for (const auto& columns : std::vector<std::vector<std::string>>{
           {"*"},
           {"file_path"},
           {"file_path", "record_count"},
           {"file_path", "value_counts"}}) {
    for (bool filter : {false, true}) {
      for (bool drop : {false, true}) {
        SCOPED_TRACE(::testing::PrintToString(columns));
        SCOPED_TRACE(filter);
        SCOPED_TRACE(drop);
        auto reader = makeManifestReader(bytes, schema, sharedSpec);
        ASSERT_TRUE(reader.has_value()) << reader.error().message;
        (*reader)->Select(columns);
        if (filter)
          (*reader)->FilterRows(
              ::iceberg::Expressions::Equal("id", ::iceberg::Literal::Int(3)));
        if (drop)
          (*reader)->TryDropStats();
        auto entries = (*reader)->LiveEntries();
        ASSERT_TRUE(entries.has_value()) << entries.error().message;
        ASSERT_EQ(entries->size(), 1);
        const auto& file = *entries->front().data_file;
        EXPECT_EQ(file.file_path, kDataFilePath);
        EXPECT_EQ(file.record_count, 12);
        bool full = columns.front() == "*" ||
            (filter && (!drop || columns.back() == "value_counts"));
        bool values = full || columns.back() == "value_counts";
        EXPECT_EQ(
            file.value_counts,
            values ? (std::map<int32_t, int64_t>{{1, 12}, {2, 12}})
                   : (std::map<int32_t, int64_t>{}));
        EXPECT_EQ(
            file.null_value_counts,
            full ? (std::map<int32_t, int64_t>{{2, 1}})
                 : (std::map<int32_t, int64_t>{}));
        EXPECT_EQ(
            file.nan_value_counts,
            full ? (std::map<int32_t, int64_t>{{2, 0}})
                 : (std::map<int32_t, int64_t>{}));
        EXPECT_EQ(
            file.lower_bounds,
            full ? (std::map<int32_t, std::vector<uint8_t>>{{2, {2, 0, 0, 0}}})
                 : (std::map<int32_t, std::vector<uint8_t>>{}));
        EXPECT_EQ(
            file.upper_bounds,
            full ? (std::map<int32_t, std::vector<uint8_t>>{{2, {4, 0, 0, 0}}})
                 : (std::map<int32_t, std::vector<uint8_t>>{}));
      }
    }
  }
  auto reader = makeManifestReader(bytes, schema, sharedSpec);
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto excluded =
      (*reader)
          ->Select({"file_path"})
          .FilterRows(
              ::iceberg::Expressions::Equal("id", ::iceberg::Literal::Int(9)))
          .Entries();
  ASSERT_TRUE(excluded.has_value()) << excluded.error().message;
  EXPECT_TRUE(excluded->empty());

  auto noBounds = makeManifestReader(
      writeAvro(
          kManifestSchema, {kManifestRecord, kManifestRecord, kManifestRecord}),
      schema,
      sharedSpec);
  ASSERT_TRUE(noBounds.has_value()) << noBounds.error().message;
  auto candidates =
      (*noBounds)
          ->FilterRows(
              ::iceberg::Expressions::Equal("id", ::iceberg::Literal::Int(999)))
          .LiveEntries();
  ASSERT_TRUE(candidates.has_value()) << candidates.error().message;
  EXPECT_EQ(candidates->size(), 3);
}

TEST_F(IcebergAvroReaderTest, evolvedPartitionProjection) {
  // TestManifestReader.testManifestReaderWithUpdatedPartitionMetadataForV1Table:
  // the projected spec can add a field and change the name associated with an
  // ID.
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "id", ::iceberg::int32()),
      ::iceberg::SchemaField::MakeOptional(2, "data", ::iceberg::string())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema,
      0,
      {{1, 1000, "id_bucket", ::iceberg::Transform::Bucket(8)},
       {2, 1001, "data_bucket", ::iceberg::Transform::Bucket(16)}},
      false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  std::string record(kManifestRecord);
  constexpr std::string_view value = R"("part": 1234)";
  record.replace(record.find(value), value.size(), R"("part": 5)");
  auto reader = makeManifestReader(
      writeAvro(kManifestSchema, {record}), schema, std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->Entries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 1);
  auto& partition = entries->front().data_file->partition;
  ASSERT_EQ(partition.num_fields(), 2);
  EXPECT_EQ(partition.ValueAt(0)->get(), ::iceberg::Literal::Int(5));
  EXPECT_TRUE(partition.ValueAt(1)->get().IsNull());
}

TEST_F(IcebergAvroReaderTest, nameMappingForIdlessManifest) {
  // TestAvroNameMapping.testInferredMapping, testAvroArrayAsLogicalMap:
  // older Avro files may lack IDs or the logical-map annotation.
  const std::regex ids(
      R"regex(,\s*"(?:field-id|element-id)"\s*:\s*[0-9]+)regex");
  std::string schemaJson = std::regex_replace(kManifestSchema, ids, "");
  constexpr std::string_view annotation = R"(, "logicalType": "map")";
  schemaJson.erase(schemaJson.find(annotation), annotation.size());
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  auto reader = makeManifestReader(
      writeAvro(schemaJson.c_str(), {kManifestRecord}),
      schema,
      std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->LiveEntries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 1);
  const auto& file = *entries->front().data_file;
  EXPECT_EQ(file.file_path, kDataFilePath);
  EXPECT_EQ(
      file.partition.ValueAt(0)->get(),
      ::iceberg::Literal::Int(kPartitionValue));
  EXPECT_EQ(file.value_counts, (std::map<int32_t, int64_t>{{1, 12}, {2, 12}}));
  EXPECT_EQ(file.split_offsets, (std::vector<int64_t>{4, 64}));
}

TEST_F(IcebergAvroReaderTest, deleteManifestReferences) {
  // TestManifestReader.testDeleteFilesWithReferences and testDVs use multiple
  // delete entries, with independent references, positions and content ranges.
  std::string schemaJson(kManifestSchema);
  schemaJson.insert(
      schemaJson.find(R"({"name": "split_offsets")"),
      R"({"name":"content","field-id":134,"type":"int"},
         {"name":"referenced_data_file","field-id":143,"type":"string"},
         {"name":"content_offset","field-id":144,"type":["null","long"]},
         {"name":"content_size_in_bytes","field-id":145,"type":["null","long"]},)");
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  std::shared_ptr<::iceberg::PartitionSpec> sharedSpec = std::move(*spec);
  for (bool dv : {false, true}) {
    std::vector<std::string> records;
    for (int i : {0, 1}) {
      std::string record(kManifestRecord);
      record.replace(
          record.find(kDataFilePath),
          kDataFilePath.size(),
          "delete-" + std::to_string(i) + (dv ? ".puffin" : ".parquet"));
      if (dv)
        record.replace(record.find("PARQUET"), 7, "PUFFIN");
      const std::string reference = "data-" + std::to_string(i) + ".parquet";
      const std::string offset =
          dv ? R"({"long":)" + std::to_string(10 + i * 20) + "}" : "null";
      record.insert(
          record.find(R"("split_offsets")"),
          R"("content":1,"referenced_data_file":")" + reference +
              R"(","content_offset":)" + offset +
              R"(,"content_size_in_bytes":)" +
              (dv ? R"({"long":12})" : "null") + ",");
      records.push_back(std::move(record));
    }
    auto bytes = writeAvro(schemaJson.c_str(), {records[0], records[1]});
    ::iceberg::ManifestFile manifest;
    manifest.manifest_path = kManifestPath;
    manifest.manifest_length = bytes->size();
    manifest.added_snapshot_id = 1000;
    manifest.content = ::iceberg::ManifestContent::kDeletes;
    manifest.sequence_number = 7;
    auto reader = ::iceberg::ManifestReader::Make(
        manifest, std::make_shared<ManifestFileIO>(bytes), schema, sharedSpec);
    ASSERT_TRUE(reader.has_value()) << reader.error().message;
    auto entries = (*reader)->LiveEntries();
    ASSERT_TRUE(entries.has_value()) << entries.error().message;
    ASSERT_EQ(entries->size(), 2);
    for (int i : {0, 1}) {
      const auto& file = *entries->at(i).data_file;
      EXPECT_EQ(file.content, ::iceberg::DataFile::Content::kPositionDeletes);
      EXPECT_EQ(
          file.file_format,
          dv ? ::iceberg::FileFormatType::kPuffin
             : ::iceberg::FileFormatType::kParquet);
      EXPECT_EQ(
          file.referenced_data_file, "data-" + std::to_string(i) + ".parquet");
      EXPECT_EQ(
          file.content_offset,
          dv ? std::optional<int64_t>(10 + i * 20) : std::nullopt);
      EXPECT_EQ(
          file.content_size_in_bytes,
          dv ? std::optional<int64_t>(12) : std::nullopt);
      EXPECT_EQ(file.file_ordinal, i);
      EXPECT_EQ(file.manifest_location, kManifestPath);
      EXPECT_EQ(file.file_sequence_number, 7);
      EXPECT_EQ(file.data_sequence_number, 7);
      EXPECT_FALSE(file.first_row_id.has_value());
    }

    // Java ManifestFiles.readDeleteManifest ignores a manifest-level row ID:
    // the row-ID range belongs only to data files.
    manifest.first_row_id = 42;
    auto withRowId = ::iceberg::ManifestReader::Make(
        manifest, std::make_shared<ManifestFileIO>(bytes), schema, sharedSpec);
    ASSERT_TRUE(withRowId.has_value()) << withRowId.error().message;
    auto deletes = (*withRowId)->LiveEntries();
    ASSERT_TRUE(deletes.has_value()) << deletes.error().message;
    ASSERT_EQ(deletes->size(), 2);
    for (const auto& entry : *deletes) {
      EXPECT_FALSE(entry.data_file->first_row_id.has_value());
    }
  }
}

TEST_F(IcebergAvroReaderTest, invalidManifestEntryStatus) {
  // TestManifestEntryStatus.fromIdInvalid: reject invalid persisted enum IDs.
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  std::shared_ptr<::iceberg::PartitionSpec> sharedSpec = std::move(*spec);
  for (int id : {-1, 3}) {
    std::string record(kManifestRecord);
    constexpr std::string_view status = R"("status": 1)";
    record.replace(
        record.find(status),
        status.size(),
        R"("status": )" + std::to_string(id));
    auto reader = makeManifestReader(
        writeAvro(kManifestSchema, {record}), schema, sharedSpec);
    ASSERT_TRUE(reader.has_value()) << reader.error().message;
    auto entries = (*reader)->Entries();
    ASSERT_FALSE(entries.has_value());
    EXPECT_NE(
        entries.error().message.find(std::to_string(id)), std::string::npos);
  }
}

TEST_F(IcebergAvroReaderTest, renamedMetricMapFields) {
  std::string schemaJson(kManifestSchema);
  std::string record(kManifestRecord);
  for (auto* json : {&schemaJson, &record}) {
    for (const auto& [name, renamed] :
         {std::pair{"\"key\"", "\"metric_id\""},
          std::pair{"\"value\"", "\"metric_value\""}}) {
      size_t position = 0;
      while ((position = json->find(name, position)) != std::string::npos) {
        json->replace(position, std::string_view(name).size(), renamed);
        position += std::string_view(renamed).size();
      }
    }
  }
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  auto reader = makeManifestReader(
      writeAvro(schemaJson.c_str(), {record}), schema, std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->LiveEntries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 1);
  EXPECT_EQ(
      entries->front().data_file->value_counts,
      (std::map<int32_t, int64_t>{{1, 12}, {2, 12}}));
}

TEST_F(IcebergAvroReaderTest, projectedRowIdsAndOrdinalsAcrossBatches) {
  // The default metadata batch size is 4096. Keep a deleted entry at the
  // boundary so live-entry filtering cannot change subsequent ordinals or IDs.
  constexpr size_t kCount = 4098;
  constexpr size_t kDeleted = 4095;
  std::vector<std::string> storage;
  storage.reserve(kCount);
  std::vector<std::string_view> records;
  records.reserve(kCount);
  for (size_t i = 0; i < kCount; ++i) {
    auto& record = storage.emplace_back(kManifestRecord);
    record.replace(
        record.find(kDataFilePath),
        kDataFilePath.size(),
        "file-" + std::to_string(i) + ".parquet");
    if (i == kDeleted) {
      constexpr std::string_view status = R"("status": 1)";
      record.replace(record.find(status), status.size(), R"("status": 2)");
    }
    records.emplace_back(record);
  }
  auto bytes = writeAvro(kManifestSchema, records, {{"format-version", {'3'}}});
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  ::iceberg::ManifestFile manifest;
  manifest.manifest_path = kManifestPath;
  manifest.manifest_length = bytes->size();
  manifest.added_snapshot_id = 1;
  manifest.sequence_number = 1;
  manifest.first_row_id = 100;
  auto reader = ::iceberg::ManifestReader::Make(
      manifest,
      std::make_shared<ManifestFileIO>(bytes),
      schema,
      std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->Select({"file_path", "first_row_id"}).LiveEntries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), kCount - 1);
  for (size_t i = 0; i < entries->size(); ++i) {
    const auto& file = *entries->at(i).data_file;
    EXPECT_EQ(file.file_ordinal, i < kDeleted ? i : i + 1);
    EXPECT_EQ(file.first_row_id, 100 + 12 * i);
    EXPECT_EQ(file.manifest_location, kManifestPath);
  }
}

constexpr char kManifestListRecord[] = R"({
        "manifest_path": "data-manifest.avro",
        "manifest_length": 321,
        "partition_spec_id": 4,
        "added_snapshot_id": 92,
        "added_files_count": 2,
        "sequence_number": 7,
        "content": 1,
        "partitions": {"array": [
          {"contains_null": false, "lower_bound": {"bytes": "a"}, "upper_bound": {"bytes": "z"}},
          {"contains_null": true, "lower_bound": null, "upper_bound": null}
        ]}
      })";

// Iceberg Java TestManifestListVersions.testManifestsWithoutRowStats and
// testManifestsPartitionSummary. V1 lists have no sequence or content fields.
TEST_F(IcebergAvroReaderTest, legacyManifestListDefaults) {
  std::string schema(kManifestListSchema);
  for (std::string_view field :
       {R"({"name": "sequence_number", "type": "long", "field-id": 515},)",
        R"({"name": "content", "type": "int", "field-id": 517},)"}) {
    schema.erase(schema.find(field), field.size());
  }
  schema.insert(
      schema.find(R"({"name": "partitions")"),
      R"({"name":"existing_files_count","field-id":505,"type":"int"},
         {"name":"deleted_files_count","field-id":506,"type":"int"},)");
  std::string record(kManifestListRecord);
  for (std::string_view field :
       {R"("sequence_number": 7,)", R"("content": 1,)"}) {
    record.erase(record.find(field), field.size());
  }
  record.insert(
      record.find(R"("partitions")"),
      R"("existing_files_count":3,"deleted_files_count":4,)");
  auto reader = ::iceberg::ManifestListReader::Make(
      kManifestPath,
      std::make_shared<ManifestFileIO>(writeAvro(schema.c_str(), {record})));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto files = (*reader)->Files();
  ASSERT_TRUE(files.has_value()) << files.error().message;
  ASSERT_EQ(files->size(), 1);
  const auto& file = files->front();
  EXPECT_EQ(file.sequence_number, 0);
  EXPECT_EQ(file.min_sequence_number, 0);
  EXPECT_EQ(file.content, ::iceberg::ManifestContent::kData);
  EXPECT_EQ(file.added_files_count, 2);
  EXPECT_EQ(file.existing_files_count, 3);
  EXPECT_EQ(file.deleted_files_count, 4);
  EXPECT_TRUE(file.has_added_files());
  EXPECT_TRUE(file.has_existing_files());
  EXPECT_TRUE(file.has_deleted_files());
  EXPECT_FALSE(file.added_rows_count.has_value());
  EXPECT_FALSE(file.existing_rows_count.has_value());
  EXPECT_FALSE(file.deleted_rows_count.has_value());
  EXPECT_FALSE(file.first_row_id.has_value());
  ASSERT_EQ(file.partitions.size(), 2);
  EXPECT_FALSE(file.partitions[0].contains_nan.has_value());
  EXPECT_EQ(file.partitions[0].lower_bound, std::vector<uint8_t>{'a'});
  EXPECT_EQ(file.partitions[0].upper_bound, std::vector<uint8_t>{'z'});
  EXPECT_TRUE(file.partitions[1].contains_null);
  EXPECT_FALSE(file.partitions[1].lower_bound.has_value());
}

TEST_F(IcebergAvroReaderTest, manifestListMixedRowIds) {
  // TestManifestListVersions.testV3WriteMixedRowIdAssignment: the reader must
  // preserve the IDs written by the manifest-list writer, including existing
  // IDs.
  std::string schema(kManifestListSchema);
  schema.insert(
      schema.find(R"({"name": "partitions")"),
      R"({"name":"first_row_id","field-id":520,"type":["null","long"]},
         {"name":"added_rows_count","field-id":512,"type":"long"},
         {"name":"existing_rows_count","field-id":513,"type":"long"},
         {"name":"deleted_rows_count","field-id":514,"type":"long"},
         {"name":"existing_files_count","field-id":505,"type":"int"},
         {"name":"deleted_files_count","field-id":506,"type":"int"},
         {"name":"min_sequence_number","field-id":516,"type":"long"},)");
  std::vector<std::string> records;
  for (int64_t firstRowId : {100, 42, 130}) {
    std::string record(kManifestListRecord);
    constexpr std::string_view content = R"("content": 1)";
    record.replace(record.find(content), content.size(), R"("content": 0)");
    record.insert(
        record.find(R"("partitions")"),
        R"("first_row_id":{"long":)" + std::to_string(firstRowId) +
            R"(},"added_rows_count":10,"existing_rows_count":20,"deleted_rows_count":5,"existing_files_count":3,"deleted_files_count":1,"min_sequence_number":2,)");
    records.push_back(std::move(record));
  }
  auto bytes = writeAvro(schema.c_str(), {records[0], records[1], records[2]});
  auto reader = ::iceberg::ManifestListReader::Make(
      kManifestPath, std::make_shared<ManifestFileIO>(bytes));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto files = (*reader)->Files();
  ASSERT_TRUE(files.has_value()) << files.error().message;
  ASSERT_EQ(files->size(), 3);
  EXPECT_EQ(files->at(0).first_row_id, 100);
  EXPECT_EQ(files->at(1).first_row_id, 42);
  EXPECT_EQ(files->at(2).first_row_id, 130);
  for (const auto& file : *files) {
    EXPECT_EQ(file.sequence_number, 7);
    EXPECT_EQ(file.min_sequence_number, 2);
    EXPECT_EQ(file.added_rows_count, 10);
    EXPECT_EQ(file.existing_rows_count, 20);
    EXPECT_EQ(file.deleted_rows_count, 5);
    EXPECT_EQ(file.added_files_count, 2);
    EXPECT_EQ(file.existing_files_count, 3);
    EXPECT_EQ(file.deleted_files_count, 1);
  }
  // Java TestManifestListVersions.testV2ForwardCompatibility: an older
  // projection omits newer fields, even when present in the Avro writer schema.
  auto projection = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::ManifestFile::kManifestPath,
      ::iceberg::ManifestFile::kManifestLength,
      ::iceberg::ManifestFile::kAddedRowsCount});
  auto oldReader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(bytes),
       .projection = projection});
  ASSERT_TRUE(oldReader.has_value()) << oldReader.error().message;
  auto oldSchema = (*oldReader)->Schema();
  ASSERT_TRUE(oldSchema.has_value()) << oldSchema.error().message;
  nanoarrow::UniqueSchema outputSchema(&*oldSchema);
  ASSERT_EQ(outputSchema->n_children, 3);
  auto batch = (*oldReader)->Next();
  ASSERT_TRUE(batch.has_value()) << batch.error().message;
  ASSERT_TRUE(batch->has_value());
  nanoarrow::UniqueArray array(&batch->value());
  nanoarrow::UniqueArrayView view;
  ArrowError error{};
  ASSERT_EQ(
      ArrowArrayViewInitFromSchema(view.get(), outputSchema.get(), &error),
      NANOARROW_OK)
      << error.message;
  ASSERT_EQ(
      ArrowArrayViewSetArray(view.get(), array.get(), &error), NANOARROW_OK)
      << error.message;
  ASSERT_EQ(view->length, 3);
  for (int row = 0; row < 3; ++row) {
    auto path = ArrowArrayViewGetStringUnsafe(view->children[0], row);
    EXPECT_EQ(
        std::string_view(path.data, path.size_bytes), "data-manifest.avro");
    EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[1], row), 321);
    EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[2], row), 10);
  }
}

class IcebergAvroCodecTest : public IcebergAvroReaderTest,
                             public ::testing::WithParamInterface<avro::Codec> {
};

TEST_P(IcebergAvroCodecTest, manifestListSummaries) {
  ASSERT_TRUE(avro::isCodecAvailable(GetParam()));
  auto bytes = writeAvro(
      kManifestListSchema,
      {kManifestListRecord},
      {{"format-version", {'2'}}},
      GetParam());
  auto reader = ::iceberg::ManifestListReader::Make(
      kManifestPath, std::make_shared<ManifestFileIO>(std::move(bytes)));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;

  auto metadata = (*reader)->Metadata();
  ASSERT_TRUE(metadata.has_value()) << metadata.error().message;
  ASSERT_TRUE(metadata->contains("format-version"));
  EXPECT_EQ(metadata->at("format-version"), "2");

  auto files = (*reader)->Files();
  ASSERT_TRUE(files.has_value()) << files.error().message;
  ASSERT_EQ(files->size(), 1);
  const auto& file = files->front();
  EXPECT_EQ(file.manifest_path, "data-manifest.avro");
  EXPECT_EQ(file.manifest_length, 321);
  EXPECT_EQ(file.partition_spec_id, 4);
  EXPECT_EQ(file.added_snapshot_id, 92);
  EXPECT_EQ(file.added_files_count, 2);
  EXPECT_EQ(file.sequence_number, 7);
  EXPECT_EQ(file.content, ::iceberg::ManifestContent::kDeletes);
  const std::vector<::iceberg::PartitionFieldSummary> expectedSummaries{
      {.contains_null = false,
       .lower_bound = std::vector<uint8_t>{'a'},
       .upper_bound = std::vector<uint8_t>{'z'}},
      {.contains_null = true}};
  EXPECT_EQ(file.partitions, expectedSummaries);
}

TEST_P(IcebergAvroCodecTest, compressedManifestEntries) {
  // TestManifestWriterVersions checks deflate and snappy on actual manifests.
  // Read multiple blocks with each of the codecs supported by avro-cpp.
  constexpr size_t kRecords = 512;
  auto bytes = writeAvro(
      kManifestSchema,
      std::vector<std::string_view>(kRecords, kManifestRecord),
      {},
      GetParam());
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  auto reader = makeManifestReader(bytes, schema, std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->Entries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), kRecords);
  for (size_t i = 0; i < entries->size(); ++i) {
    const auto& file = *entries->at(i).data_file;
    EXPECT_EQ(file.file_path, kDataFilePath);
    EXPECT_EQ(file.file_ordinal, i);
    EXPECT_EQ(file.record_count, 12);
    EXPECT_EQ(file.split_offsets, (std::vector<int64_t>{4, 64}));
  }
}

INSTANTIATE_TEST_SUITE_P(
    Codecs,
    IcebergAvroCodecTest,
    ::testing::Values(
        avro::NULL_CODEC,
        avro::DEFLATE_CODEC,
        avro::SNAPPY_CODEC,
        avro::ZSTD_CODEC));

TEST_F(IcebergAvroReaderTest, emptyPaddedDeflateBlock) {
  auto bytes = writeAvro(
      kManifestListSchema, {kManifestListRecord}, {}, avro::DEFLATE_CODEC);
  avro::DataFileReaderBase header(
      avro::memoryInputStream(bytes->data(), bytes->size()));
  const auto headerEnd = header.previousSync();
  constexpr size_t kSyncSize = 16;
  ASSERT_GE(headerEnd, kSyncSize);
  auto padded = std::make_shared<std::vector<uint8_t>>(
      bytes->begin(), bytes->begin() + headerEnd);
  // Zero records, five compressed bytes (empty deflate stream and padding),
  // followed by the same sync marker as the container header.
  padded->insert(padded->end(), {0, 10, 3, 0, 0, 0, 0});
  padded->insert(
      padded->end(),
      bytes->begin() + headerEnd - kSyncSize,
      bytes->begin() + headerEnd);
  padded->insert(padded->end(), bytes->begin() + headerEnd, bytes->end());

  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(std::move(padded)),
       .projection = std::make_shared<::iceberg::Schema>(
           std::vector{::iceberg::ManifestFile::kManifestLength}),
       .properties = ::iceberg::ReaderProperties::FromMap(
           {{"read.avro.buffer-size", "1"}})});
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto batch = (*reader)->Next();
  ASSERT_TRUE(batch.has_value()) << batch.error().message;
  ASSERT_TRUE(batch->has_value());
  nanoarrow::UniqueArray output(&batch->value());
  ASSERT_EQ(output->length, 1);
  EXPECT_EQ(
      static_cast<const int64_t*>(output->children[0]->buffers[1])[0], 321);
  auto end = (*reader)->Next();
  ASSERT_TRUE(end.has_value()) << end.error().message;
  EXPECT_FALSE(end->has_value());
}

TEST_F(IcebergAvroReaderTest, emptyManifestList) {
  auto reader = ::iceberg::ManifestListReader::Make(
      kManifestPath,
      std::make_shared<ManifestFileIO>(writeAvro(kManifestListSchema, {})));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;

  auto files = (*reader)->Files();
  ASSERT_TRUE(files.has_value()) << files.error().message;
  EXPECT_TRUE(files->empty());
}

TEST_F(IcebergAvroReaderTest, closesManifestStreamOnDestruction) {
  auto closeCount = std::make_shared<int>(0);
  auto io = std::make_shared<ManifestFileIO>(
      writeAvro(kManifestListSchema, {kManifestListRecord}),
      kManifestPath,
      closeCount);
  {
    auto reader = ::iceberg::ManifestListReader::Make(kManifestPath, io);
    ASSERT_TRUE(reader.has_value()) << reader.error().message;
    auto files = (*reader)->Files();
    ASSERT_TRUE(files.has_value()) << files.error().message;
    ASSERT_EQ(files->size(), 1);
  }
  EXPECT_EQ(*closeCount, 1);
}

TEST_F(IcebergAvroReaderTest, closesManifestStreamOnOpenFailure) {
  auto closeCount = std::make_shared<int>(0);
  auto io = std::make_shared<ManifestFileIO>(
      std::make_shared<const std::vector<uint8_t>>(8, 0),
      kManifestPath,
      closeCount);
  auto reader = ::iceberg::ManifestListReader::Make(kManifestPath, io);
  EXPECT_FALSE(reader.has_value());
  EXPECT_EQ(*closeCount, 1);
}

TEST_F(IcebergAvroReaderTest, explicitCloseClosesStreamOnce) {
  auto closeCount = std::make_shared<int>(0);
  auto io = std::make_shared<ManifestFileIO>(
      writeAvro(kManifestListSchema, {kManifestListRecord}),
      kManifestPath,
      closeCount);
  {
    auto reader = ::iceberg::ReaderFactoryRegistry::Open(
        ::iceberg::FileFormatType::kAvro,
        {.path = std::string(kManifestPath),
         .io = io,
         .projection = ::iceberg::ManifestFile::Type()->ToSchema()});
    ASSERT_TRUE(reader.has_value()) << reader.error().message;
    EXPECT_TRUE((*reader)->Close().has_value());
    EXPECT_TRUE((*reader)->Close().has_value());
    EXPECT_EQ(*closeCount, 1);
  }
  EXPECT_EQ(*closeCount, 1);
}

avro::Metadata legacyManifestHeader() {
  constexpr std::string_view schema =
      R"({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"part","required":false,"type":"int"}]})";
  constexpr std::string_view spec =
      R"([{"source-id":1,"name":"part","transform":"identity"}])";
  return {
      {"schema", {schema.begin(), schema.end()}},
      {"partition-spec", {spec.begin(), spec.end()}},
      {"format-version", {'1'}}};
}

TEST_F(IcebergAvroReaderTest, readsLegacyPartitionSpecFromHeader) {
  auto bytes =
      writeAvro(kManifestSchema, {kManifestRecord}, legacyManifestHeader());
  ::iceberg::ManifestFile manifest;
  manifest.manifest_path = kManifestPath;
  manifest.manifest_length = bytes->size();
  manifest.added_snapshot_id = 1;
  auto reader = ::iceberg::ManifestReader::Make(
      manifest, std::make_shared<ManifestFileIO>(bytes));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->LiveEntries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 1);
  const auto& file = *entries->front().data_file;
  EXPECT_EQ(file.record_count, 12);
  ASSERT_EQ(file.partition.num_fields(), 1);
  auto value = file.partition.ValueAt(0);
  ASSERT_TRUE(value.has_value()) << value.error().message;
  EXPECT_EQ(value->get(), ::iceberg::Literal::Int(kPartitionValue));
}

TEST_F(IcebergAvroReaderTest, rejectsPartiallyAssignedPartitionIds) {
  auto metadata = legacyManifestHeader();
  constexpr std::string_view fields =
      R"([{"source-id":1,"field-id":1000,"name":"part","transform":"identity"},{"source-id":1,"name":"other","transform":"void"}])";
  metadata["partition-spec"] = {fields.begin(), fields.end()};
  auto bytes = writeAvro(kManifestSchema, {kManifestRecord}, metadata);
  ::iceberg::ManifestFile manifest;
  manifest.manifest_path = kManifestPath;
  manifest.manifest_length = bytes->size();
  manifest.added_snapshot_id = 1;
  auto reader = ::iceberg::ManifestReader::Make(
      manifest, std::make_shared<ManifestFileIO>(bytes));
  ASSERT_FALSE(reader.has_value());
  EXPECT_EQ(
      reader.error().message,
      "Manifest partition spec has partially assigned field IDs");
}

// In-memory storage for real AGS1-encrypted metadata fixtures.
class FixtureOutputStream final : public ::iceberg::PositionOutputStream {
 public:
  explicit FixtureOutputStream(std::shared_ptr<std::vector<uint8_t>> bytes)
      : bytes_(std::move(bytes)) {}
  ::iceberg::Result<int64_t> Position() const override {
    return bytes_->size();
  }
  ::iceberg::Status Write(std::span<const std::byte> data) override {
    auto* begin = reinterpret_cast<const uint8_t*>(data.data());
    bytes_->insert(bytes_->end(), begin, begin + data.size());
    return {};
  }
  ::iceberg::Status Flush() override {
    return {};
  }
  ::iceberg::Status Close() override {
    return {};
  }

 private:
  std::shared_ptr<std::vector<uint8_t>> bytes_;
};

class FixtureOutputFile final : public ::iceberg::OutputFile {
 public:
  FixtureOutputFile(
      std::string path,
      std::shared_ptr<std::vector<uint8_t>> bytes)
      : path_(std::move(path)), bytes_(std::move(bytes)) {}
  std::string_view location() const override {
    return path_;
  }
  ::iceberg::Result<std::unique_ptr<::iceberg::PositionOutputStream>> Create()
      override {
    if (!bytes_->empty()) {
      return ::iceberg::IOError("Fixture already exists: {}", path_);
    }
    return CreateOrOverwrite();
  }
  ::iceberg::Result<std::unique_ptr<::iceberg::PositionOutputStream>>
  CreateOrOverwrite() override {
    bytes_->clear();
    return std::make_unique<FixtureOutputStream>(bytes_);
  }

 private:
  std::string path_;
  std::shared_ptr<std::vector<uint8_t>> bytes_;
};

class EncryptedFixtureFileIO final : public ::iceberg::FileIO {
 public:
  ::iceberg::Result<std::unique_ptr<::iceberg::InputFile>> NewInputFile(
      std::string path) override {
    auto file = files_.find(path);
    if (file == files_.end()) {
      return ::iceberg::IOError("Missing encrypted fixture {}", path);
    }
    return std::make_unique<ManifestInputFile>(file->second, std::move(path));
  }
  ::iceberg::Result<std::unique_ptr<::iceberg::OutputFile>> NewOutputFile(
      std::string path) override {
    auto [file, inserted] =
        files_.try_emplace(path, std::make_shared<std::vector<uint8_t>>());
    return std::make_unique<FixtureOutputFile>(std::move(path), file->second);
  }

 private:
  std::map<std::string, std::shared_ptr<std::vector<uint8_t>>> files_;
};

::iceberg::Result<std::shared_ptr<::iceberg::NativeEncryptionKeyMetadata>>
encryptFixture(
    ::iceberg::FileIO& io,
    ::iceberg::StandardEncryptionManager& manager,
    std::string path,
    ManifestBytes plaintext) {
  ICEBERG_ASSIGN_OR_RAISE(auto output, io.NewOutputFile(std::move(path)));
  ICEBERG_ASSIGN_OR_RAISE(auto encrypted, manager.Encrypt(std::move(output)));
  auto* native =
      dynamic_cast<::iceberg::NativeEncryptionOutputFile*>(encrypted.get());
  if (!native) {
    return ::iceberg::Invalid("Expected native encryption output file");
  }
  ICEBERG_ASSIGN_OR_RAISE(auto stream, native->Create());
  ICEBERG_RETURN_UNEXPECTED(
      stream->Write(std::as_bytes(std::span(*plaintext))));
  ICEBERG_RETURN_UNEXPECTED(stream->Close());
  ICEBERG_ASSIGN_OR_RAISE(auto length, stream->StoredLength());
  return native->key_metadata().CopyWithLength(length);
}

std::string avroJsonBytes(std::span<const uint8_t> bytes) {
  constexpr std::string_view hex = "0123456789abcdef";
  std::string result;
  for (auto byte : bytes) {
    result.append("\\u00");
    result.push_back(hex[byte >> 4]);
    result.push_back(hex[byte & 15]);
  }
  return result;
}

TEST_F(IcebergAvroReaderTest, manifestListSingleValuePruning) {
  // TestInclusiveManifestEvaluator.testNotEqWithSingleValue and
  // testNotInWithSingleValue, using summaries decoded from an Avro manifest
  // list.
  using ::iceberg::Literal;
  struct Case {
    Literal lower;
    Literal upper;
    Literal excluded;
    Literal other;
    bool containsNull;
    std::optional<bool> containsNaN;
    bool mightMatch;
  };
  const std::vector<Case> cases{
      {Literal::String("a"),
       Literal::String("z"),
       Literal::String("a"),
       Literal::String("b"),
       false,
       false,
       true},
      {Literal::String("a"),
       Literal::String("a"),
       Literal::String("a"),
       Literal::String("b"),
       false,
       false,
       false},
      {Literal::String("a"),
       Literal::String("a"),
       Literal::String("b"),
       Literal::String("c"),
       false,
       false,
       true},
      {Literal::String("a"),
       Literal::String("a"),
       Literal::String("a"),
       Literal::String("b"),
       true,
       false,
       true},
      {Literal::Float(5),
       Literal::Float(5),
       Literal::Float(5),
       Literal::Float(10),
       false,
       true,
       true},
      {Literal::Float(5),
       Literal::Float(5),
       Literal::Float(5),
       Literal::Float(10),
       false,
       std::nullopt,
       true},
      {Literal::Float(5),
       Literal::Float(5),
       Literal::Float(5),
       Literal::Float(10),
       false,
       false,
       false}};
  std::string listSchema(kManifestListSchema);
  listSchema.insert(
      listSchema.find(R"({"name": "lower_bound")"),
      R"({"name":"contains_nan","field-id":518,"type":["null","boolean"]},)");
  for (const auto& item : cases) {
    auto lower = item.lower.Serialize();
    ASSERT_TRUE(lower.has_value()) << lower.error().message;
    auto upper = item.upper.Serialize();
    ASSERT_TRUE(upper.has_value()) << upper.error().message;
    std::string record(kManifestListRecord);
    record.erase(record.find(R"("partitions")"));
    const std::string nan = item.containsNaN
        ? (*item.containsNaN ? R"({"boolean":true})" : R"({"boolean":false})")
        : "null";
    record += R"("partitions":{"array":[{"contains_null":)" +
        std::string(item.containsNull ? "true" : "false") +
        R"(,"contains_nan":)" + nan + R"(,"lower_bound":{"bytes":")" +
        avroJsonBytes(*lower) + R"("},"upper_bound":{"bytes":")" +
        avroJsonBytes(*upper) + R"("}}]}})";
    auto list = ::iceberg::ManifestListReader::Make(
        kManifestPath,
        std::make_shared<ManifestFileIO>(
            writeAvro(listSchema.c_str(), {record})));
    ASSERT_TRUE(list.has_value()) << list.error().message;
    auto files = (*list)->Files();
    ASSERT_TRUE(files.has_value()) << files.error().message;
    ASSERT_EQ(files->size(), 1);
    auto schema = std::make_shared<::iceberg::Schema>(std::vector{
        ::iceberg::SchemaField::MakeOptional(1, "part", item.lower.type())});
    auto spec = ::iceberg::PartitionSpec::Make(
        *schema,
        4,
        {{1, 1000, "part", ::iceberg::Transform::Identity()}},
        false);
    ASSERT_TRUE(spec.has_value()) << spec.error().message;
    std::shared_ptr<::iceberg::PartitionSpec> sharedSpec = std::move(*spec);
    for (auto expression :
         {::iceberg::Expressions::NotEqual("part", item.excluded),
          ::iceberg::Expressions::NotIn(
              "part", std::vector{item.excluded, item.other})}) {
      auto eval = ::iceberg::ManifestEvaluator::MakeRowFilter(
          expression, sharedSpec, *schema);
      ASSERT_TRUE(eval.has_value()) << eval.error().message;
      auto result = (*eval)->Evaluate(files->front());
      ASSERT_TRUE(result.has_value()) << result.error().message;
      EXPECT_EQ(*result, item.mightMatch);
    }
  }
}

TEST_F(IcebergAvroReaderTest, encryptedManifestAndList) {
  auto kmsResult = ::iceberg::InMemoryKms::Make(
      {{"fixture-master", std::vector<uint8_t>(16, 0x42)}});
  ASSERT_TRUE(kmsResult.has_value()) << kmsResult.error().message;
  std::shared_ptr<::iceberg::KeyManagementClient> kms = std::move(*kmsResult);
  auto writer =
      ::iceberg::StandardEncryptionManager::Make({}, "fixture-master", 16, kms);
  ASSERT_TRUE(writer.has_value()) << writer.error().message;
  auto rawIO = std::make_shared<EncryptedFixtureFileIO>();
  auto header = legacyManifestHeader();
  header["partition-spec-id"] = {'4'};
  auto manifestBytes = writeAvro(kManifestSchema, {kManifestRecord}, header);
  auto manifestKeyMetadata =
      encryptFixture(*rawIO, **writer, "data-manifest.avro", manifestBytes);
  ASSERT_TRUE(manifestKeyMetadata.has_value())
      << manifestKeyMetadata.error().message;
  auto manifestKey = (*manifestKeyMetadata)->buffer();
  auto encryptedManifest = rawIO->NewInputFile("data-manifest.avro");
  ASSERT_TRUE(encryptedManifest.has_value())
      << encryptedManifest.error().message;
  auto storedLength = (*encryptedManifest)->Size();
  ASSERT_TRUE(storedLength.has_value()) << storedLength.error().message;

  std::string listSchema(kManifestListSchema);
  listSchema.insert(
      listSchema.find(R"({"name": "partitions")"),
      R"({"name":"key_metadata","field-id":519,"type":["null","bytes"]},)");
  std::string listRecord(kManifestListRecord);
  listRecord.insert(
      listRecord.find(R"("partitions")"),
      R"("key_metadata":{"bytes":")" + avroJsonBytes(manifestKey) + R"("},)");
  constexpr std::string_view length = R"("manifest_length": 321)";
  listRecord.replace(
      listRecord.find(length),
      length.size(),
      R"("manifest_length": )" + std::to_string(*storedLength));
  constexpr std::string_view content = R"("content": 1)";
  listRecord.replace(
      listRecord.find(content), content.size(), R"("content": 0)");
  auto listBytes = writeAvro(listSchema.c_str(), {listRecord});
  auto listKeyMetadata =
      encryptFixture(*rawIO, **writer, "list.avro", listBytes);
  ASSERT_TRUE(listKeyMetadata.has_value()) << listKeyMetadata.error().message;
  auto listKey = (*listKeyMetadata)->buffer();
  auto keys = (*writer)->RegisterKeyMetadata(**listKeyMetadata);
  ASSERT_TRUE(keys.has_value()) << keys.error().message;
  // Reopen using the serialized table keys and a newly constructed manager.
  auto encryption = ::iceberg::EncryptionManagerRegistry::Make(
      (*writer)->encryption_keys(),
      ::iceberg::TableProperties::FromMap(
          {{"encryption.key-id", "fixture-master"}}),
      kms);
  ASSERT_TRUE(encryption.has_value()) << encryption.error().message;
  auto wrapped = ::iceberg::FileIO::WithEncryption(rawIO, *encryption);
  ASSERT_TRUE(wrapped.has_value()) << wrapped.error().message;
  auto io = *wrapped;

  ::iceberg::Snapshot snapshot{};
  snapshot.manifest_list = "list.avro";
  snapshot.key_id = keys->file_key.key_id;
  ::iceberg::SnapshotReader snapshotReader(&snapshot);
  auto fromSnapshot = snapshotReader.Manifests(io);
  ASSERT_TRUE(fromSnapshot.has_value()) << fromSnapshot.error().message;
  ASSERT_EQ(fromSnapshot->size(), 1);
  EXPECT_EQ(fromSnapshot->front().key_metadata, manifestKey);
  auto snapshotManifest =
      ::iceberg::ManifestReader::Make(fromSnapshot->front(), io);
  ASSERT_TRUE(snapshotManifest.has_value()) << snapshotManifest.error().message;
  auto snapshotEntries = (*snapshotManifest)->LiveEntries();
  ASSERT_TRUE(snapshotEntries.has_value()) << snapshotEntries.error().message;
  ASSERT_EQ(snapshotEntries->size(), 1);
  EXPECT_EQ(snapshotEntries->front().data_file->file_path, kDataFilePath);

  // A key ID must be resolved through the encryption manager before decoding.
  ::iceberg::SnapshotReader plainSnapshotReader(&snapshot);
  auto plainList = plainSnapshotReader.Manifests(rawIO);
  ASSERT_FALSE(plainList.has_value());
  EXPECT_EQ(plainList.error().kind, ::iceberg::ErrorKind::kNotSupported);
  snapshot.key_id = "unknown-key";
  ::iceberg::SnapshotReader missingKeyReader(&snapshot);
  EXPECT_FALSE(missingKeyReader.Manifests(io).has_value());

  auto noKey = ::iceberg::ManifestListReader::Make("list.avro", io);
  EXPECT_FALSE(noKey.has_value());
  auto list = ::iceberg::ManifestListReader::Make("list.avro", io, listKey);
  ASSERT_TRUE(list.has_value()) << list.error().message;
  auto files = (*list)->Files();
  ASSERT_TRUE(files.has_value()) << files.error().message;
  ASSERT_EQ(files->size(), 1);
  EXPECT_EQ(files->front().key_metadata, manifestKey);
  auto manifest = ::iceberg::ManifestReader::Make(files->front(), io);
  ASSERT_TRUE(manifest.has_value()) << manifest.error().message;
  auto entries = (*manifest)->LiveEntries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 1);
  EXPECT_EQ(entries->front().data_file->record_count, 12);
  EXPECT_EQ(entries->front().data_file->partition_spec_id, 4);

  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 4, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  auto inherited =
      ::iceberg::InheritableMetadataFactory::FromManifest(files->front());
  ASSERT_TRUE(inherited.has_value()) << inherited.error().message;
  auto byPath = ::iceberg::ManifestReader::Make(
      files->front().manifest_path,
      files->front().manifest_length,
      io,
      schema,
      std::move(*spec),
      std::move(*inherited),
      std::nullopt,
      true,
      files->front().key_metadata);
  ASSERT_TRUE(byPath.has_value()) << byPath.error().message;
  auto pathEntries = (*byPath)->LiveEntries();
  ASSERT_TRUE(pathEntries.has_value()) << pathEntries.error().message;
  ASSERT_EQ(pathEntries->size(), 1);
  EXPECT_EQ(pathEntries->front().data_file->record_count, 12);

  // The plain FileIO rejects encrypted metadata explicitly.
  auto plain = ::iceberg::ManifestReader::Make(
      files->front(),
      std::make_shared<ManifestFileIO>(manifestBytes, "data-manifest.avro"));
  ASSERT_FALSE(plain.has_value());
  EXPECT_EQ(plain.error().kind, ::iceberg::ErrorKind::kNotSupported);
}

TEST_F(IcebergAvroReaderTest, encryptedManifestListKeyRotation) {
  // TestManifestListEncryption.testKeyWrappingAndRotation: three snapshots,
  // two KEKs, and a fresh reader capable of reading every older list.
  auto kmsResult = ::iceberg::InMemoryKms::Make(
      {{"fixture-master", std::vector<uint8_t>(16, 0x42)}});
  ASSERT_TRUE(kmsResult.has_value()) << kmsResult.error().message;
  std::shared_ptr<::iceberg::KeyManagementClient> kms = std::move(*kmsResult);
  auto writer =
      ::iceberg::StandardEncryptionManager::Make({}, "fixture-master", 16, kms);
  ASSERT_TRUE(writer.has_value()) << writer.error().message;
  auto rawIO = std::make_shared<EncryptedFixtureFileIO>();
  auto bytes = writeAvro(kManifestListSchema, {kManifestListRecord});
  std::vector<::iceberg::Snapshot> snapshots;
  std::vector<std::string> kekIds;
  for (int days : {0, 30, 800}) {
    ::iceberg::StandardEncryptionManagerTestAccess::SetTimeShift(
        **writer, std::chrono::hours(24LL * days));
    ::iceberg::Snapshot snapshot{};
    snapshot.manifest_list = "list-" + std::to_string(days) + ".avro";
    auto encrypted =
        encryptFixture(*rawIO, **writer, snapshot.manifest_list, bytes);
    ASSERT_TRUE(encrypted.has_value()) << encrypted.error().message;
    auto keys = (*writer)->RegisterKeyMetadata(**encrypted);
    ASSERT_TRUE(keys.has_value()) << keys.error().message;
    snapshot.key_id = keys->file_key.key_id;
    kekIds.push_back(keys->key_encryption_key.key_id);
    snapshots.push_back(std::move(snapshot));
  }
  EXPECT_EQ(kekIds[0], kekIds[1]);
  EXPECT_NE(kekIds[0], kekIds[2]);
  EXPECT_EQ((*writer)->encryption_keys().size(), 5);
  auto manager = ::iceberg::StandardEncryptionManager::Make(
      (*writer)->encryption_keys(), "fixture-master", 16, kms);
  ASSERT_TRUE(manager.has_value()) << manager.error().message;
  auto io = ::iceberg::FileIO::WithEncryption(rawIO, *manager);
  ASSERT_TRUE(io.has_value()) << io.error().message;
  for (const auto& snapshot : snapshots) {
    ::iceberg::SnapshotReader reader(&snapshot);
    auto files = reader.Manifests(*io);
    ASSERT_TRUE(files.has_value()) << files.error().message;
    ASSERT_EQ(files->size(), 1);
    EXPECT_EQ(files->front().manifest_path, "data-manifest.avro");
    EXPECT_EQ(files->front().sequence_number, 7);
    EXPECT_EQ(files->front().added_files_count, 2);
  }
}

const std::filesystem::path kFixtureRoot{AXIOM_ICEBERG_FIXTURE_ROOT};

ManifestBytes readFixtureBytes(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input) {
    return nullptr;
  }
  return std::make_shared<const std::vector<uint8_t>>(
      std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}

constexpr std::string_view kFixtureWarehouse = "viewfs://iceberg-fixtures/";

class TableFixtureFileIO final : public ::iceberg::FileIO {
 public:
  ::iceberg::Result<std::unique_ptr<::iceberg::InputFile>> NewInputFile(
      std::string location) override {
    std::string_view object = location;
    if (!object.starts_with(kFixtureWarehouse)) {
      return ::iceberg::IOError("Unknown fixture URI {}", location);
    }
    object.remove_prefix(kFixtureWarehouse.size());
    auto bytes = readFixtureBytes(kFixtureRoot / object);
    if (!bytes) {
      return ::iceberg::IOError("Cannot read table fixture {}", location);
    }
    return std::make_unique<ManifestInputFile>(
        std::move(bytes), std::move(location));
  }
};

::iceberg::Result<std::unique_ptr<::iceberg::TableMetadata>> readTableFixture(
    TableFixtureFileIO& io,
    std::string_view name,
    std::string_view metadataFile) {
  std::string location(kFixtureWarehouse);
  location.append(name).append("/metadata/").append(metadataFile);
  return ::iceberg::TableMetadataUtil::Read(io, location);
}

TEST_F(IcebergAvroReaderTest, encryptedManifestVersions) {
  // TestManifestEncryption inherits the reader assertions of
  // TestManifestWriterVersions. Exercise encrypted data and delete manifests
  // from every supported metadata version, including persisted row IDs.
  auto kmsResult = ::iceberg::InMemoryKms::Make(
      {{"fixture-master", std::vector<uint8_t>(16, 0x42)}});
  ASSERT_TRUE(kmsResult.has_value()) << kmsResult.error().message;
  std::shared_ptr<::iceberg::KeyManagementClient> kms = std::move(*kmsResult);
  auto manager =
      ::iceberg::StandardEncryptionManager::Make({}, "fixture-master", 16, kms);
  ASSERT_TRUE(manager.has_value()) << manager.error().message;
  auto rawIO = std::make_shared<EncryptedFixtureFileIO>();
  auto encryptedIO = ::iceberg::FileIO::WithEncryption(rawIO, *manager);
  ASSERT_TRUE(encryptedIO.has_value()) << encryptedIO.error().message;
  auto fixtureIO = std::make_shared<TableFixtureFileIO>();
  size_t checked = 0;
  for (std::string_view table :
       {"identity_partitions_v1",
        "equality_deletes_v2",
        "deletion_vectors_v3",
        "manifest_rewrite_v4"}) {
    SCOPED_TRACE(table);
    size_t before = checked;
    for (const auto& item : std::filesystem::directory_iterator(
             kFixtureRoot / table / "metadata")) {
      if (!item.path().filename().string().starts_with("snap-"))
        continue;
      auto listPath = std::string(kFixtureWarehouse) +
          std::filesystem::relative(item.path(), kFixtureRoot).generic_string();
      auto list = ::iceberg::ManifestListReader::Make(listPath, fixtureIO);
      ASSERT_TRUE(list.has_value()) << list.error().message;
      auto manifests = (*list)->Files();
      ASSERT_TRUE(manifests.has_value()) << manifests.error().message;
      for (const auto& manifest : *manifests) {
        auto plain = ::iceberg::ManifestReader::Make(manifest, fixtureIO);
        ASSERT_TRUE(plain.has_value()) << plain.error().message;
        auto expected = (*plain)->Entries();
        ASSERT_TRUE(expected.has_value()) << expected.error().message;
        auto bytes = readFixtureBytes(
            kFixtureRoot /
            std::string_view(manifest.manifest_path)
                .substr(kFixtureWarehouse.size()));
        ASSERT_TRUE(bytes);
        auto encryptedManifest = manifest;
        encryptedManifest.manifest_path =
            "encrypted-manifest-" + std::to_string(checked) + ".avro";
        auto key = encryptFixture(
            *rawIO, **manager, encryptedManifest.manifest_path, bytes);
        ASSERT_TRUE(key.has_value()) << key.error().message;
        encryptedManifest.key_metadata = (*key)->buffer();
        auto input = rawIO->NewInputFile(encryptedManifest.manifest_path);
        ASSERT_TRUE(input.has_value()) << input.error().message;
        auto length = (*input)->Size();
        ASSERT_TRUE(length.has_value()) << length.error().message;
        encryptedManifest.manifest_length = *length;
        auto reader =
            ::iceberg::ManifestReader::Make(encryptedManifest, *encryptedIO);
        ASSERT_TRUE(reader.has_value()) << reader.error().message;
        auto entries = (*reader)->Entries();
        ASSERT_TRUE(entries.has_value()) << entries.error().message;
        EXPECT_EQ(*entries, *expected);
        ASSERT_EQ(entries->size(), expected->size());
        for (size_t i = 0; i < entries->size(); ++i) {
          EXPECT_EQ(entries->at(i).data_file->file_ordinal, i);
          EXPECT_EQ(
              entries->at(i).data_file->manifest_location,
              encryptedManifest.manifest_path);
        }
        ++checked;
      }
    }
    EXPECT_GT(checked, before);
  }
}

class IdentityPartitionsTest : public IcebergAvroReaderTest,
                               public ::testing::WithParamInterface<bool> {};

TEST_P(IdentityPartitionsTest, readsManifestAndList) {
  auto uuid =
      ::iceberg::Uuid::FromString("00112233-4455-6677-8899-aabbccddeeff");
  ASSERT_TRUE(uuid.has_value()) << uuid.error().message;
  const std::vector expectedPartition{
      ::iceberg::Literal::Decimal(-12345, 10, 2),
      ::iceberg::Literal::TimestampTz(1700000000123456),
      ::iceberg::Literal::UUID(*uuid),
      ::iceberg::Literal::Null(::iceberg::fixed(3))};

  auto io = std::make_shared<TableFixtureFileIO>();
  auto table =
      readTableFixture(*io, "identity_partitions_v1", "v2.metadata.json");
  ASSERT_TRUE(table.has_value()) << table.error().message;
  EXPECT_EQ((*table)->format_version, 1);
  auto schema = (*table)->Schema();
  ASSERT_TRUE(schema.has_value()) << schema.error().message;
  auto snapshot = (*table)->Snapshot();
  ASSERT_TRUE(snapshot.has_value()) << snapshot.error().message;

  auto spec = (*table)->PartitionSpec();
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  const auto compressed = GetParam();
  const auto listPath = compressed ? std::string(kFixtureWarehouse) +
          "manifest_codecs/manifest_list_bzip2.avro"
                                   : (*snapshot)->manifest_list;
  auto listReader = ::iceberg::ManifestListReader::Make(listPath, io);
  ASSERT_TRUE(listReader.has_value()) << listReader.error().message;
  auto metadata = (*listReader)->Metadata();
  ASSERT_TRUE(metadata.has_value()) << metadata.error().message;
  EXPECT_EQ(metadata->at("format-version"), "1");
  auto manifests = (*listReader)->Files();
  ASSERT_TRUE(manifests.has_value()) << manifests.error().message;
  ASSERT_EQ(manifests->size(), 1);
  auto manifest = manifests->front();
  EXPECT_EQ(manifest.added_snapshot_id, (*snapshot)->snapshot_id);
  EXPECT_EQ(manifest.sequence_number, 0);
  EXPECT_EQ(manifest.min_sequence_number, 0);
  EXPECT_EQ(manifest.added_files_count, 1);
  EXPECT_EQ(manifest.existing_files_count, 0);
  EXPECT_EQ(manifest.deleted_files_count, 0);
  EXPECT_EQ(manifest.added_rows_count, 12);
  EXPECT_EQ(manifest.existing_rows_count, 0);
  EXPECT_EQ(manifest.deleted_rows_count, 0);
  EXPECT_EQ(manifest.partitions.size(), 4);
  if (compressed) {
    manifest.manifest_path =
        std::string(kFixtureWarehouse) + "manifest_codecs/manifest_xz.avro";
    auto input = io->NewInputFile(manifest.manifest_path);
    ASSERT_TRUE(input.has_value()) << input.error().message;
    auto length = (*input)->Size();
    ASSERT_TRUE(length.has_value()) << length.error().message;
    manifest.manifest_length = *length;
  }

  auto reader = compressed
      ? ::iceberg::ManifestReader::Make(manifest, io)
      : ::iceberg::ManifestReader::Make(manifest, io, *schema, *spec);
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->LiveEntries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 1);
  ASSERT_TRUE(entries->front().data_file);
  const auto& file = *entries->front().data_file;
  EXPECT_TRUE(file.file_path.ends_with("/data/data.parquet"));
  auto dataFile = io->NewInputFile(file.file_path);
  ASSERT_TRUE(dataFile.has_value()) << dataFile.error().message;
  auto size = (*dataFile)->Size();
  ASSERT_TRUE(size.has_value()) << size.error().message;
  EXPECT_EQ(*size, file.file_size_in_bytes);
  EXPECT_EQ(file.record_count, 12);
  EXPECT_EQ(
      file.value_counts,
      (std::map<int32_t, int64_t>{{1, 12}, {2, 12}, {3, 12}, {4, 12}}));
  EXPECT_EQ(file.null_value_counts.at(4), 12);
  EXPECT_EQ(file.split_offsets, (std::vector<int64_t>{4}));
  EXPECT_FALSE(file.first_row_id.has_value());
  auto path = (*spec)->PartitionPath(file.partition);
  ASSERT_TRUE(path.has_value()) << path.error().message;
  EXPECT_EQ(
      *path,
      "price=-123.45/created_at=2023-11-14T22%3A13%3A20.123456%2B00%3A00/"
      "key=00112233-4455-6677-8899-aabbccddeeff/code=null");
  auto partitions = std::make_shared<::iceberg::PartitionSet>();
  partitions->add(
      manifest.partition_spec_id,
      ::iceberg::PartitionValues(expectedPartition));
  EXPECT_TRUE(partitions->contains(manifest.partition_spec_id, file.partition));
  auto filtered = (*reader)->FilterPartitions(partitions).LiveEntries();
  ASSERT_TRUE(filtered.has_value()) << filtered.error().message;
  ASSERT_EQ(filtered->size(), 1);
  EXPECT_EQ(filtered->front().data_file->file_path, file.file_path);
  ASSERT_EQ(file.partition.num_fields(), expectedPartition.size());
  for (size_t i = 0; i < expectedPartition.size(); ++i) {
    auto value = file.partition.ValueAt(i);
    ASSERT_TRUE(value.has_value()) << value.error().message;
    if (expectedPartition[i].IsNull()) {
      EXPECT_TRUE(value->get().IsNull());
    } else {
      EXPECT_EQ(value->get(), expectedPartition[i]);
    }
  }
}

INSTANTIATE_TEST_SUITE_P(
    ManifestCodecs,
    IdentityPartitionsTest,
    ::testing::Bool());

TEST_F(IcebergAvroReaderTest, v4ManifestRewrite) {
  auto io = std::make_shared<TableFixtureFileIO>();
  const auto directory = kFixtureRoot / "manifest_rewrite_v4" / "metadata";
  std::map<int64_t, std::vector<::iceberg::ManifestEntry>> snapshots;
  for (const auto& file : std::filesystem::directory_iterator(directory)) {
    if (!file.path().filename().string().starts_with("snap-") ||
        file.path().extension() != ".avro") {
      continue;
    }
    const auto listPath = std::string(kFixtureWarehouse) +
        std::filesystem::relative(file.path(), kFixtureRoot).generic_string();
    auto list = ::iceberg::ManifestListReader::Make(listPath, io);
    ASSERT_TRUE(list.has_value()) << list.error().message;
    auto metadata = (*list)->Metadata();
    ASSERT_TRUE(metadata.has_value()) << metadata.error().message;
    EXPECT_EQ(metadata->at("format-version"), "4");
    const auto sequence = std::stoll(metadata->at("sequence-number"));
    auto files = (*list)->Files();
    ASSERT_TRUE(files.has_value()) << files.error().message;
    ASSERT_EQ(files->size(), 1);
    const auto& manifest = files->front();
    EXPECT_EQ(manifest.sequence_number, sequence);
    EXPECT_EQ(manifest.first_row_id, sequence == 1 ? 0 : 3);
    auto reader = ::iceberg::ManifestReader::Make(manifest, io);
    ASSERT_TRUE(reader.has_value()) << reader.error().message;
    auto entries = (*reader)->Entries();
    ASSERT_TRUE(entries.has_value()) << entries.error().message;
    for (size_t i = 0; i < entries->size(); ++i) {
      const auto& data = *entries->at(i).data_file;
      EXPECT_EQ(data.file_ordinal, i);
      EXPECT_EQ(data.manifest_location, manifest.manifest_path);
      EXPECT_EQ(data.file_format, ::iceberg::FileFormatType::kParquet);
      EXPECT_EQ(data.file_sequence_number, 1);
      EXPECT_EQ(data.data_sequence_number, 1);
      EXPECT_EQ(data.record_count, 1);
    }
    auto live = (*reader)->LiveEntries();
    ASSERT_TRUE(live.has_value()) << live.error().message;
    EXPECT_EQ(live->size(), sequence == 1 ? 3 : 2);
    auto bravo = std::ranges::find_if(*live, [](const auto& entry) {
      auto partition = entry.data_file->partition.ValueAt(0);
      return partition &&
          partition->get() == ::iceberg::Literal::String("bravo");
    });
    ASSERT_NE(bravo, live->end());
    auto filtered =
        (*reader)
            ->FilterPartitions(
                ::iceberg::Expressions::Equal(
                    "category", ::iceberg::Literal::String("bravo")))
            .FilterRows(
                ::iceberg::Expressions::Equal(
                    "id", ::iceberg::Literal::Long(3)))
            .LiveEntries();
    ASSERT_TRUE(filtered.has_value()) << filtered.error().message;
    ASSERT_EQ(filtered->size(), 1);
    EXPECT_EQ(
        filtered->front().data_file->file_path, bravo->data_file->file_path);
    EXPECT_EQ(
        filtered->front().data_file->file_ordinal,
        bravo->data_file->file_ordinal);
    auto contradictory =
        (*reader)
            ->FilterPartitions(
                ::iceberg::Expressions::Equal(
                    "category", ::iceberg::Literal::String("alpha")))
            .LiveEntries();
    ASSERT_TRUE(contradictory.has_value()) << contradictory.error().message;
    EXPECT_TRUE(contradictory->empty());
    (*reader)->FilterPartitions(std::shared_ptr<::iceberg::Expression>{});
    auto contradictoryRows = (*reader)
                                 ->FilterRows(
                                     ::iceberg::Expressions::Equal(
                                         "id", ::iceberg::Literal::Long(2)))
                                 .LiveEntries();
    ASSERT_TRUE(contradictoryRows.has_value())
        << contradictoryRows.error().message;
    EXPECT_TRUE(contradictoryRows->empty());
    // The file is the same when its containing manifest changes.
    const auto& actual = *bravo->data_file;
    auto expected = actual;
    expected.file_ordinal.reset();
    expected.manifest_location.reset();
    EXPECT_EQ(actual, expected);
    ++expected.record_count;
    EXPECT_NE(actual, expected);
    ASSERT_TRUE(snapshots.emplace(sequence, std::move(*entries)).second);
  }
  ASSERT_EQ(snapshots.size(), 2);
  ASSERT_EQ(snapshots.at(1).size(), 3);
  ASSERT_EQ(snapshots.at(2).size(), 3);
  std::map<std::string, int64_t> originalIds;
  for (const auto& entry : snapshots.at(1)) {
    EXPECT_EQ(entry.status, ::iceberg::ManifestStatus::kAdded);
    ASSERT_TRUE(entry.data_file->first_row_id.has_value());
    originalIds.emplace(
        entry.data_file->file_path, *entry.data_file->first_row_id);
  }
  size_t deleted = 0;
  for (const auto& entry : snapshots.at(2)) {
    const auto& data = *entry.data_file;
    ASSERT_TRUE(originalIds.contains(data.file_path));
    EXPECT_EQ(data.first_row_id, originalIds.at(data.file_path));
    if (entry.status == ::iceberg::ManifestStatus::kDeleted) {
      ++deleted;
    } else {
      EXPECT_EQ(entry.status, ::iceberg::ManifestStatus::kExisting);
    }
  }
  EXPECT_EQ(deleted, 1);
}

void expectBound(
    const std::optional<std::vector<uint8_t>>& bytes,
    const ::iceberg::Literal& expected) {
  ASSERT_TRUE(bytes.has_value());
  const auto bound = ::iceberg::Literal::Deserialize(*bytes, expected.type());
  ASSERT_TRUE(bound.has_value()) << bound.error().message;
  EXPECT_EQ(*bound, expected);
}

void expectPartitionValues(
    const ::iceberg::DataFile& file,
    const std::vector<::iceberg::Literal>& expected,
    bool nanWeight = false) {
  ASSERT_EQ(file.partition.num_fields(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    SCOPED_TRACE(i);
    const auto value = file.partition.ValueAt(i);
    ASSERT_TRUE(value.has_value()) << value.error().message;
    if (nanWeight && i == expected.size() - 1) {
      const auto* weight = std::get_if<double>(&value->get().value());
      ASSERT_NE(weight, nullptr);
      EXPECT_TRUE(std::isnan(*weight));
    } else {
      // The Iceberg manifest parser represents day partitions as int32 values.
      EXPECT_EQ(value->get().value(), expected[i].value());
    }
  }
}

TEST_F(IcebergAvroReaderTest, partitionTransformsAndDeletes) {
  using ::iceberg::DataFile;
  using ::iceberg::Literal;
  using ::iceberg::ManifestContent;

  const std::vector beforeEpoch{
      Literal::Int(3),
      Literal::String("alp"),
      Literal::Int(-1),
      Literal::Int(-1),
      Literal::Date(-1),
      Literal::Int(-1),
      Literal::Boolean(true),
      Literal::Binary({1, 2}),
      Literal::Double(NAN)};
  const std::vector afterEpoch{
      Literal::Int(3),
      Literal::String("zeb"),
      Literal::Int(0),
      Literal::Int(0),
      Literal::Date(1),
      Literal::Int(25),
      Literal::Boolean(false),
      Literal::Binary({3, 255}),
      Literal::Double(-1.5)};
  std::vector<Literal> nullPartition;
  for (const auto& value : beforeEpoch) {
    nullPartition.push_back(Literal::Null(value.type()));
  }

  for (int version : {2, 3}) {
    SCOPED_TRACE(version);
    auto io = std::make_shared<TableFixtureFileIO>();
    const auto* tableName =
        version == 2 ? "position_deletes_v2" : "deletion_vectors_v3";
    auto table = readTableFixture(*io, tableName, "v3.metadata.json");
    ASSERT_TRUE(table.has_value()) << table.error().message;
    auto schema = (*table)->Schema();
    ASSERT_TRUE(schema.has_value()) << schema.error().message;
    auto spec = (*table)->PartitionSpec();
    ASSERT_TRUE(spec.has_value()) << spec.error().message;
    auto snapshot = (*table)->Snapshot();
    ASSERT_TRUE(snapshot.has_value()) << snapshot.error().message;
    auto listReader =
        ::iceberg::ManifestListReader::Make((*snapshot)->manifest_list, io);
    ASSERT_TRUE(listReader.has_value()) << listReader.error().message;
    auto metadata = (*listReader)->Metadata();
    ASSERT_TRUE(metadata.has_value()) << metadata.error().message;
    EXPECT_EQ(metadata->at("format-version"), std::to_string(version));
    auto manifests = (*listReader)->Files();
    ASSERT_TRUE(manifests.has_value()) << manifests.error().message;
    ASSERT_EQ(manifests->size(), 2);

    std::map<ManifestContent, std::vector<::iceberg::ManifestEntry>> entries;
    for (const auto& manifest : *manifests) {
      const bool isData = manifest.content == ManifestContent::kData;
      SCOPED_TRACE(isData ? "data" : "delete");
      ASSERT_EQ(manifest.partitions.size(), beforeEpoch.size());
      for (size_t i = 0; i < manifest.partitions.size(); ++i) {
        SCOPED_TRACE(i);
        const auto& summary = manifest.partitions[i];
        EXPECT_EQ(summary.contains_null, isData);
        const bool weight = i == beforeEpoch.size() - 1;
        EXPECT_EQ(summary.contains_nan, weight);
        if (weight && !isData) {
          EXPECT_FALSE(summary.lower_bound.has_value());
          EXPECT_FALSE(summary.upper_bound.has_value());
        } else if (weight) {
          expectBound(summary.lower_bound, afterEpoch[i]);
          expectBound(summary.upper_bound, afterEpoch[i]);
        } else if (isData && i == 6) {
          expectBound(summary.lower_bound, afterEpoch[i]);
          expectBound(summary.upper_bound, beforeEpoch[i]);
        } else {
          expectBound(summary.lower_bound, beforeEpoch[i]);
          expectBound(
              summary.upper_bound, isData ? afterEpoch[i] : beforeEpoch[i]);
        }
      }
      EXPECT_EQ(manifest.sequence_number, isData ? 1 : 2);
      EXPECT_EQ(manifest.added_rows_count, isData ? 4 : 1);
      EXPECT_EQ(
          manifest.first_row_id,
          isData && version == 3 ? std::optional<int64_t>(0) : std::nullopt);

      auto reader =
          ::iceberg::ManifestReader::Make(manifest, io, *schema, *spec);
      ASSERT_TRUE(reader.has_value()) << reader.error().message;
      auto live = (*reader)->LiveEntries();
      ASSERT_TRUE(live.has_value()) << live.error().message;
      if (version == 3 && isData) {
        auto projected =
            (*reader)->Select({"file_path", "first_row_id"}).LiveEntries();
        ASSERT_TRUE(projected.has_value()) << projected.error().message;
        ASSERT_EQ(projected->size(), live->size());
        int64_t nextRowId = *manifest.first_row_id;
        for (size_t i = 0; i < projected->size(); ++i) {
          const auto& fullFile = *live->at(i).data_file;
          const auto& projectedFile = *projected->at(i).data_file;
          EXPECT_EQ(projectedFile.file_path, fullFile.file_path);
          EXPECT_EQ(fullFile.first_row_id, nextRowId);
          EXPECT_EQ(projectedFile.first_row_id, nextRowId);
          EXPECT_EQ(projectedFile.record_count, fullFile.record_count);
          EXPECT_EQ(projectedFile.file_ordinal, i);
          EXPECT_EQ(projectedFile.manifest_location, manifest.manifest_path);
          nextRowId += fullFile.record_count;
        }
        EXPECT_EQ(nextRowId, 4);
      }
      for (const auto& entry : *live) {
        ASSERT_TRUE(entry.data_file);
        EXPECT_EQ(entry.status, ::iceberg::ManifestStatus::kAdded);
        EXPECT_EQ(
            entry.data_file->file_sequence_number, manifest.sequence_number);
        EXPECT_EQ(
            entry.data_file->data_sequence_number, manifest.sequence_number);
        auto dataFile = io->NewInputFile(entry.data_file->file_path);
        ASSERT_TRUE(dataFile.has_value()) << dataFile.error().message;
        auto size = (*dataFile)->Size();
        ASSERT_TRUE(size.has_value()) << size.error().message;
        EXPECT_EQ(*size, entry.data_file->file_size_in_bytes);
      }
      ASSERT_TRUE(entries.emplace(manifest.content, std::move(*live)).second);
    }

    const auto& data = entries.at(ManifestContent::kData);
    ASSERT_EQ(data.size(), 3);
    std::string deletedDataPath;
    for (const auto& entry : data) {
      const auto& file = *entry.data_file;
      EXPECT_EQ(file.content, DataFile::Content::kData);
      EXPECT_EQ(file.file_format, ::iceberg::FileFormatType::kParquet);
      EXPECT_EQ(file.value_counts.at(1), file.record_count);
      EXPECT_EQ(file.split_offsets, (std::vector<int64_t>{4}));
      EXPECT_EQ(file.first_row_id.has_value(), version == 3);
      auto bucket = file.partition.ValueAt(0);
      ASSERT_TRUE(bucket.has_value()) << bucket.error().message;
      if (file.record_count == 2) {
        expectPartitionValues(file, beforeEpoch, /*nanWeight=*/true);
        EXPECT_EQ(file.nan_value_counts.at(10), 2);
        deletedDataPath = file.file_path;
      } else if (bucket->get().IsNull()) {
        expectPartitionValues(file, nullPartition);
        EXPECT_EQ(file.null_value_counts.at(2), 1);
      } else {
        expectPartitionValues(file, afterEpoch);
      }
    }
    ASSERT_FALSE(deletedDataPath.empty());

    const auto& deletes = entries.at(ManifestContent::kDeletes);
    ASSERT_EQ(deletes.size(), 1);
    const auto& file = *deletes.front().data_file;
    EXPECT_EQ(file.record_count, 1);
    EXPECT_EQ(file.content, DataFile::Content::kPositionDeletes);
    EXPECT_TRUE(file.equality_ids.empty());
    expectPartitionValues(file, beforeEpoch, /*nanWeight=*/true);
    if (version == 2) {
      EXPECT_EQ(file.file_format, ::iceberg::FileFormatType::kParquet);
      EXPECT_FALSE(file.content_offset.has_value());
      EXPECT_FALSE(file.content_size_in_bytes.has_value());
    } else {
      EXPECT_EQ(file.file_format, ::iceberg::FileFormatType::kPuffin);
      EXPECT_EQ(file.referenced_data_file, deletedDataPath);
      ASSERT_TRUE(file.content_offset.has_value());
      ASSERT_TRUE(file.content_size_in_bytes.has_value());
      EXPECT_GT(*file.content_offset, 0);
      EXPECT_GT(*file.content_size_in_bytes, 0);
      EXPECT_LE(
          *file.content_offset + *file.content_size_in_bytes,
          file.file_size_in_bytes);
    }
  }
}

TEST_F(IcebergAvroReaderTest, nanPartitionSetMatchesJava) {
  // Java PartitionSet uses StructLikeWrapper's type comparator and Java hash.
  // Different NaN encodings are equal within a float or double partition.
  auto io = std::make_shared<TableFixtureFileIO>();
  size_t checked = 0;
  for (const auto& item : std::filesystem::directory_iterator(
           kFixtureRoot / "position_deletes_v2/metadata")) {
    if (!item.path().filename().string().starts_with("snap-"))
      continue;
    auto location = std::string(kFixtureWarehouse) +
        "position_deletes_v2/metadata/" + item.path().filename().string();
    auto list = ::iceberg::ManifestListReader::Make(location, io);
    ASSERT_TRUE(list.has_value()) << list.error().message;
    auto manifests = (*list)->Files();
    ASSERT_TRUE(manifests.has_value()) << manifests.error().message;
    for (const auto& manifest : *manifests) {
      auto reader = ::iceberg::ManifestReader::Make(manifest, io);
      ASSERT_TRUE(reader.has_value()) << reader.error().message;
      auto entries = (*reader)->LiveEntries();
      ASSERT_TRUE(entries.has_value()) << entries.error().message;
      auto set = std::make_shared<::iceberg::PartitionSet>();
      std::vector<std::string> paths;
      for (const auto& entry : *entries) {
        ::iceberg::PartitionValues values;
        bool nan = false;
        for (const auto& value : entry.data_file->partition.values()) {
          if (value.IsNaN() &&
              value.type()->type_id() == ::iceberg::TypeId::kDouble) {
            values.AddValue(
                ::iceberg::Literal::Double(
                    std::bit_cast<double>(uint64_t{0xfff8000000000001ULL})));
            nan = true;
          } else
            values.AddValue(value);
        }
        if (nan) {
          set->add(manifest.partition_spec_id, std::move(values));
          EXPECT_TRUE(set->contains(
              manifest.partition_spec_id, entry.data_file->partition));
          paths.push_back(entry.data_file->file_path);
        }
      }
      if (!paths.empty()) {
        auto filtered = (*reader)->FilterPartitions(set).LiveEntries();
        ASSERT_TRUE(filtered.has_value()) << filtered.error().message;
        ASSERT_EQ(filtered->size(), paths.size());
        for (size_t i = 0; i < paths.size(); ++i)
          EXPECT_EQ(filtered->at(i).data_file->file_path, paths[i]);
        checked += paths.size();
      }
    }
  }
  EXPECT_GT(checked, 0);
  ::iceberg::PartitionSet floats;
  floats.add(
      0,
      ::iceberg::PartitionValues({::iceberg::Literal::Float(
          std::bit_cast<float>(uint32_t{0x7fc00000}))}));
  EXPECT_TRUE(floats.contains(
      0,
      ::iceberg::PartitionValues({::iceberg::Literal::Float(
          std::bit_cast<float>(uint32_t{0xffc00001}))})));
}

TEST_F(IcebergAvroReaderTest, partitionEvolutionFixture) {
  auto io = std::make_shared<TableFixtureFileIO>();
  auto table = readTableFixture(*io, "partition_evolution", "v5.metadata.json");
  ASSERT_TRUE(table.has_value()) << table.error().message;
  auto schema = (*table)->Schema();
  ASSERT_TRUE(schema.has_value()) << schema.error().message;
  auto snapshot = (*table)->Snapshot();
  ASSERT_TRUE(snapshot.has_value()) << snapshot.error().message;
  const ::iceberg::TableMetadataCache cache(table->get());
  auto specs = cache.GetPartitionSpecsById();
  ASSERT_TRUE(specs.has_value()) << specs.error().message;
  auto listReader =
      ::iceberg::ManifestListReader::Make((*snapshot)->manifest_list, io);
  ASSERT_TRUE(listReader.has_value()) << listReader.error().message;
  auto manifests = (*listReader)->Files();
  ASSERT_TRUE(manifests.has_value()) << manifests.error().message;
  ASSERT_EQ(manifests->size(), 2);

  std::map<int32_t, int64_t> rowsBySpec;
  for (const auto& manifest : *manifests) {
    SCOPED_TRACE(manifest.partition_spec_id);
    auto reader =
        ::iceberg::ManifestReader::Make(manifest, io, *schema, specs->get());
    ASSERT_TRUE(reader.has_value()) << reader.error().message;
    auto entries = (*reader)->LiveEntries();
    ASSERT_TRUE(entries.has_value()) << entries.error().message;
    for (const auto& entry : *entries) {
      ASSERT_TRUE(entry.data_file);
      const auto& file = *entry.data_file;
      EXPECT_EQ(file.partition_spec_id, manifest.partition_spec_id);
      EXPECT_EQ(
          file.partition.num_fields(), manifest.partition_spec_id == 0 ? 1 : 2);
      auto category = file.partition.ValueAt(0);
      ASSERT_TRUE(category.has_value()) << category.error().message;
      EXPECT_TRUE(std::holds_alternative<std::string>(category->get().value()));
      if (manifest.partition_spec_id == 1) {
        auto bucket = file.partition.ValueAt(1);
        ASSERT_TRUE(bucket.has_value()) << bucket.error().message;
        const auto* value = std::get_if<int32_t>(&bucket->get().value());
        ASSERT_NE(value, nullptr);
        EXPECT_GE(*value, 0);
        EXPECT_LT(*value, 4);
      }
      rowsBySpec[manifest.partition_spec_id] += file.record_count;
    }
  }
  EXPECT_EQ(rowsBySpec, (std::map<int32_t, int64_t>{{0, 6}, {1, 6}}));
}

TEST_F(IcebergAvroReaderTest, javaEqualityDeletes) {
  auto io = std::make_shared<TableFixtureFileIO>();
  auto table = readTableFixture(*io, "equality_deletes_v2", "v4.metadata.json");
  ASSERT_TRUE(table.has_value()) << table.error().message;
  auto schema = (*table)->Schema();
  ASSERT_TRUE(schema.has_value()) << schema.error().message;
  auto spec = (*table)->PartitionSpec();
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  auto snapshot = (*table)->Snapshot();
  ASSERT_TRUE(snapshot.has_value()) << snapshot.error().message;
  EXPECT_EQ((*snapshot)->sequence_number, 3);
  auto listReader =
      ::iceberg::ManifestListReader::Make((*snapshot)->manifest_list, io);
  ASSERT_TRUE(listReader.has_value()) << listReader.error().message;
  auto manifests = (*listReader)->Files();
  ASSERT_TRUE(manifests.has_value()) << manifests.error().message;
  ASSERT_EQ(manifests->size(), 3);

  int liveDeletes = 0;
  int replacedDeletes = 0;
  for (const auto& manifest : *manifests) {
    if (manifest.content != ::iceberg::ManifestContent::kDeletes) {
      continue;
    }
    EXPECT_EQ(manifest.added_snapshot_id, (*snapshot)->snapshot_id);
    EXPECT_EQ(manifest.sequence_number, 3);
    EXPECT_TRUE(manifest.partitions.empty());
    auto reader = ::iceberg::ManifestReader::Make(manifest, io, *schema, *spec);
    ASSERT_TRUE(reader.has_value()) << reader.error().message;
    auto entries = (*reader)->Entries();
    ASSERT_TRUE(entries.has_value()) << entries.error().message;
    ASSERT_EQ(entries->size(), 1);
    const auto& entry = entries->front();
    ASSERT_TRUE(entry.data_file);
    const auto& file = *entry.data_file;
    EXPECT_EQ(file.content, ::iceberg::DataFile::Content::kEqualityDeletes);
    EXPECT_EQ(file.equality_ids, (std::vector<int32_t>{1, 3}));
    EXPECT_EQ(file.record_count, 2);
    EXPECT_EQ(file.data_sequence_number, 2);
    EXPECT_FALSE(file.referenced_data_file.has_value());
    auto input = io->NewInputFile(file.file_path);
    ASSERT_TRUE(input.has_value()) << input.error().message;
    auto size = (*input)->Size();
    ASSERT_TRUE(size.has_value()) << size.error().message;
    EXPECT_EQ(*size, file.file_size_in_bytes);

    if (entry.status == ::iceberg::ManifestStatus::kDeleted) {
      ++replacedDeletes;
      EXPECT_EQ(file.file_sequence_number, 2);
      EXPECT_TRUE(
          file.file_path.ends_with("/equality-deletes-original.parquet"));
      auto live = (*reader)->LiveEntries();
      ASSERT_TRUE(live.has_value()) << live.error().message;
      EXPECT_TRUE(live->empty());
    } else {
      ++liveDeletes;
      EXPECT_EQ(entry.status, ::iceberg::ManifestStatus::kAdded);
      EXPECT_EQ(manifest.min_sequence_number, 2);
      EXPECT_EQ(file.file_sequence_number, 3);
      EXPECT_TRUE(file.file_path.ends_with("/equality-deletes.parquet"));
    }
  }
  EXPECT_EQ(liveDeletes, 1);
  EXPECT_EQ(replacedDeletes, 1);
}

TEST_F(IcebergAvroReaderTest, projectWithNameMapping) {
  auto bytes = writeAvro(
      R"({"type":"record","name":"root","fields":[
        {"name":"ignored","type":"int"},
        {"name":"history","type":{"type":"array","items":{"type":"map","values":
          {"type":"record","name":"event","fields":[{"name":"amount","type":"float"}]}}}}
      ]})",
      {R"({"ignored":99,"history":[{"first":{"amount":1.5}}]})"});
  using ::iceberg::MappedField;
  using ::iceberg::MappedFields;
  using ::iceberg::SchemaField;
  auto event = std::make_shared<::iceberg::StructType>(
      std::vector{SchemaField::MakeRequired(5, "value", ::iceberg::float64())});
  auto map = ::iceberg::map(
      SchemaField::MakeRequired(3, "key", ::iceberg::string()),
      SchemaField::MakeOptional(4, "value", event));
  auto schema =
      std::make_shared<::iceberg::Schema>(std::vector{SchemaField::MakeRequired(
          1,
          "events",
          ::iceberg::list(SchemaField::MakeOptional(2, "element", map)))});
  auto mapping = ::iceberg::NameMapping::Make(
      std::vector<MappedField>{
          {.names = {"history"},
           .field_id = 1,
           .nested_mapping = MappedFields::Make(
               {{.names = {"element"},
                 .field_id = 2,
                 .nested_mapping = MappedFields::Make(
                     {{.names = {"key"}, .field_id = 3},
                      {.names = {"value"},
                       .field_id = 4,
                       .nested_mapping = MappedFields::Make(
                           {{.names = {"amount"}, .field_id = 5}})}})}})}});

  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(std::move(bytes)),
       .projection = std::move(schema),
       .name_mapping = std::move(mapping)});
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto arrowSchema = (*reader)->Schema();
  ASSERT_TRUE(arrowSchema.has_value()) << arrowSchema.error().message;
  nanoarrow::UniqueSchema outputSchema(&*arrowSchema);
  auto batch = (*reader)->Next();
  ASSERT_TRUE(batch.has_value()) << batch.error().message;
  ASSERT_TRUE(batch->has_value());
  nanoarrow::UniqueArray output(&batch->value());
  nanoarrow::UniqueArrayView view;
  ArrowError error{};
  ASSERT_EQ(
      ArrowArrayViewInitFromSchema(view.get(), outputSchema.get(), &error),
      NANOARROW_OK)
      << error.message;
  ASSERT_EQ(
      ArrowArrayViewSetArray(view.get(), output.get(), &error), NANOARROW_OK)
      << error.message;
  ASSERT_EQ(view->length, 1);
  auto* entries = view->children[0]->children[0]->children[0];
  ASSERT_EQ(entries->length, 1);
  const auto key = ArrowArrayViewGetStringUnsafe(entries->children[0], 0);
  EXPECT_EQ(std::string_view(key.data, key.size_bytes), "first");
  EXPECT_EQ(
      ArrowArrayViewGetDoubleUnsafe(entries->children[1]->children[0], 0), 1.5);
}

// Iceberg Java supports decimals backed by Avro bytes or fixed values.
TEST_F(IcebergAvroReaderTest, decimalEncodingsAndPromotion) {
  auto bytes = writeAvro(
      R"({"type":"record","name":"root","fields":[
        {"name":"as_bytes","type":["null",{"type":"bytes","logicalType":"decimal","precision":5,"scale":2}]},
        {"name":"as_fixed","type":{"type":"fixed","name":"amount","size":3,"logicalType":"decimal","precision":5,"scale":2}}
      ]})",
      {R"({"as_bytes":{"bytes":"09"},"as_fixed":"\u000009"})",
       R"({"as_bytes":null,"as_fixed":"\u000009"})"});
  using ::iceberg::SchemaField;
  ::iceberg::ReaderOptions options{
      .path = std::string(kManifestPath),
      .io = std::make_shared<ManifestFileIO>(bytes),
      .projection = std::make_shared<::iceberg::Schema>(std::vector{
          SchemaField::MakeOptional(1, "as_bytes", ::iceberg::decimal(18, 2)),
          SchemaField::MakeRequired(
              2, "as_fixed", ::iceberg::decimal(18, 2))})};
  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro, options);
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto arrowSchema = (*reader)->Schema();
  ASSERT_TRUE(arrowSchema.has_value()) << arrowSchema.error().message;
  nanoarrow::UniqueSchema outputSchema(&*arrowSchema);
  auto batch = (*reader)->Next();
  ASSERT_TRUE(batch.has_value()) << batch.error().message;
  ASSERT_TRUE(batch->has_value());
  nanoarrow::UniqueArray output(&batch->value());
  nanoarrow::UniqueArrayView view;
  ArrowError error{};
  ASSERT_EQ(
      ArrowArrayViewInitFromSchema(view.get(), outputSchema.get(), &error),
      NANOARROW_OK)
      << error.message;
  ASSERT_EQ(
      ArrowArrayViewSetArray(view.get(), output.get(), &error), NANOARROW_OK)
      << error.message;
  ASSERT_EQ(view->length, 2);
  for (int i = 0; i < 2; ++i) {
    EXPECT_STREQ(outputSchema->children[i]->format, "d:18,2");
    EXPECT_FALSE(ArrowArrayViewIsNull(view->children[i], 0));
    ArrowDecimal decimal;
    ArrowDecimalInit(&decimal, 128, 18, 2);
    ArrowArrayViewGetDecimalUnsafe(view->children[i], 0, &decimal);
    EXPECT_EQ(ArrowDecimalGetIntUnsafe(&decimal), 12345);
  }
  EXPECT_TRUE(ArrowArrayViewIsNull(view->children[0], 1));
  EXPECT_FALSE(ArrowArrayViewIsNull(view->children[1], 1));
}

// Spark AvroLogicalTypeSuite covers dates and microsecond timestamps. Iceberg
// also uses time and nanosecond timestamps.
TEST_F(IcebergAvroReaderTest, legacyLogicalTypes) {
  auto bytes = writeAvro(
      R"({"type":"record","name":"root","fields":[
        {"name":"event_time","type":{"type":"long","logicalType":"timestamp-millis"}},
        {"name":"local_millis","type":{"type":"long","logicalType":"local-timestamp-millis"}},
        {"name":"local_micros","type":{"type":"long","logicalType":"local-timestamp-micros"}},
        {"name":"day","type":["null",{"type":"int","logicalType":"date"}]},
        {"name":"clock","type":{"type":"long","logicalType":"time-micros"}},
        {"name":"nanos","type":{"type":"long","logicalType":"timestamp-nanos","adjust-to-utc":true}},
        {"name":"status","type":{"type":"enum","name":"status_type","symbols":["OK","FAIL"]}}
      ]})",
      {R"({"event_time":-42,"local_millis":-42,"local_micros":1234567,"day":{"int":-1},"clock":43200000123,"nanos":-123456789,"status":"FAIL"})",
       R"({"event_time":0,"local_millis":0,"local_micros":0,"day":null,"clock":0,"nanos":0,"status":"OK"})"});
  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(std::move(bytes)),
       .projection = std::make_shared<::iceberg::Schema>(std::vector{
           ::iceberg::SchemaField::MakeRequired(
               1, "event_time", ::iceberg::timestamp_tz()),
           ::iceberg::SchemaField::MakeRequired(
               2, "status", ::iceberg::string()),
           ::iceberg::SchemaField::MakeRequired(
               3, "local_millis", ::iceberg::timestamp()),
           ::iceberg::SchemaField::MakeRequired(
               4, "local_micros", ::iceberg::timestamp()),
           ::iceberg::SchemaField::MakeOptional(5, "day", ::iceberg::date()),
           ::iceberg::SchemaField::MakeRequired(6, "clock", ::iceberg::time()),
           ::iceberg::SchemaField::MakeRequired(
               7, "nanos", ::iceberg::timestamptz_ns())})});
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto arrowSchema = (*reader)->Schema();
  ASSERT_TRUE(arrowSchema.has_value()) << arrowSchema.error().message;
  nanoarrow::UniqueSchema outputSchema(&*arrowSchema);
  auto batch = (*reader)->Next();
  ASSERT_TRUE(batch.has_value()) << batch.error().message;
  ASSERT_TRUE(batch->has_value());
  nanoarrow::UniqueArray output(&batch->value());
  nanoarrow::UniqueArrayView view;
  ArrowError error{};
  ASSERT_EQ(
      ArrowArrayViewInitFromSchema(view.get(), outputSchema.get(), &error),
      NANOARROW_OK)
      << error.message;
  ASSERT_EQ(
      ArrowArrayViewSetArray(view.get(), output.get(), &error), NANOARROW_OK)
      << error.message;
  ASSERT_EQ(view->length, 2);
  EXPECT_STREQ(outputSchema->children[0]->format, "tsu:UTC");
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[0], 0), -42000);
  EXPECT_STREQ(outputSchema->children[2]->format, "tsu:");
  EXPECT_STREQ(outputSchema->children[3]->format, "tsu:");
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[2], 0), -42000);
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[3], 0), 1234567);
  EXPECT_STREQ(outputSchema->children[4]->format, "tdD");
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[4], 0), -1);
  EXPECT_TRUE(ArrowArrayViewIsNull(view->children[4], 1));
  EXPECT_STREQ(outputSchema->children[5]->format, "ttu");
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[5], 0), 43200000123);
  EXPECT_STREQ(outputSchema->children[6]->format, "tsn:UTC");
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[6], 0), -123456789);
  const auto status = ArrowArrayViewGetStringUnsafe(view->children[1], 0);
  EXPECT_EQ(std::string_view(status.data, status.size_bytes), "FAIL");
}

TEST_F(IcebergAvroReaderTest, projectByIdInBatches) {
  auto bytes = writeAvro(
      R"({
        "type": "record",
        "name": "old_schema",
        "fields": [
          {"name": "ignored", "type": "int", "field-id": 5},
          {"name": "old_id", "type": "int", "field-id": 1},
          {"name": "old_label", "type": ["null", "string"], "field-id": 2},
          {"name": "code", "type": {"type": "fixed", "name": "bytes3", "size": 3}, "field-id": 6}
        ]
      })",
      {R"({"ignored": 99, "old_id": 11, "old_label": {"string": "first"}, "code": "abc"})",
       R"({"ignored": 99, "old_id": 22, "old_label": null, "code": "abc"})",
       R"({"ignored": 99, "old_id": 33, "old_label": {"string": "last"}, "code": "abc"})"});

  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(std::move(bytes)),
       .projection = std::make_shared<::iceberg::Schema>(std::vector{
           ::iceberg::SchemaField::MakeOptional(2, "label", ::iceberg::string())
               .WithInitialDefault(
                   std::make_shared<::iceberg::Literal>(
                       ::iceberg::Literal::String("default"))),
           ::iceberg::SchemaField::MakeRequired(1, "id", ::iceberg::int64()),
           ::iceberg::SchemaField::MakeRequired(3, "count", ::iceberg::int64())
               .WithInitialDefault(
                   std::make_shared<::iceberg::Literal>(
                       ::iceberg::Literal::Long(7))),
           ::iceberg::SchemaField::MakeOptional(
               4, "missing", ::iceberg::int32()),
           ::iceberg::SchemaField::MakeRequired(
               6, "code", ::iceberg::fixed(3))}),
       .properties = ::iceberg::ReaderProperties::FromMap(
           {{"read.batch-size", "2"}, {"read.avro.buffer-size", "32"}})});
  ASSERT_TRUE(reader.has_value()) << reader.error().message;

  auto schema = (*reader)->Schema();
  ASSERT_TRUE(schema.has_value()) << schema.error().message;
  nanoarrow::UniqueSchema outputSchema(&*schema);
  ASSERT_EQ(outputSchema->n_children, 5);
  EXPECT_STREQ(outputSchema->children[0]->name, "label");
  EXPECT_STREQ(outputSchema->children[1]->name, "id");
  EXPECT_STREQ(outputSchema->children[1]->format, "l");
  EXPECT_STREQ(outputSchema->children[2]->name, "count");
  EXPECT_STREQ(outputSchema->children[3]->name, "missing");
  EXPECT_STREQ(outputSchema->children[4]->name, "code");
  EXPECT_STREQ(outputSchema->children[4]->format, "w:3");

  struct ExpectedRow {
    int64_t id;
    std::optional<std::string_view> label;
  };
  const std::vector<std::vector<ExpectedRow>> expectedBatches{
      {{11, "first"}, {22, std::nullopt}}, {{33, "last"}}};
  ArrowError error{};
  nanoarrow::UniqueArrayView view;
  ASSERT_EQ(
      ArrowArrayViewInitFromSchema(view.get(), outputSchema.get(), &error),
      NANOARROW_OK)
      << error.message;
  for (const auto& expected : expectedBatches) {
    auto next = (*reader)->Next();
    ASSERT_TRUE(next.has_value()) << next.error().message;
    ASSERT_TRUE(next->has_value());
    nanoarrow::UniqueArray batch(&next->value());
    ASSERT_EQ(batch->length, expected.size());
    ASSERT_EQ(
        ArrowArrayViewSetArray(view.get(), batch.get(), &error), NANOARROW_OK)
        << error.message;
    ASSERT_EQ(
        ArrowArrayViewValidate(
            view.get(), NANOARROW_VALIDATION_LEVEL_FULL, &error),
        NANOARROW_OK)
        << error.message;
    for (size_t row = 0; row < expected.size(); ++row) {
      auto* labels = view->children[0];
      if (expected[row].label) {
        ASSERT_FALSE(ArrowArrayViewIsNull(labels, row));
        const auto label = ArrowArrayViewGetStringUnsafe(labels, row);
        EXPECT_EQ(
            std::string_view(label.data, label.size_bytes),
            *expected[row].label);
      } else {
        EXPECT_TRUE(ArrowArrayViewIsNull(labels, row));
      }
      EXPECT_EQ(
          ArrowArrayViewGetIntUnsafe(view->children[1], row), expected[row].id);
      EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[2], row), 7);
      EXPECT_TRUE(ArrowArrayViewIsNull(view->children[3], row));
      const auto code = ArrowArrayViewGetBytesUnsafe(view->children[4], row);
      EXPECT_EQ(std::string_view(code.data.as_char, code.size_bytes), "abc");
    }
  }
  auto end = (*reader)->Next();
  ASSERT_TRUE(end.has_value()) << end.error().message;
  EXPECT_FALSE(end->has_value());
  auto closed = (*reader)->Close();
  EXPECT_TRUE(closed.has_value()) << closed.error().message;
}

TEST_F(IcebergAvroReaderTest, nonNullFirstUnionDefaults) {
  // TestAvroOptionsWithNonNullDefaults tests non-null-first list and primitive
  // unions, including numeric promotion and preserving explicit nulls.
  auto bytes = writeAvro(
      R"({"type":"record","name":"root","fields":[
    {"name":"split_offsets","field-id":132,"type":[{"type":"array","element-id":133,"items":"long"},"null"],"default":[]},
    {"name":"record_count","field-id":103,"type":["int","null"],"default":-1}
  ]})",
      {R"({"split_offsets":{"array":[4,64]},"record_count":{"int":12}})",
       R"({"split_offsets":null,"record_count":null})"});
  auto projection = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::DataFile::kSplitOffsets,
      ::iceberg::SchemaField::MakeOptional(
          103, "record_count", ::iceberg::int64())
          .WithInitialDefault(
              std::make_shared<::iceberg::Literal>(
                  ::iceberg::Literal::Long(-1)))});
  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(bytes),
       .projection = projection});
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto schema = (*reader)->Schema();
  ASSERT_TRUE(schema.has_value()) << schema.error().message;
  nanoarrow::UniqueSchema outputSchema(&*schema);
  auto batch = (*reader)->Next();
  ASSERT_TRUE(batch.has_value()) << batch.error().message;
  ASSERT_TRUE(batch->has_value());
  nanoarrow::UniqueArray array(&batch->value());
  nanoarrow::UniqueArrayView view;
  ArrowError error{};
  ASSERT_EQ(
      ArrowArrayViewInitFromSchema(view.get(), outputSchema.get(), &error),
      NANOARROW_OK)
      << error.message;
  ASSERT_EQ(
      ArrowArrayViewSetArray(view.get(), array.get(), &error), NANOARROW_OK)
      << error.message;
  ASSERT_EQ(view->length, 2);
  auto* offsets = view->children[0];
  EXPECT_EQ(ArrowArrayViewListChildOffset(offsets, 0), 0);
  EXPECT_EQ(ArrowArrayViewListChildOffset(offsets, 1), 2);
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(offsets->children[0], 0), 4);
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(offsets->children[0], 1), 64);
  EXPECT_TRUE(ArrowArrayViewIsNull(offsets, 1));
  EXPECT_EQ(ArrowArrayViewGetIntUnsafe(view->children[1], 0), 12);
  EXPECT_TRUE(ArrowArrayViewIsNull(view->children[1], 1));
}

TEST_F(IcebergAvroReaderTest, missingRequiredField) {
  auto bytes = writeAvro(
      R"({"type": "record", "name": "old_schema", "fields": [
        {"name": "old_id", "type": "int", "field-id": 1}
      ]})",
      {R"({"old_id": 11})"});
  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(std::move(bytes)),
       .projection = std::make_shared<::iceberg::Schema>(
           std::vector{::iceberg::SchemaField::MakeRequired(
               2, "required", ::iceberg::int32())})});
  ASSERT_FALSE(reader.has_value());
  EXPECT_EQ(reader.error().kind, ::iceberg::ErrorKind::kInvalidSchema);
  EXPECT_EQ(reader.error().message, "Missing required Avro field required");
}

TEST_F(IcebergAvroReaderTest, duplicateFieldId) {
  auto bytes = writeAvro(
      R"({"type": "record", "name": "old_schema", "fields": [
        {"name": "first", "type": "int", "field-id": 1},
        {"name": "second", "type": "int", "field-id": 1}
      ]})",
      {R"({"first": 11, "second": 22})"});
  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(std::move(bytes)),
       .projection = std::make_shared<::iceberg::Schema>(
           std::vector{::iceberg::SchemaField::MakeRequired(
               1, "id", ::iceberg::int32())})});
  ASSERT_FALSE(reader.has_value());
  EXPECT_EQ(reader.error().kind, ::iceberg::ErrorKind::kInvalidSchema);
  EXPECT_EQ(reader.error().message, "Duplicate Avro field-id 1");
}

TEST_F(IcebergAvroReaderTest, plainIntDayPartition) {
  auto schema = std::make_shared<::iceberg::Schema>(
      std::vector{::iceberg::SchemaField::MakeOptional(
          1, "event_date", ::iceberg::date())});
  expectPartition(
      std::move(schema),
      ::iceberg::Transform::Day(),
      ::iceberg::Literal::Date(kPartitionValue),
      writeAvro(kManifestSchema, {kManifestRecord}));
}

TEST_F(IcebergAvroReaderTest, primitiveIdentityPartitions) {
  // Primitive types exercised by TestSchemaConversions, TestGenericAvro and
  // TestInternalAvro are also permitted as identity partition values.
  using ::iceberg::Literal;
  struct Case {
    std::string_view avroType;
    std::string_view jsonValue;
    Literal expected;
  };
  const std::vector<Case> cases{
      {R"("boolean")", "true", Literal::Boolean(true)},
      {R"("int")", "1234", Literal::Int(1234)},
      {R"("long")", "4294967296", Literal::Long(4294967296LL)},
      {R"("float")", "1.5", Literal::Float(1.5F)},
      {R"("double")", "2.5", Literal::Double(2.5)},
      {R"("string")", R"("hello")", Literal::String("hello")},
      {R"("bytes")", R"("abc")", Literal::Binary({'a', 'b', 'c'})}};
  for (const auto& item : cases) {
    SCOPED_TRACE(item.avroType);
    std::string schemaJson(kManifestSchema);
    constexpr std::string_view field = R"("type": "int", "field-id": 1000)";
    schemaJson.replace(
        schemaJson.find(field),
        field.size(),
        R"("type": )" + std::string(item.avroType) + R"(, "field-id": 1000)");
    std::string record(kManifestRecord);
    constexpr std::string_view value = R"("part": 1234)";
    record.replace(
        record.find(value),
        value.size(),
        R"("part": )" + std::string(item.jsonValue));
    auto schema = std::make_shared<::iceberg::Schema>(std::vector{
        ::iceberg::SchemaField::MakeOptional(1, "part", item.expected.type())});
    expectPartition(
        std::move(schema),
        ::iceberg::Transform::Identity(),
        item.expected,
        writeAvro(schemaJson.c_str(), {record}));
  }
}

TEST_F(IcebergAvroReaderTest, temporalIdentityPartitions) {
  using ::iceberg::Literal;
  const std::vector<std::pair<std::string_view, Literal>> types{
      {R"({"type":"int","logicalType":"date"})",
       Literal::Date(kPartitionValue)},
      {R"({"type":"long","logicalType":"time-micros"})",
       Literal::Time(kPartitionValue)},
      {R"({"type":"long","logicalType":"timestamp-micros","adjust-to-utc":false})",
       Literal::Timestamp(kPartitionValue)},
      {R"({"type":"long","logicalType":"timestamp-micros","adjust-to-utc":true})",
       Literal::TimestampTz(kPartitionValue)},
      {R"({"type":"long","logicalType":"timestamp-nanos","adjust-to-utc":false})",
       Literal::TimestampNs(kPartitionValue)},
      {R"({"type":"long","logicalType":"timestamp-nanos","adjust-to-utc":true})",
       Literal::TimestampTzNs(kPartitionValue)}};
  for (const auto& [avroType, expected] : types) {
    SCOPED_TRACE(expected.type()->ToString());
    std::string schemaJson(kManifestSchema);
    constexpr std::string_view field = R"("type": "int", "field-id": 1000)";
    schemaJson.replace(
        schemaJson.find(field),
        field.size(),
        R"("type": )" + std::string(avroType) + R"(, "field-id": 1000)");
    auto schema = std::make_shared<::iceberg::Schema>(std::vector{
        ::iceberg::SchemaField::MakeOptional(1, "part", expected.type())});
    expectPartition(
        std::move(schema),
        ::iceberg::Transform::Identity(),
        expected,
        writeAvro(schemaJson.c_str(), {kManifestRecord}));
  }
}

TEST_F(IcebergAvroReaderTest, droppedPartitionSource) {
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(2, "payload", ::iceberg::string())});
  expectPartition(
      std::move(schema),
      ::iceberg::Transform::Identity(),
      ::iceberg::Literal::Null(::iceberg::unknown()),
      writeAvro(kManifestSchema, {kManifestRecord}));
}

TEST_F(IcebergAvroReaderTest, voidPartition) {
  std::string record(kManifestRecord);
  constexpr std::string_view value = R"("part": 1234)";
  record.replace(record.find(value), value.size(), R"("part": null)");
  const std::vector<
      std::pair<std::shared_ptr<::iceberg::PrimitiveType>, std::string_view>>
      types{
          {::iceberg::int32(), "int"},
          {::iceberg::geometry(), "bytes"},
          {::iceberg::geography(), "bytes"}};
  for (const auto& [type, avroType] : types) {
    std::string schemaJson(kManifestSchema);
    constexpr std::string_view field = R"("type": "int", "field-id": 1000)";
    schemaJson.replace(
        schemaJson.find(field),
        field.size(),
        R"("type": ["null", ")" + std::string(avroType) +
            R"("], "field-id": 1000)");
    auto schema = std::make_shared<::iceberg::Schema>(
        std::vector{::iceberg::SchemaField::MakeOptional(1, "part", type)});
    expectPartition(
        std::move(schema),
        ::iceberg::Transform::Void(),
        ::iceberg::Literal::Null(type),
        writeAvro(schemaJson.c_str(), {record}));
  }
}

} // namespace
} // namespace facebook::axiom::connector::iceberg
