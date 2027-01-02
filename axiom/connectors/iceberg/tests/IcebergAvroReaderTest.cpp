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
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <memory>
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

#include "iceberg/expression/expressions.h"
#include "iceberg/expression/literal.h"
#include "iceberg/file_io.h"
#include "iceberg/file_reader.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/name_mapping.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/snapshot.h"
#include "iceberg/table_metadata.h"
#include "iceberg/transform.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/partition_value_util.h"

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
    // Iceberg C++ 0.5.0 decodes these nulls but cannot match them in
    // PartitionSet.
    return;
  }
  EXPECT_EQ(partitionValue, expected);

  auto selected = std::make_shared<::iceberg::PartitionSet>();
  selected->add(0, ::iceberg::PartitionValues({expected}));
  auto filtered = (*reader)->FilterPartitions(selected).LiveEntries();
  ASSERT_TRUE(filtered.has_value()) << filtered.error().message;
  ASSERT_EQ(filtered->size(), 1);
  EXPECT_EQ(filtered->front().data_file->file_path, kDataFilePath);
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
  }

  auto liveEntries = (*reader)->LiveEntries();
  ASSERT_TRUE(liveEntries.has_value()) << liveEntries.error().message;
  ASSERT_EQ(liveEntries->size(), 2);
  ASSERT_TRUE(liveEntries->front().data_file);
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
    }
  }
}

TEST_F(IcebergAvroReaderTest, nullSplitOffset) {
  std::string schemaJson(kManifestSchema);
  constexpr std::string_view items = R"("items": "long")";
  schemaJson.replace(
      schemaJson.find(items), items.size(), R"("items": ["null", "long"])");
  std::string record(kManifestRecord);
  constexpr std::string_view offsets = "[4, 64]";
  record.replace(
      record.find(offsets), offsets.size(), R"([null, {"long": 64}])");

  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(1, "part", ::iceberg::int32())});
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema, 0, {{1, 1000, "part", ::iceberg::Transform::Identity()}}, false);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;
  auto reader = makeManifestReader(
      writeAvro(schemaJson.c_str(), {record}), schema, std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto entries = (*reader)->Entries();
  ASSERT_FALSE(entries.has_value());
  EXPECT_EQ(entries.error().kind, ::iceberg::ErrorKind::kInvalidSchema);
  EXPECT_EQ(entries.error().message, "Null in required Avro field element");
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
      EXPECT_EQ(file.file_sequence_number, 7);
      EXPECT_EQ(file.data_sequence_number, 7);
      EXPECT_FALSE(file.first_row_id.has_value());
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

TEST_F(IcebergAvroReaderTest, emptyDeflateBlock) {
  auto bytes = writeAvro(
      kManifestListSchema, {kManifestListRecord}, {}, avro::DEFLATE_CODEC);
  avro::DataFileReaderBase header(
      avro::memoryInputStream(bytes->data(), bytes->size()));
  const auto headerEnd = header.previousSync();
  constexpr size_t kSyncSize = 16;
  ASSERT_GE(headerEnd, kSyncSize);
  auto withEmptyBlock = std::make_shared<std::vector<uint8_t>>(
      bytes->begin(), bytes->begin() + headerEnd);
  // Zero records and two compressed bytes for an empty deflate stream,
  // followed by the same sync marker as the container header.
  withEmptyBlock->insert(withEmptyBlock->end(), {0, 4, 3, 0});
  withEmptyBlock->insert(
      withEmptyBlock->end(),
      bytes->begin() + headerEnd - kSyncSize,
      bytes->begin() + headerEnd);
  withEmptyBlock->insert(
      withEmptyBlock->end(), bytes->begin() + headerEnd, bytes->end());

  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(std::move(withEmptyBlock)),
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

TEST_F(IcebergAvroReaderTest, readsManifestAndList) {
  auto io = std::make_shared<TableFixtureFileIO>();
  auto table =
      readTableFixture(*io, "identity_partitions_v1", "v2.metadata.json");
  ASSERT_TRUE(table.has_value()) << table.error().message;
  EXPECT_EQ((*table)->format_version, 1);
  auto snapshot = (*table)->Snapshot();
  ASSERT_TRUE(snapshot.has_value()) << snapshot.error().message;

  auto listReader =
      ::iceberg::ManifestListReader::Make((*snapshot)->manifest_list, io);
  ASSERT_TRUE(listReader.has_value()) << listReader.error().message;
  auto metadata = (*listReader)->Metadata();
  ASSERT_TRUE(metadata.has_value()) << metadata.error().message;
  EXPECT_EQ(metadata->at("format-version"), "1");
  auto manifests = (*listReader)->Files();
  ASSERT_TRUE(manifests.has_value()) << manifests.error().message;
  ASSERT_EQ(manifests->size(), 1);
  const auto& manifest = manifests->front();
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
  auto projection = std::make_shared<::iceberg::Schema>(
      std::vector{::iceberg::ManifestEntry::kStatus});
  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = manifest.manifest_path,
       .length = manifest.manifest_length,
       .io = io,
       .projection = std::move(projection)});
  ASSERT_TRUE(reader.has_value()) << reader.error().message;
  auto batch = (*reader)->Next();
  ASSERT_TRUE(batch.has_value()) << batch.error().message;
  ASSERT_TRUE(batch->has_value());
  nanoarrow::UniqueArray array(&batch->value());
  EXPECT_EQ(array->length, 1);
}

TEST_F(IcebergAvroReaderTest, rejectsUnsupportedCodecs) {
  auto io = std::make_shared<TableFixtureFileIO>();
  const auto codecsPath = std::string(kFixtureWarehouse) + "manifest_codecs/";

  const auto listPath = codecsPath + "manifest_list_bzip2.avro";
  auto list = ::iceberg::ManifestListReader::Make(listPath, io);
  ASSERT_FALSE(list.has_value());
  EXPECT_EQ(
      list.error().message,
      "Opening Avro manifest " + listPath + ": Unknown codec name: bzip2");

  const auto manifestPath = codecsPath + "manifest_xz.avro";
  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = manifestPath,
       .io = io,
       .projection = std::make_shared<::iceberg::Schema>(
           std::vector{::iceberg::ManifestEntry::kStatus})});
  ASSERT_FALSE(reader.has_value());
  EXPECT_EQ(
      reader.error().message,
      "Opening Avro manifest " + manifestPath + ": Unknown codec name: xz");
}

TEST_F(IcebergAvroReaderTest, v4ManifestRewriteLists) {
  auto io = std::make_shared<TableFixtureFileIO>();
  const auto directory = kFixtureRoot / "manifest_rewrite_v4" / "metadata";
  std::vector<int64_t> sequences;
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
    sequences.push_back(sequence);
  }
  std::ranges::sort(sequences);
  EXPECT_EQ(sequences, (std::vector<int64_t>{1, 2}));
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
