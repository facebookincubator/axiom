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
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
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

#include "iceberg/expression/literal.h"
#include "iceberg/file_io.h"
#include "iceberg/file_reader.h"
#include "iceberg/manifest/manifest_entry.h"
#include "iceberg/manifest/manifest_list.h"
#include "iceberg/manifest/manifest_reader.h"
#include "iceberg/partition_spec.h"
#include "iceberg/schema.h"
#include "iceberg/transform.h"
#include "iceberg/util/macros.h"

namespace facebook::axiom::connector::iceberg {
namespace {

constexpr int32_t kPartitionValue = 1234;
constexpr std::string_view kManifestPath = "manifest.avro";
constexpr std::string_view kDataFilePath = "data.parquet";

using ManifestBytes = std::shared_ptr<const std::vector<uint8_t>>;

class ManifestStream final : public ::iceberg::SeekableInputStream {
 public:
  explicit ManifestStream(ManifestBytes bytes) : bytes_(std::move(bytes)) {}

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
    return {};
  }

 private:
  ManifestBytes bytes_;
  int64_t position_{0};
};

class ManifestInputFile final : public ::iceberg::InputFile {
 public:
  explicit ManifestInputFile(ManifestBytes bytes) : bytes_(std::move(bytes)) {}

  std::string_view location() const override {
    return kManifestPath;
  }

  ::iceberg::Result<int64_t> Size() const override {
    return bytes_->size();
  }

  ::iceberg::Result<std::unique_ptr<::iceberg::SeekableInputStream>> Open()
      override {
    return std::make_unique<ManifestStream>(bytes_);
  }

 private:
  ManifestBytes bytes_;
};

class ManifestFileIO final : public ::iceberg::FileIO {
 public:
  explicit ManifestFileIO(ManifestBytes bytes) : bytes_(std::move(bytes)) {}

  ::iceberg::Result<std::unique_ptr<::iceberg::InputFile>> NewInputFile(
      std::string path) override {
    if (path != kManifestPath) {
      return ::iceberg::IOError("Unexpected manifest path {}", path);
    }
    return std::make_unique<ManifestInputFile>(bytes_);
  }

 private:
  ManifestBytes bytes_;
};

class IcebergAvroReaderTest : public ::testing::Test {
 protected:
  void SetUp() override {
    registerIcebergAvroReaders();
  }
};

ManifestBytes writeAvro(
    const char* schemaJson,
    std::initializer_list<std::string_view> records,
    const avro::Metadata& metadata = {}) {
  const auto schema = avro::compileJsonSchemaFromString(schemaJson);
  auto stream = avro::memoryOutputStream();
  auto* output = stream.get();
  avro::DataFileWriter<avro::GenericDatum> writer(
      std::move(stream), schema, 16 * 1024, avro::NULL_CODEC, metadata);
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
    const ::iceberg::Literal& expected) {
  auto spec = ::iceberg::PartitionSpec::Make(
      *schema,
      /*spec_id=*/0,
      {{/*source_id=*/1, /*field_id=*/1000, "part", std::move(transform)}},
      /*allow_missing_fields=*/true);
  ASSERT_TRUE(spec.has_value()) << spec.error().message;

  auto reader = makeManifestReader(
      writeAvro(kManifestSchema, {kManifestRecord}),
      std::move(schema),
      std::move(*spec));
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
  if (expected.IsNull()) {
    EXPECT_TRUE(partitionValue.IsNull());
    EXPECT_EQ(partitionValue.type()->type_id(), expected.type()->type_id());
  } else {
    EXPECT_EQ(partitionValue, expected);
  }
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
  auto reader = makeManifestReader(
      writeAvro(kManifestSchema, {kManifestRecord, kDeletedRecord}),
      std::move(schema),
      std::move(*spec));
  ASSERT_TRUE(reader.has_value()) << reader.error().message;

  auto entries = (*reader)->Entries();
  ASSERT_TRUE(entries.has_value()) << entries.error().message;
  ASSERT_EQ(entries->size(), 2);
  EXPECT_EQ(entries->at(1).status, ::iceberg::ManifestStatus::kDeleted);

  auto liveEntries = (*reader)->LiveEntries();
  ASSERT_TRUE(liveEntries.has_value()) << liveEntries.error().message;
  ASSERT_EQ(liveEntries->size(), 1);
  ASSERT_TRUE(liveEntries->front().data_file);
  const auto& file = *liveEntries->front().data_file;
  EXPECT_EQ(file.file_path, kDataFilePath);
  EXPECT_EQ(file.file_format, ::iceberg::FileFormatType::kParquet);
  EXPECT_EQ(file.record_count, 12);
  const std::map<int32_t, int64_t> expectedCounts{{1, 12}, {2, 12}};
  EXPECT_EQ(file.value_counts, expectedCounts);
  EXPECT_EQ(file.split_offsets, (std::vector<int64_t>{4, 64}));
}

TEST_F(IcebergAvroReaderTest, manifestListSummaries) {
  auto bytes = writeAvro(
      kManifestListSchema,
      {R"({
        "manifest_path": "data-manifest.avro",
        "manifest_length": 321,
        "partition_spec_id": 4,
        "added_snapshot_id": 92,
        "added_files_count": 2,
        "sequence_number": 7,
        "content": 0,
        "partitions": {"array": [
          {"contains_null": false, "lower_bound": {"bytes": "a"}, "upper_bound": {"bytes": "z"}},
          {"contains_null": true, "lower_bound": null, "upper_bound": null}
        ]}
      })"},
      {{"format-version", {'2'}}});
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
  EXPECT_EQ(file.content, ::iceberg::ManifestContent::kData);
  const std::vector<::iceberg::PartitionFieldSummary> expectedSummaries{
      {.contains_null = false,
       .lower_bound = std::vector<uint8_t>{'a'},
       .upper_bound = std::vector<uint8_t>{'z'}},
      {.contains_null = true}};
  EXPECT_EQ(file.partitions, expectedSummaries);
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

TEST_F(IcebergAvroReaderTest, projectByIdInBatches) {
  auto bytes = writeAvro(
      R"({
        "type": "record",
        "name": "old_schema",
        "fields": [
          {"name": "ignored", "type": "int", "field-id": 5},
          {"name": "old_id", "type": "int", "field-id": 1},
          {"name": "old_label", "type": ["null", "string"], "field-id": 2}
        ]
      })",
      {R"({"ignored": 99, "old_id": 11, "old_label": {"string": "first"}})",
       R"({"ignored": 99, "old_id": 22, "old_label": null})",
       R"({"ignored": 99, "old_id": 33, "old_label": {"string": "last"}})"});

  auto reader = ::iceberg::ReaderFactoryRegistry::Open(
      ::iceberg::FileFormatType::kAvro,
      {.path = std::string(kManifestPath),
       .io = std::make_shared<ManifestFileIO>(std::move(bytes)),
       .projection = std::make_shared<::iceberg::Schema>(std::vector{
           ::iceberg::SchemaField::MakeOptional(
               2, "label", ::iceberg::string()),
           ::iceberg::SchemaField::MakeRequired(1, "id", ::iceberg::int64()),
           ::iceberg::SchemaField::MakeRequired(3, "count", ::iceberg::int64())
               .WithInitialDefault(
                   std::make_shared<::iceberg::Literal>(
                       ::iceberg::Literal::Long(7))),
           ::iceberg::SchemaField::MakeOptional(
               4, "missing", ::iceberg::int32())}),
       .properties = ::iceberg::ReaderProperties::FromMap(
           {{"read.batch-size", "2"}, {"read.avro.buffer-size", "32"}})});
  ASSERT_TRUE(reader.has_value()) << reader.error().message;

  auto schema = (*reader)->Schema();
  ASSERT_TRUE(schema.has_value()) << schema.error().message;
  nanoarrow::UniqueSchema outputSchema(&*schema);
  ASSERT_EQ(outputSchema->n_children, 4);
  EXPECT_STREQ(outputSchema->children[0]->name, "label");
  EXPECT_STREQ(outputSchema->children[1]->name, "id");
  EXPECT_STREQ(outputSchema->children[1]->format, "l");
  EXPECT_STREQ(outputSchema->children[2]->name, "count");
  EXPECT_STREQ(outputSchema->children[3]->name, "missing");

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
    }
  }
  auto end = (*reader)->Next();
  ASSERT_TRUE(end.has_value()) << end.error().message;
  EXPECT_FALSE(end->has_value());
  auto closed = (*reader)->Close();
  EXPECT_TRUE(closed.has_value()) << closed.error().message;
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
      ::iceberg::Literal::Int(kPartitionValue));
}

TEST_F(IcebergAvroReaderTest, droppedPartitionSource) {
  auto schema = std::make_shared<::iceberg::Schema>(std::vector{
      ::iceberg::SchemaField::MakeOptional(2, "payload", ::iceberg::string())});
  expectPartition(
      std::move(schema),
      ::iceberg::Transform::Identity(),
      ::iceberg::Literal::Null(::iceberg::unknown()));
}

} // namespace
} // namespace facebook::axiom::connector::iceberg
