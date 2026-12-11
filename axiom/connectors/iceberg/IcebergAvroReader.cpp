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

#include <cerrno>
#include <charconv>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <nanoarrow/nanoarrow.hpp>
#include <avro/DataFile.hh>
#include <avro/Generic.hh>
#include <avro/LogicalType.hh>
#include <avro/NodeImpl.hh>

#include "iceberg/constants.h"
#include "iceberg/expression/literal.h"
#include "iceberg/file_io.h"
#include "iceberg/file_reader.h"
#include "iceberg/schema.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/uuid.h"

namespace {

using ::iceberg::Error;
using ::iceberg::Literal;
using ::iceberg::Result;
using ::iceberg::Status;
using ::iceberg::Type;
using ::iceberg::TypeId;

Status arrowStatus(int code, std::string_view action) {
  if (code != NANOARROW_OK) {
    return ::iceberg::InvalidArrowData(
        "{} failed with nanoarrow error {}", action, code);
  }
  return {};
}

// avro-cpp owns the adapter. Keep the Iceberg stream alive independently so
// Reader::Close can close it and report any FileIO error.
class ManifestInputStream final : public avro::InputStream {
 public:
  ManifestInputStream(
      std::shared_ptr<::iceberg::SeekableInputStream> input,
      size_t bufferSize)
      : input_(std::move(input)), buffer_(bufferSize) {}

  bool next(const uint8_t** data, size_t* length) override {
    if (offset_ == size_) {
      auto read = input_->Read(std::as_writable_bytes(std::span(buffer_)));
      if (!read) {
        throw avro::Exception(read.error().message);
      }
      if (*read < 0 || static_cast<uint64_t>(*read) > buffer_.size()) {
        throw avro::Exception("Invalid Iceberg FileIO read length");
      }
      offset_ = 0;
      size_ = static_cast<size_t>(*read);
      if (size_ == 0) {
        return false;
      }
    }
    *data = buffer_.data() + offset_;
    *length = size_ - offset_;
    position_ += *length;
    offset_ = size_;
    return true;
  }

  void backup(size_t length) override {
    if (length > offset_) {
      throw avro::Exception("Cannot back up beyond the Avro input buffer");
    }
    offset_ -= length;
    position_ -= length;
  }

  void skip(size_t length) override {
    if (length <= size_ - offset_) {
      offset_ += length;
      position_ += length;
      return;
    }
    constexpr auto maxPosition =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
    if (position_ > maxPosition || length > maxPosition - position_) {
      throw avro::Exception("Avro input position exceeds int64_t");
    }
    auto seek = input_->Seek(static_cast<int64_t>(position_ + length));
    if (!seek) {
      throw avro::Exception(seek.error().message);
    }
    position_ += length;
    offset_ = size_ = 0;
  }

  size_t byteCount() const override {
    return position_;
  }

 private:
  std::shared_ptr<::iceberg::SeekableInputStream> input_;
  std::vector<uint8_t> buffer_;
  size_t offset_{0};
  size_t size_{0};
  size_t position_{0};
};

struct Projection {
  TypeId type;
  std::optional<size_t> fieldIndex;
  const Literal* defaultValue{nullptr};
  std::vector<Projection> children;
};

ArrowType primitiveArrowType(TypeId type) {
  switch (type) {
    case TypeId::kBoolean:
      return NANOARROW_TYPE_BOOL;
    case TypeId::kInt:
      return NANOARROW_TYPE_INT32;
    case TypeId::kLong:
      return NANOARROW_TYPE_INT64;
    case TypeId::kFloat:
      return NANOARROW_TYPE_FLOAT;
    case TypeId::kDouble:
      return NANOARROW_TYPE_DOUBLE;
    case TypeId::kDate:
      return NANOARROW_TYPE_DATE32;
    case TypeId::kString:
      return NANOARROW_TYPE_STRING;
    case TypeId::kBinary:
    case TypeId::kGeometry:
    case TypeId::kGeography:
      return NANOARROW_TYPE_BINARY;
    case TypeId::kUnknown:
      return NANOARROW_TYPE_NA;
    default:
      return NANOARROW_TYPE_UNINITIALIZED;
  }
}

bool acceptsPrimitive(TypeId type, const avro::Node& node) {
  const auto physical = node.type();
  const auto logical = node.logicalType().type();
  switch (type) {
    case TypeId::kBoolean:
      return physical == avro::AVRO_BOOL;
    case TypeId::kInt:
      return physical == avro::AVRO_INT;
    case TypeId::kLong:
      return physical == avro::AVRO_INT || physical == avro::AVRO_LONG;
    case TypeId::kFloat:
      return physical == avro::AVRO_FLOAT;
    case TypeId::kDouble:
      return physical == avro::AVRO_FLOAT || physical == avro::AVRO_DOUBLE;
    case TypeId::kDate:
      // Iceberg day partitions can also be encoded as plain Avro integers.
      return physical == avro::AVRO_INT &&
          (logical == avro::LogicalType::DATE ||
           logical == avro::LogicalType::NONE);
    case TypeId::kTime:
      return physical == avro::AVRO_LONG &&
          logical == avro::LogicalType::TIME_MICROS;
    case TypeId::kTimestamp:
    case TypeId::kTimestampTz:
      return physical == avro::AVRO_LONG &&
          logical == avro::LogicalType::TIMESTAMP_MICROS;
    case TypeId::kTimestampNs:
    case TypeId::kTimestampTzNs:
      return physical == avro::AVRO_LONG &&
          logical == avro::LogicalType::TIMESTAMP_NANOS;
    case TypeId::kString:
      return physical == avro::AVRO_STRING;
    case TypeId::kBinary:
    case TypeId::kGeometry:
    case TypeId::kGeography:
      return physical == avro::AVRO_BYTES;
    case TypeId::kFixed:
    case TypeId::kUuid:
      return physical == avro::AVRO_FIXED;
    case TypeId::kDecimal:
      return (physical == avro::AVRO_FIXED || physical == avro::AVRO_BYTES) &&
          logical == avro::LogicalType::DECIMAL;
    case TypeId::kUnknown:
      return true;
    default:
      return false;
  }
}

avro::NodePtr nonNullNode(avro::NodePtr node) {
  if (!node) {
    return nullptr;
  }
  if (node->type() == avro::AVRO_SYMBOLIC) {
    node = avro::resolveSymbol(node);
  }
  if (node->type() != avro::AVRO_UNION) {
    return node;
  }
  if (node->leaves() == 2) {
    if (node->leafAt(0)->type() == avro::AVRO_NULL) {
      return nonNullNode(node->leafAt(1));
    }
    if (node->leafAt(1)->type() == avro::AVRO_NULL) {
      return nonNullNode(node->leafAt(0));
    }
  }
  throw avro::Exception("Expected an optional Iceberg Avro field");
}

Result<int32_t>
avroId(const avro::Node& node, const std::string& attribute, size_t index) {
  const auto id = index < node.customAttributes()
      ? node.customAttributesAt(index).getAttribute(attribute)
      : std::nullopt;
  if (!id) {
    return ::iceberg::InvalidSchema("Missing Avro {}", attribute);
  }
  int32_t fieldId;
  const auto* begin = id->data();
  const auto* end = begin + id->size();
  const auto [last, error] = std::from_chars(begin, end, fieldId);
  if (error != std::errc{} || last != end) {
    return ::iceberg::InvalidSchema("Invalid Avro {} {}", attribute, *id);
  }
  return fieldId;
}

Status checkAvroId(
    const avro::Node& node,
    const std::string& attribute,
    size_t index,
    int32_t expectedId) {
  ICEBERG_ASSIGN_OR_RAISE(auto id, avroId(node, attribute, index));
  if (id != expectedId) {
    return ::iceberg::InvalidSchema(
        "Avro {} mismatch, expected {}, got {}", attribute, expectedId, id);
  }
  return {};
}

Result<std::unordered_map<int32_t, size_t>> avroFieldIndices(
    const avro::NodePtr& record) {
  std::unordered_map<int32_t, size_t> indices;
  indices.reserve(record->leaves());
  for (size_t i = 0; i < record->leaves(); ++i) {
    ICEBERG_ASSIGN_OR_RAISE(auto fieldId, avroId(*record, "field-id", i));
    if (!indices.emplace(fieldId, i).second) {
      return ::iceberg::InvalidSchema("Duplicate Avro field-id {}", fieldId);
    }
  }
  return indices;
}

Result<Projection> bindProjection(
    const Type& type,
    const avro::NodePtr& avroNode,
    ArrowSchema* schema);

Result<Projection> bindField(
    const ::iceberg::SchemaField& field,
    const avro::NodePtr& avroNode,
    ArrowSchema* schema,
    bool validateMissing) {
  ICEBERG_ASSIGN_OR_RAISE(
      auto projection, bindProjection(*field.type(), avroNode, schema));
  auto name = std::string(field.name());
  ICEBERG_RETURN_UNEXPECTED(arrowStatus(
      ArrowSchemaSetName(schema, name.c_str()), "Setting field name"));
  nanoarrow::UniqueBuffer metadata;
  auto fieldId = std::to_string(field.field_id());
  ICEBERG_RETURN_UNEXPECTED(arrowStatus(
      ArrowMetadataBuilderAppend(
          metadata.get(),
          ArrowCharView(::iceberg::kParquetFieldIdKey.data()),
          ArrowCharView(fieldId.c_str())),
      "Setting Iceberg field ID"));
  if (field.type()->type_id() == TypeId::kUuid) {
    ICEBERG_RETURN_UNEXPECTED(arrowStatus(
        ArrowMetadataBuilderAppend(
            metadata.get(),
            ArrowCharView("ARROW:extension:name"),
            ArrowCharView("arrow.uuid")),
        "Setting Arrow UUID extension"));
  }
  ICEBERG_RETURN_UNEXPECTED(arrowStatus(
      ArrowSchemaSetMetadata(
          schema, reinterpret_cast<const char*>(metadata->data)),
      "Setting Arrow field metadata"));
  if (!field.optional()) {
    schema->flags &= ~ARROW_FLAG_NULLABLE;
  }
  if (!avroNode && validateMissing) {
    projection.defaultValue = field.initial_default().get();
    if (projection.defaultValue) {
      if (*projection.defaultValue->type() != *field.type()) {
        return ::iceberg::InvalidSchema(
            "Invalid initial-default for {}", field.name());
      }
    } else if (!field.optional()) {
      return ::iceberg::InvalidSchema(
          "Missing required Avro field {}", field.name());
    }
  }
  return projection;
}

Result<Projection> bindProjection(
    const Type& type,
    const avro::NodePtr& avroNode,
    ArrowSchema* schema) {
  const auto node = nonNullNode(avroNode);
  if (node && node->type() == avro::AVRO_NULL) {
    // Unknown or optional fields may be encoded using Avro's null type.
    return bindProjection(type, nullptr, schema);
  }
  if (node && type.is_primitive() && !acceptsPrimitive(type.type_id(), *node)) {
    return ::iceberg::InvalidSchema(
        "Avro {} is incompatible with {}",
        avro::toString(node->type()),
        type.ToString());
  }
  Projection projection{.type = type.type_id()};
  switch (type.type_id()) {
    case TypeId::kStruct: {
      if (node && node->type() != avro::AVRO_RECORD) {
        return ::iceberg::InvalidSchema("Expected Avro record");
      }
      auto fields = static_cast<const ::iceberg::StructType&>(type).fields();
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowSchemaSetTypeStruct(schema, fields.size()),
          "Creating struct schema"));
      std::unordered_map<int32_t, size_t> indices;
      if (node) {
        ICEBERG_ASSIGN_OR_RAISE(indices, avroFieldIndices(node));
      }
      for (size_t i = 0; i < fields.size(); ++i) {
        const auto iter = indices.find(fields[i].field_id());
        const bool found = iter != indices.end();
        ICEBERG_ASSIGN_OR_RAISE(
            auto child,
            bindField(
                fields[i],
                found ? node->leafAt(iter->second) : nullptr,
                schema->children[i],
                /*validateMissing=*/node != nullptr));
        if (found) {
          child.fieldIndex = iter->second;
        }
        projection.children.push_back(std::move(child));
      }
      break;
    }
    case TypeId::kList: {
      if (node && node->type() != avro::AVRO_ARRAY) {
        return ::iceberg::InvalidSchema("Expected Avro array");
      }
      auto& element = static_cast<const ::iceberg::ListType&>(type).element();
      if (node) {
        ICEBERG_RETURN_UNEXPECTED(
            checkAvroId(*node, "element-id", 0, element.field_id()));
      }
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowSchemaSetType(schema, NANOARROW_TYPE_LIST),
          "Creating list schema"));
      ICEBERG_ASSIGN_OR_RAISE(
          auto child,
          bindField(
              element,
              node ? node->leafAt(0) : nullptr,
              schema->children[0],
              /*validateMissing=*/false));
      projection.children.push_back(std::move(child));
      break;
    }
    case TypeId::kMap: {
      auto& map = static_cast<const ::iceberg::MapType&>(type);
      avro::NodePtr key;
      avro::NodePtr value;
      if (node && node->type() == avro::AVRO_MAP) {
        ICEBERG_RETURN_UNEXPECTED(
            checkAvroId(*node, "key-id", 0, map.key().field_id()));
        ICEBERG_RETURN_UNEXPECTED(
            checkAvroId(*node, "value-id", 0, map.value().field_id()));
        key = node->leafAt(0);
        value = node->leafAt(1);
      } else if (node && node->type() == avro::AVRO_ARRAY) {
        const auto logicalType = node->logicalType();
        if (logicalType.type() != avro::LogicalType::CUSTOM ||
            !logicalType.customLogicalType() ||
            logicalType.customLogicalType()->name() != "map") {
          return ::iceberg::InvalidSchema("Expected Avro map logical type");
        }
        const auto entry = nonNullNode(node->leafAt(0));
        if (entry->type() != avro::AVRO_RECORD || entry->leaves() != 2 ||
            entry->nameAt(0) != "key" || entry->nameAt(1) != "value") {
          return ::iceberg::InvalidSchema(
              "Expected Avro map entries with key and value");
        }
        ICEBERG_RETURN_UNEXPECTED(
            checkAvroId(*entry, "field-id", 0, map.key().field_id()));
        ICEBERG_RETURN_UNEXPECTED(
            checkAvroId(*entry, "field-id", 1, map.value().field_id()));
        key = entry->leafAt(0);
        value = entry->leafAt(1);
      } else if (node) {
        return ::iceberg::InvalidSchema("Expected Avro map");
      }
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowSchemaSetType(schema, NANOARROW_TYPE_MAP),
          "Creating map schema"));
      auto** children = schema->children[0]->children;
      ICEBERG_ASSIGN_OR_RAISE(
          auto keyProjection,
          bindField(map.key(), key, children[0], /*validateMissing=*/false));
      ICEBERG_ASSIGN_OR_RAISE(
          auto valueProjection,
          bindField(
              map.value(), value, children[1], /*validateMissing=*/false));
      children[0]->flags &= ~ARROW_FLAG_NULLABLE;
      projection.children.push_back(std::move(keyProjection));
      projection.children.push_back(std::move(valueProjection));
      break;
    }
    case TypeId::kDecimal: {
      auto& decimal = static_cast<const ::iceberg::DecimalType&>(type);
      if (node && node->type() != avro::AVRO_NULL &&
          (node->logicalType().type() != avro::LogicalType::DECIMAL ||
           node->logicalType().scale() != decimal.scale() ||
           node->logicalType().precision() > decimal.precision())) {
        return ::iceberg::InvalidSchema(
            "Incompatible Avro decimal for {}", type.ToString());
      }
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowSchemaSetTypeDecimal(
              schema,
              NANOARROW_TYPE_DECIMAL128,
              decimal.precision(),
              decimal.scale()),
          "Creating decimal schema"));
      break;
    }
    case TypeId::kFixed:
    case TypeId::kUuid: {
      const auto size = type.type_id() == TypeId::kUuid
          ? 16
          : static_cast<const ::iceberg::FixedType&>(type).length();
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowSchemaSetTypeFixedSize(
              schema, NANOARROW_TYPE_FIXED_SIZE_BINARY, size),
          "Creating fixed-size binary schema"));
      break;
    }
    case TypeId::kTime:
    case TypeId::kTimestamp:
    case TypeId::kTimestampTz:
    case TypeId::kTimestampNs:
    case TypeId::kTimestampTzNs: {
      const auto id = type.type_id();
      const bool nanos =
          id == TypeId::kTimestampNs || id == TypeId::kTimestampTzNs;
      const bool utc =
          id == TypeId::kTimestampTz || id == TypeId::kTimestampTzNs;
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowSchemaSetTypeDateTime(
              schema,
              id == TypeId::kTime ? NANOARROW_TYPE_TIME64
                                  : NANOARROW_TYPE_TIMESTAMP,
              nanos ? NANOARROW_TIME_UNIT_NANO : NANOARROW_TIME_UNIT_MICRO,
              utc ? "UTC" : nullptr),
          "Creating temporal schema"));
      break;
    }
    default: {
      auto arrowType = primitiveArrowType(type.type_id());
      if (arrowType == NANOARROW_TYPE_UNINITIALIZED) {
        return ::iceberg::NotSupported(
            "Unsupported Iceberg manifest type {}", type.ToString());
      }
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowSchemaSetType(schema, arrowType), "Creating field schema"));
      break;
    }
  }
  return projection;
}

int appendBytes(ArrowArray* array, std::span<const uint8_t> bytes) {
  ArrowBufferView view{};
  view.data.as_uint8 = bytes.data();
  view.size_bytes = bytes.size();
  return ArrowArrayAppendBytes(array, view);
}

int appendDecimal(ArrowArray* array, const ::iceberg::Decimal& value) {
  ArrowDecimal decimal;
  ArrowDecimalInit(&decimal, 128, ::iceberg::Decimal::kMaxPrecision, 0);
  ArrowDecimalSetBytes(&decimal, value.native_endian_bytes());
  return ArrowArrayAppendDecimal(array, &decimal);
}

Status appendDefault(ArrowArray* array, const Literal* literal) {
  if (!literal) {
    return arrowStatus(ArrowArrayAppendNull(array, 1), "Appending null");
  }
  const int code = std::visit(
      [array](const auto& value) -> int {
        using T = std::decay_t<decltype(value)>;
        if constexpr (std::is_integral_v<T>) {
          return ArrowArrayAppendInt(array, value);
        } else if constexpr (std::is_floating_point_v<T>) {
          return ArrowArrayAppendDouble(array, value);
        } else if constexpr (std::is_same_v<T, std::string>) {
          return ArrowArrayAppendString(
              array, {value.data(), static_cast<int64_t>(value.size())});
        } else if constexpr (std::is_same_v<T, std::vector<uint8_t>>) {
          return appendBytes(array, value);
        } else if constexpr (std::is_same_v<T, ::iceberg::Uuid>) {
          return appendBytes(array, value.bytes());
        } else if constexpr (std::is_same_v<T, ::iceberg::Decimal>) {
          return appendDecimal(array, value);
        } else {
          return EINVAL;
        }
      },
      literal->value());
  return arrowStatus(code, "Appending Iceberg default");
}

Status appendDatum(
    ArrowArray* array,
    const Projection& projection,
    const avro::GenericDatum& datum) {
  // A historical partition can still contain a value for a dropped column.
  if (projection.type == TypeId::kUnknown || datum.type() == avro::AVRO_NULL) {
    return arrowStatus(ArrowArrayAppendNull(array, 1), "Appending Avro null");
  }
  switch (projection.type) {
    case TypeId::kStruct: {
      const auto& record = datum.value<avro::GenericRecord>();
      for (size_t i = 0; i < projection.children.size(); ++i) {
        const auto& child = projection.children[i];
        if (child.fieldIndex) {
          ICEBERG_RETURN_UNEXPECTED(appendDatum(
              array->children[i], child, record.fieldAt(*child.fieldIndex)));
        } else {
          ICEBERG_RETURN_UNEXPECTED(
              appendDefault(array->children[i], child.defaultValue));
        }
      }
      break;
    }
    case TypeId::kList: {
      for (const auto& value : datum.value<avro::GenericArray>().value()) {
        ICEBERG_RETURN_UNEXPECTED(
            appendDatum(array->children[0], projection.children[0], value));
      }
      break;
    }
    case TypeId::kMap: {
      auto* entries = array->children[0];
      auto appendEntry = [&](const avro::GenericDatum& key,
                             const avro::GenericDatum& value) -> Status {
        if (key.type() == avro::AVRO_NULL) {
          return ::iceberg::InvalidSchema("Avro map key cannot be null");
        }
        ICEBERG_RETURN_UNEXPECTED(
            appendDatum(entries->children[0], projection.children[0], key));
        ICEBERG_RETURN_UNEXPECTED(
            appendDatum(entries->children[1], projection.children[1], value));
        return arrowStatus(
            ArrowArrayFinishElement(entries), "Finishing Avro map entry");
      };
      if (datum.type() == avro::AVRO_MAP) {
        for (const auto& [key, value] :
             datum.value<avro::GenericMap>().value()) {
          ICEBERG_RETURN_UNEXPECTED(appendEntry(key, value));
        }
      } else {
        for (const auto& value : datum.value<avro::GenericArray>().value()) {
          const auto& entry = value.value<avro::GenericRecord>();
          ICEBERG_RETURN_UNEXPECTED(
              appendEntry(entry.fieldAt(0), entry.fieldAt(1)));
        }
      }
      break;
    }
    case TypeId::kDecimal: {
      const auto& bytes = datum.type() == avro::AVRO_FIXED
          ? datum.value<avro::GenericFixed>().value()
          : datum.value<std::vector<uint8_t>>();
      if (bytes.size() > 16) {
        return ::iceberg::InvalidSchema("Avro decimal exceeds 128 bits");
      }
      ICEBERG_ASSIGN_OR_RAISE(
          auto decimal,
          ::iceberg::Decimal::FromBigEndian(bytes.data(), bytes.size()));
      return arrowStatus(
          appendDecimal(array, decimal), "Appending Avro decimal");
    }
    default: {
      int code;
      switch (datum.type()) {
        case avro::AVRO_BOOL:
          code = ArrowArrayAppendInt(array, datum.value<bool>());
          break;
        case avro::AVRO_INT:
          code = ArrowArrayAppendInt(array, datum.value<int32_t>());
          break;
        case avro::AVRO_LONG:
          code = ArrowArrayAppendInt(array, datum.value<int64_t>());
          break;
        case avro::AVRO_FLOAT:
          code = ArrowArrayAppendDouble(array, datum.value<float>());
          break;
        case avro::AVRO_DOUBLE:
          code = ArrowArrayAppendDouble(array, datum.value<double>());
          break;
        case avro::AVRO_STRING: {
          const auto& value = datum.value<std::string>();
          code = ArrowArrayAppendString(
              array, {value.data(), static_cast<int64_t>(value.size())});
          break;
        }
        case avro::AVRO_BYTES:
          code = appendBytes(array, datum.value<std::vector<uint8_t>>());
          break;
        case avro::AVRO_FIXED:
          code = appendBytes(array, datum.value<avro::GenericFixed>().value());
          break;
        default:
          return ::iceberg::InvalidSchema(
              "Unexpected Avro value in primitive field");
      }
      return arrowStatus(code, "Appending Avro value");
    }
  }
  return arrowStatus(ArrowArrayFinishElement(array), "Finishing Avro value");
}

class IcebergAvroReader final : public ::iceberg::Reader {
 public:
  Status Open(const ::iceberg::ReaderOptions& options) override {
    if (!options.io || !options.projection) {
      return ::iceberg::InvalidArgument(
          "Iceberg Avro reader needs FileIO and a projection");
    }
    if (options.split || options.name_mapping ||
        options.properties.Get(
            ::iceberg::ReaderProperties::kArrowUseLargeList)) {
      return ::iceberg::NotSupported(
          "Axiom Avro reader supports whole Iceberg manifests with field IDs and ordinary Arrow lists");
    }
    const auto bufferSize =
        options.properties.Get(::iceberg::ReaderProperties::kAvroBufferSize);
    const auto batchSize =
        options.properties.Get(::iceberg::ReaderProperties::kBatchSize);
    if (bufferSize <= 0 || batchSize <= 0) {
      return ::iceberg::InvalidArgument(
          "Avro buffer and batch sizes must be positive");
    }
    ICEBERG_ASSIGN_OR_RAISE(
        auto file,
        options.length ? options.io->NewInputFile(options.path, *options.length)
                       : options.io->NewInputFile(options.path));
    ICEBERG_ASSIGN_OR_RAISE(auto input, file->Open());
    try {
      std::shared_ptr<::iceberg::SeekableInputStream> stream(std::move(input));
      auto reader = std::make_unique<avro::DataFileReader<avro::GenericDatum>>(
          std::make_unique<ManifestInputStream>(stream, bufferSize));
      nanoarrow::UniqueSchema schema;
      ArrowSchemaInit(schema.get());
      ICEBERG_ASSIGN_OR_RAISE(
          auto projection,
          bindProjection(
              *options.projection, reader->dataSchema().root(), schema.get()));
      datum_ = avro::GenericDatum(reader->dataSchema());
      stream_ = std::move(stream);
      reader_ = std::move(reader);
      schema_ = std::move(schema);
      projection_ = std::move(projection);
      readSchema_ = options.projection;
      batchSize_ = batchSize;
      return {};
    } catch (const std::exception& error) {
      return ::iceberg::Invalid(
          "Opening Avro manifest {}: {}", options.path, error.what());
    }
  }

  Status Close() override {
    reader_.reset();
    if (auto stream = std::exchange(stream_, nullptr)) {
      return stream->Close();
    }
    return {};
  }

  Result<ArrowSchema> Schema() override {
    if (!reader_) {
      return ::iceberg::Invalid("Avro reader is closed");
    }
    ArrowSchema schema{};
    ICEBERG_RETURN_UNEXPECTED(arrowStatus(
        ArrowSchemaDeepCopy(schema_.get(), &schema), "Copying Avro schema"));
    return schema;
  }

  Result<std::optional<ArrowArray>> Next() override {
    if (!reader_) {
      return ::iceberg::Invalid("Avro reader is closed");
    }
    try {
      if (!reader_->read(datum_)) {
        return std::nullopt;
      }
      nanoarrow::UniqueArray array;
      ArrowError error{};
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowArrayInitFromSchema(array.get(), schema_.get(), &error),
          "Creating Avro batch"));
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowArrayStartAppending(array.get()), "Starting Avro batch"));
      do {
        ICEBERG_RETURN_UNEXPECTED(
            appendDatum(array.get(), projection_, datum_));
      } while (array->length < batchSize_ && reader_->read(datum_));
      ICEBERG_RETURN_UNEXPECTED(arrowStatus(
          ArrowArrayFinishBuildingDefault(array.get(), &error),
          "Finishing Avro batch"));
      ArrowArray result{};
      ArrowArrayMove(array.get(), &result);
      return result;
    } catch (const std::exception& error) {
      return ::iceberg::Invalid("Reading Avro manifest: {}", error.what());
    }
  }

  Result<std::unordered_map<std::string, std::string>> Metadata() override {
    if (!reader_) {
      return ::iceberg::Invalid("Avro reader is closed");
    }
    std::unordered_map<std::string, std::string> metadata;
    for (const auto& [key, value] : reader_->metadata()) {
      metadata.emplace(key, std::string(value.begin(), value.end()));
    }
    return metadata;
  }

 private:
  std::shared_ptr<::iceberg::SeekableInputStream> stream_;
  std::unique_ptr<avro::DataFileReader<avro::GenericDatum>> reader_;
  avro::GenericDatum datum_;
  std::shared_ptr<::iceberg::Schema> readSchema_;
  Projection projection_{};
  nanoarrow::UniqueSchema schema_;
  int64_t batchSize_{0};
};

} // namespace

namespace facebook::axiom::connector::iceberg {

void registerIcebergAvroReaders() {
  using ::iceberg::FileFormatType;
  static const auto registry = [] {
    // Avro discards unknown logical types when parsing the writer schema.
    avro::CustomLogicalTypeRegistry::instance().registerType(
        "map", [](const std::string&) {
          return std::make_shared<avro::CustomLogicalType>("map");
        });
    return ::iceberg::ReaderFactoryRegistry{
        FileFormatType::kAvro,
        []() -> Result<std::unique_ptr<::iceberg::Reader>> {
          return std::make_unique<IcebergAvroReader>();
        }};
  }();
}

} // namespace facebook::axiom::connector::iceberg
