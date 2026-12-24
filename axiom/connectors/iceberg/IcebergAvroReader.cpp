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
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include <nanoarrow/nanoarrow.hpp>
#include <avro/DataFile.hh>
#include <avro/Decoder.hh>
#include <avro/LogicalType.hh>
#include <avro/NodeImpl.hh>

#include "iceberg/constants.h"
#include "iceberg/expression/literal.h"
#include "iceberg/file_io.h"
#include "iceberg/file_reader.h"
#include "iceberg/name_mapping.h"
#include "iceberg/schema.h"
#include "iceberg/util/macros.h"
#include "iceberg/util/uuid.h"

namespace facebook::axiom::connector::iceberg {
namespace {

using ::iceberg::Literal;
using ::iceberg::MappedFields;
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

class ManifestInputStream final : public avro::InputStream {
 public:
  ManifestInputStream(
      std::unique_ptr<::iceberg::SeekableInputStream> input,
      size_t bufferSize)
      : input_(std::move(input)), buffer_(bufferSize) {}

  ~ManifestInputStream() override {
    (void)close();
  }

  Status close() {
    if (auto input = std::exchange(input_, nullptr)) {
      return input->Close();
    }
    return {};
  }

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
    seek(static_cast<int64_t>(position_ + length));
  }

  void seek(int64_t position) {
    auto status = input_->Seek(position);
    if (!status) {
      throw avro::Exception(status.error().message);
    }
    position_ = position;
    offset_ = size_ = 0;
  }

  size_t byteCount() const override {
    return position_;
  }

 private:
  std::unique_ptr<::iceberg::SeekableInputStream> input_;
  std::vector<uint8_t> buffer_;
  size_t offset_{0};
  size_t size_{0};
  size_t position_{0};
};

struct Projection {
  TypeId type;
  std::vector<std::optional<size_t>> writerFields;
  std::vector<size_t> missingFields;
  bool timestampMillis{false};
  std::optional<Literal> defaultValue;
  std::optional<std::string> requiredFieldName;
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
          (logical == avro::LogicalType::TIMESTAMP_MICROS ||
           logical == avro::LogicalType::TIMESTAMP_MILLIS ||
           (type == TypeId::kTimestamp &&
            (logical == avro::LogicalType::LOCAL_TIMESTAMP_MICROS ||
             logical == avro::LogicalType::LOCAL_TIMESTAMP_MILLIS)));
    case TypeId::kTimestampNs:
    case TypeId::kTimestampTzNs:
      return physical == avro::AVRO_LONG &&
          (logical == avro::LogicalType::TIMESTAMP_NANOS ||
           (type == TypeId::kTimestampNs &&
            logical == avro::LogicalType::LOCAL_TIMESTAMP_NANOS));
    case TypeId::kString:
      return physical == avro::AVRO_STRING || physical == avro::AVRO_ENUM;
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

bool hasFieldIds(
    const avro::Node& node,
    std::unordered_set<const avro::Node*>& visited) {
  if (!visited.insert(&node).second) {
    return false;
  }
  if (node.type() == avro::AVRO_SYMBOLIC) {
    return hasFieldIds(
        *static_cast<const avro::NodeSymbolic&>(node).getNode(), visited);
  }
  for (size_t i = 0; i < node.customAttributes(); ++i) {
    const auto& attributes = node.customAttributesAt(i);
    if (attributes.getAttribute("field-id") ||
        attributes.getAttribute("element-id") ||
        attributes.getAttribute("key-id") ||
        attributes.getAttribute("value-id")) {
      return true;
    }
  }
  for (size_t i = 0; i < node.leaves(); ++i) {
    if (hasFieldIds(*node.leafAt(i), visited)) {
      return true;
    }
  }
  return false;
}

Result<std::optional<int32_t>> avroId(
    const avro::Node& node,
    const std::string& attribute,
    size_t index,
    const MappedFields* mapping,
    std::string_view name) {
  const auto id = index < node.customAttributes()
      ? node.customAttributesAt(index).getAttribute(attribute)
      : std::nullopt;
  if (!id) {
    return mapping ? mapping->Id(name) : std::nullopt;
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
    const ::iceberg::SchemaField& field,
    const MappedFields* mapping) {
  ICEBERG_ASSIGN_OR_RAISE(
      auto id, avroId(node, attribute, index, mapping, field.name()));
  if (!id) {
    return ::iceberg::InvalidSchema("Missing Avro {}", attribute);
  }
  if (*id != field.field_id()) {
    return ::iceberg::InvalidSchema(
        "Avro {} mismatch, expected {}, got {}",
        attribute,
        field.field_id(),
        *id);
  }
  return {};
}

Result<std::unordered_map<int32_t, size_t>> avroFieldIndices(
    const avro::Node& record,
    const MappedFields* mapping) {
  std::unordered_map<int32_t, size_t> indices;
  indices.reserve(record.leaves());
  for (size_t i = 0; i < record.leaves(); ++i) {
    ICEBERG_ASSIGN_OR_RAISE(
        auto fieldId, avroId(record, "field-id", i, mapping, record.nameAt(i)));
    if (fieldId && !indices.emplace(*fieldId, i).second) {
      return ::iceberg::InvalidSchema("Duplicate Avro field-id {}", *fieldId);
    }
  }
  return indices;
}

Result<Projection> bindProjection(
    const Type& type,
    const avro::NodePtr& avroNode,
    ArrowSchema* schema,
    const MappedFields* mapping);

Result<Projection> bindField(
    const ::iceberg::SchemaField& field,
    const avro::NodePtr& avroNode,
    ArrowSchema* schema,
    const MappedFields* mapping,
    bool validateMissing) {
  const auto mappedField =
      mapping ? mapping->Field(field.field_id()) : std::nullopt;
  ICEBERG_ASSIGN_OR_RAISE(
      auto projection,
      bindProjection(
          *field.type(),
          avroNode,
          schema,
          mappedField ? mappedField->get().nested_mapping.get() : nullptr));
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
        "Setting Arrow extension name"));
  }
  ICEBERG_RETURN_UNEXPECTED(arrowStatus(
      ArrowSchemaSetMetadata(
          schema, reinterpret_cast<const char*>(metadata->data)),
      "Setting Arrow field metadata"));
  if (!field.optional()) {
    projection.requiredFieldName = field.name();
    schema->flags &= ~ARROW_FLAG_NULLABLE;
  }
  if (!avroNode && validateMissing) {
    if (field.initial_default() &&
        (field.optional() || !field.initial_default()->IsNull())) {
      projection.defaultValue = *field.initial_default();
    } else if (!field.optional()) {
      return ::iceberg::InvalidSchema(
          "Missing required Avro field {}", field.name());
    }
    if (projection.defaultValue &&
        *projection.defaultValue->type() != *field.type()) {
      return ::iceberg::InvalidSchema("Invalid default for {}", field.name());
    }
  }
  return projection;
}

Result<Projection> bindProjection(
    const Type& type,
    const avro::NodePtr& avroNode,
    ArrowSchema* schema,
    const MappedFields* mapping) {
  const auto node =
      type.type_id() == TypeId::kUnknown ? nullptr : nonNullNode(avroNode);
  if (node && node->type() == avro::AVRO_NULL) {
    // Unknown or optional fields may be encoded using Avro's null type.
    return bindProjection(type, nullptr, schema, nullptr);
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
        ICEBERG_ASSIGN_OR_RAISE(indices, avroFieldIndices(*node, mapping));
        projection.writerFields.resize(node->leaves());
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
                mapping,
                /*validateMissing=*/node != nullptr));
        if (found) {
          projection.writerFields[iter->second] = i;
        } else {
          projection.missingFields.push_back(i);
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
            checkAvroId(*node, "element-id", 0, element, mapping));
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
              mapping,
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
            checkAvroId(*node, "key-id", 0, map.key(), mapping));
        ICEBERG_RETURN_UNEXPECTED(
            checkAvroId(*node, "value-id", 0, map.value(), mapping));
        key = node->leafAt(0);
        value = node->leafAt(1);
      } else if (node && node->type() == avro::AVRO_ARRAY) {
        // A projected Iceberg map may also be an Avro array of key/value
        // records.
        const auto entry = nonNullNode(node->leafAt(0));
        if (!entry || entry->type() != avro::AVRO_RECORD ||
            entry->leaves() != 2) {
          return ::iceberg::InvalidSchema(
              "Expected Avro map entries with key and value");
        }
        ICEBERG_RETURN_UNEXPECTED(
            checkAvroId(*entry, "field-id", 0, map.key(), mapping));
        ICEBERG_RETURN_UNEXPECTED(
            checkAvroId(*entry, "field-id", 1, map.value(), mapping));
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
          bindField(
              map.key(),
              key,
              children[0],
              mapping,
              /*validateMissing=*/false));
      ICEBERG_ASSIGN_OR_RAISE(
          auto valueProjection,
          bindField(
              map.value(),
              value,
              children[1],
              mapping,
              /*validateMissing=*/false));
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
      if (node) {
        const auto logicalType = node->logicalType().type();
        projection.timestampMillis =
            logicalType == avro::LogicalType::TIMESTAMP_MILLIS ||
            logicalType == avro::LogicalType::LOCAL_TIMESTAMP_MILLIS;
      }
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

Status appendDefault(ArrowArray* array, const std::optional<Literal>& literal) {
  if (!literal || literal->IsNull()) {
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

void skipValue(avro::Decoder& decoder, const avro::NodePtr& node) {
  switch (node->type()) {
    case avro::AVRO_SYMBOLIC:
      skipValue(decoder, avro::resolveSymbol(node));
      break;
    case avro::AVRO_NULL:
      decoder.decodeNull();
      break;
    case avro::AVRO_BOOL:
      decoder.decodeBool();
      break;
    case avro::AVRO_INT:
      decoder.decodeInt();
      break;
    case avro::AVRO_LONG:
      decoder.decodeLong();
      break;
    case avro::AVRO_FLOAT:
      decoder.decodeFloat();
      break;
    case avro::AVRO_DOUBLE:
      decoder.decodeDouble();
      break;
    case avro::AVRO_STRING:
      decoder.skipString();
      break;
    case avro::AVRO_BYTES:
      decoder.skipBytes();
      break;
    case avro::AVRO_FIXED:
      decoder.skipFixed(node->fixedSize());
      break;
    case avro::AVRO_ENUM:
      decoder.decodeEnum();
      break;
    case avro::AVRO_RECORD:
      for (size_t i = 0; i < node->leaves(); ++i) {
        skipValue(decoder, node->leafAt(i));
      }
      break;
    case avro::AVRO_UNION:
      skipValue(decoder, node->leafAt(decoder.decodeUnionIndex()));
      break;
    case avro::AVRO_ARRAY:
      for (size_t count; (count = decoder.skipArray()) != 0;) {
        for (size_t i = 0; i < count; ++i) {
          skipValue(decoder, node->leafAt(0));
        }
      }
      break;
    case avro::AVRO_MAP:
      for (size_t count; (count = decoder.skipMap()) != 0;) {
        for (size_t i = 0; i < count; ++i) {
          decoder.skipString();
          skipValue(decoder, node->leafAt(1));
        }
      }
      break;
    default:
      throw avro::Exception("Unexpected Avro schema node");
  }
}

class ArrowAppender {
 public:
  Status append(
      avro::Decoder& decoder,
      const avro::NodePtr& node,
      ArrowArray* array,
      const Projection& projection) {
    if (projection.type == TypeId::kUnknown ||
        node->type() == avro::AVRO_NULL) {
      if (projection.requiredFieldName) {
        return ::iceberg::InvalidSchema(
            "Null in required Avro field {}", *projection.requiredFieldName);
      }
      skipValue(decoder, node);
      return appendDefault(array, std::nullopt);
    }
    switch (node->type()) {
      case avro::AVRO_SYMBOLIC:
        return append(decoder, avro::resolveSymbol(node), array, projection);
      case avro::AVRO_UNION:
        return append(
            decoder,
            node->leafAt(decoder.decodeUnionIndex()),
            array,
            projection);
      default:
        break;
    }

    switch (projection.type) {
      case TypeId::kStruct:
        return appendRecord(decoder, *node, array, projection);
      case TypeId::kList:
        for (size_t count = decoder.arrayStart(); count != 0;
             count = decoder.arrayNext()) {
          for (size_t i = 0; i < count; ++i) {
            ICEBERG_RETURN_UNEXPECTED(append(
                decoder,
                node->leafAt(0),
                array->children[0],
                projection.children[0]));
          }
        }
        return arrowStatus(
            ArrowArrayFinishElement(array), "Finishing Avro list");
      case TypeId::kMap:
        return appendMap(decoder, *node, array, projection);
      case TypeId::kDecimal: {
        readBytes(decoder, *node);
        if (bytes_.size() > 16) {
          return ::iceberg::InvalidSchema("Avro decimal exceeds 128 bits");
        }
        ICEBERG_ASSIGN_OR_RAISE(
            auto decimal,
            ::iceberg::Decimal::FromBigEndian(bytes_.data(), bytes_.size()));
        return arrowStatus(
            appendDecimal(array, decimal), "Appending Avro decimal");
      }
      default:
        return appendPrimitive(decoder, *node, array, projection);
    }
  }

 private:
  Status appendRecord(
      avro::Decoder& decoder,
      const avro::Node& node,
      ArrowArray* array,
      const Projection& projection) {
    for (size_t i = 0; i < projection.writerFields.size(); ++i) {
      const auto target = projection.writerFields[i];
      if (target) {
        ICEBERG_RETURN_UNEXPECTED(append(
            decoder,
            node.leafAt(i),
            array->children[*target],
            projection.children[*target]));
      } else {
        skipValue(decoder, node.leafAt(i));
      }
    }
    for (const auto i : projection.missingFields) {
      ICEBERG_RETURN_UNEXPECTED(appendDefault(
          array->children[i], projection.children[i].defaultValue));
    }
    return arrowStatus(ArrowArrayFinishElement(array), "Finishing Avro record");
  }

  Status appendMap(
      avro::Decoder& decoder,
      const avro::Node& node,
      ArrowArray* array,
      const Projection& projection) {
    auto* entries = array->children[0];
    const bool nativeMap = node.type() == avro::AVRO_MAP;
    const auto item = nativeMap ? nullptr : node.leafAt(0);
    const auto entry = nonNullNode(item);
    const auto& key = nativeMap ? node.leafAt(0) : entry->leafAt(0);
    const auto& value = nativeMap ? node.leafAt(1) : entry->leafAt(1);
    for (size_t count = nativeMap ? decoder.mapStart() : decoder.arrayStart();
         count != 0;
         count = nativeMap ? decoder.mapNext() : decoder.arrayNext()) {
      for (size_t i = 0; i < count; ++i) {
        if (item && item->type() == avro::AVRO_UNION &&
            item->leafAt(decoder.decodeUnionIndex())->type() ==
                avro::AVRO_NULL) {
          return ::iceberg::InvalidSchema("Avro map entry cannot be null");
        }
        ICEBERG_RETURN_UNEXPECTED(
            append(decoder, key, entries->children[0], projection.children[0]));
        if (entries->children[0]->null_count != 0) {
          return ::iceberg::InvalidSchema("Avro map key cannot be null");
        }
        ICEBERG_RETURN_UNEXPECTED(append(
            decoder, value, entries->children[1], projection.children[1]));
        ICEBERG_RETURN_UNEXPECTED(arrowStatus(
            ArrowArrayFinishElement(entries), "Finishing Avro map entry"));
      }
    }
    return arrowStatus(ArrowArrayFinishElement(array), "Finishing Avro map");
  }

  void readBytes(avro::Decoder& decoder, const avro::Node& node) {
    if (node.type() == avro::AVRO_FIXED) {
      decoder.decodeFixed(node.fixedSize(), bytes_);
    } else {
      decoder.decodeBytes(bytes_);
    }
  }

  Status appendPrimitive(
      avro::Decoder& decoder,
      const avro::Node& node,
      ArrowArray* array,
      const Projection& projection) {
    int code;
    switch (node.type()) {
      case avro::AVRO_BOOL:
        code = ArrowArrayAppendInt(array, decoder.decodeBool());
        break;
      case avro::AVRO_INT:
        code = ArrowArrayAppendInt(array, decoder.decodeInt());
        break;
      case avro::AVRO_LONG: {
        auto value = decoder.decodeLong();
        if (projection.timestampMillis) {
          constexpr int64_t kMicrosPerMilli = 1000;
          if (value > std::numeric_limits<int64_t>::max() / kMicrosPerMilli ||
              value < std::numeric_limits<int64_t>::min() / kMicrosPerMilli) {
            return ::iceberg::Invalid("Avro timestamp overflows microseconds");
          }
          value *= kMicrosPerMilli;
        }
        code = ArrowArrayAppendInt(array, value);
        break;
      }
      case avro::AVRO_FLOAT:
        code = ArrowArrayAppendDouble(array, decoder.decodeFloat());
        break;
      case avro::AVRO_DOUBLE:
        code = ArrowArrayAppendDouble(array, decoder.decodeDouble());
        break;
      case avro::AVRO_STRING:
        decoder.decodeString(string_);
        code = ArrowArrayAppendString(
            array, {string_.data(), static_cast<int64_t>(string_.size())});
        break;
      case avro::AVRO_ENUM: {
        const auto& symbol = node.nameAt(decoder.decodeEnum());
        code = ArrowArrayAppendString(
            array, {symbol.data(), static_cast<int64_t>(symbol.size())});
        break;
      }
      case avro::AVRO_BYTES:
      case avro::AVRO_FIXED:
        readBytes(decoder, node);
        code = appendBytes(array, bytes_);
        break;
      default:
        return ::iceberg::InvalidSchema(
            "Unexpected Avro value in primitive field");
    }
    return arrowStatus(code, "Appending Avro value");
  }

  std::string string_;
  std::vector<uint8_t> bytes_;
};

class IcebergAvroManifestReader final : public ::iceberg::Reader {
 public:
  Status Open(const ::iceberg::ReaderOptions& options) override {
    if (!options.io || !options.projection) {
      return ::iceberg::InvalidArgument(
          "Iceberg Avro reader needs FileIO and a projection");
    }
    if (options.properties.Get(
            ::iceberg::ReaderProperties::kArrowUseLargeList)) {
      return ::iceberg::NotSupported(
          "Axiom Avro reader supports ordinary Arrow lists");
    }
    if (options.split) {
      return ::iceberg::NotSupported(
          "Iceberg Avro manifests are read as whole files");
    }
    const auto bufferSize =
        options.properties.Get(::iceberg::ReaderProperties::kAvroBufferSize);
    const auto batchSize =
        options.properties.Get(::iceberg::ReaderProperties::kBatchSize);
    if (bufferSize <= 0 || batchSize <= 0) {
      return ::iceberg::InvalidArgument(
          "Avro buffer and batch sizes must be positive");
    }
    ICEBERG_RETURN_UNEXPECTED(Close());
    ICEBERG_ASSIGN_OR_RAISE(
        auto file,
        options.length ? options.io->NewInputFile(options.path, *options.length)
                       : options.io->NewInputFile(options.path));
    ICEBERG_ASSIGN_OR_RAISE(auto input, file->Open());
    try {
      auto stream =
          std::make_unique<ManifestInputStream>(std::move(input), bufferSize);
      auto* streamPtr = stream.get();
      auto reader =
          std::make_unique<avro::DataFileReaderBase>(std::move(stream));
      nanoarrow::UniqueSchema schema;
      ArrowSchemaInit(schema.get());
      const auto& root = reader->dataSchema().root();
      std::unordered_set<const avro::Node*> visited;
      std::shared_ptr<::iceberg::NameMapping> mapping;
      // Like Iceberg Java, use names only for files written without IDs.
      if (!hasFieldIds(*root, visited)) {
        mapping = options.name_mapping;
        if (!mapping) {
          ICEBERG_ASSIGN_OR_RAISE(
              mapping, ::iceberg::CreateMapping(*options.projection));
        }
      }
      ICEBERG_ASSIGN_OR_RAISE(
          auto projection,
          bindProjection(
              *options.projection,
              root,
              schema.get(),
              mapping ? &mapping->AsMappedFields() : nullptr));
      reader->init();
      stream_ = streamPtr;
      reader_ = std::move(reader);
      schema_ = std::move(schema);
      projection_ = std::move(projection);
      batchSize_ = batchSize;
      return {};
    } catch (const std::exception& error) {
      return ::iceberg::Invalid(
          "Opening Avro manifest {}: {}", options.path, error.what());
    }
  }

  Status Close() override {
    auto status = stream_ ? stream_->close() : Status{};
    stream_ = nullptr;
    reader_.reset();
    return status;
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
      if (!reader_->hasMore()) {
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
        reader_->decr();
        ICEBERG_RETURN_UNEXPECTED(appender_.append(
            reader_->decoder(),
            reader_->dataSchema().root(),
            array.get(),
            projection_));
      } while (array->length < batchSize_ && reader_->hasMore());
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
  ManifestInputStream* stream_{nullptr};
  std::unique_ptr<avro::DataFileReaderBase> reader_;
  ArrowAppender appender_;
  Projection projection_{};
  nanoarrow::UniqueSchema schema_;
  int64_t batchSize_{0};
};

} // namespace

void registerIcebergManifestReaders() {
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
          return std::make_unique<IcebergAvroManifestReader>();
        }};
  }();
}

} // namespace facebook::axiom::connector::iceberg
