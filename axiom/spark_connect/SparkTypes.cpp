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

#include "axiom/spark_connect/SparkTypes.h"
#include <fmt/format.h>
#include <folly/String.h>
#include <folly/json.h>
#include <functional>
#include <string>
#include "velox/common/base/Exceptions.h"
#include "velox/type/DecimalUtil.h"

using namespace facebook;

namespace axiom::spark_connect {

// static
velox::TypePtr SparkTypes::toVeloxType(
    const spark::connect::DataType& sparkType) {
  static std::unordered_map<int32_t, velox::TypePtr> sparkToVeloxType = {
      {spark::connect::DataType::kNull, velox::UNKNOWN()},
      {spark::connect::DataType::kBoolean, velox::BOOLEAN()},
      {spark::connect::DataType::kByte, velox::TINYINT()},
      {spark::connect::DataType::kShort, velox::SMALLINT()},
      {spark::connect::DataType::kInteger, velox::INTEGER()},
      {spark::connect::DataType::kLong, velox::BIGINT()},
      {spark::connect::DataType::kFloat, velox::REAL()},
      {spark::connect::DataType::kDouble, velox::DOUBLE()},
      {spark::connect::DataType::kBinary, velox::VARBINARY()},
      {spark::connect::DataType::kString, velox::VARCHAR()},
      {spark::connect::DataType::kDate, velox::DATE()},
      {spark::connect::DataType::kTimestamp, velox::TIMESTAMP()},
  };
  auto it = sparkToVeloxType.find(sparkType.kind_case());
  if (it != sparkToVeloxType.end()) {
    return it->second;
  }

  switch (sparkType.kind_case()) {
    case spark::connect::DataType::kDecimal: {
      // Spark's DecimalType() is DECIMAL(10, 0).
      const auto& decimal = sparkType.decimal();
      return velox::DECIMAL(
          decimal.has_precision() ? decimal.precision() : 10,
          decimal.has_scale() ? decimal.scale() : 0);
    }
    case spark::connect::DataType::kArray:
      return velox::ARRAY(toVeloxType(sparkType.array().element_type()));
    case spark::connect::DataType::kMap:
      return velox::MAP(
          toVeloxType(sparkType.map().key_type()),
          toVeloxType(sparkType.map().value_type()));
    case spark::connect::DataType::kStruct: {
      std::vector<std::string> names;
      std::vector<velox::TypePtr> types;
      for (const auto& field : sparkType.struct_().fields()) {
        names.push_back(field.name());
        types.push_back(toVeloxType(field.data_type()));
      }
      return velox::ROW(std::move(names), std::move(types));
    }
    default:
      VELOX_NYI(
          "Data type conversion not implemented yet for '{}'",
          fmt::underlying(sparkType.kind_case()));
  }
}

// Returns the Velox type for a particular Spark literal.
// static
velox::TypePtr SparkTypes::toVeloxType(
    const spark::connect::Expression::Literal& literal) {
  static std::unordered_map<int32_t, velox::TypePtr> literalToType = {
      {spark::connect::Expression::Literal::kNull, velox::UNKNOWN()},
      {spark::connect::Expression::Literal::kBoolean, velox::BOOLEAN()},
      {spark::connect::Expression::Literal::kByte, velox::TINYINT()},
      {spark::connect::Expression::Literal::kShort, velox::SMALLINT()},
      {spark::connect::Expression::Literal::kInteger, velox::INTEGER()},
      {spark::connect::Expression::Literal::kLong, velox::BIGINT()},
      {spark::connect::Expression::Literal::kFloat, velox::REAL()},
      {spark::connect::Expression::Literal::kDouble, velox::DOUBLE()},
      {spark::connect::Expression::Literal::kBinary, velox::VARBINARY()},
      {spark::connect::Expression::Literal::kString, velox::VARCHAR()},
      {spark::connect::Expression::Literal::kDate, velox::DATE()},
      {spark::connect::Expression::Literal::kTimestamp, velox::TIMESTAMP()},
  };
  auto it = literalToType.find(literal.literal_type_case());
  if (it != literalToType.end()) {
    return it->second;
  }

  // Special cases:
  switch (literal.literal_type_case()) {
    // There is no map literal, as it seems.
    case spark::connect::Expression::Literal::kArray:
      return velox::ARRAY(toVeloxType(literal.array().element_type()));

    // Returns the type of the null.
    case spark::connect::Expression::Literal::kNull:
      return toVeloxType(literal.null());

    default:
      VELOX_NYI(
          "Literal type conversion not implemented yet for '{}'",
          fmt::underlying(literal.literal_type_case()));
  }
}

namespace {

using Literal = spark::connect::Expression::Literal;

// Writes a value of one Velox type, null or not, into a Spark literal. Resolves
// the type once, so that writing many values, such as the elements of an
// array, does not repeat the work.
class LiteralWriter {
 public:
  explicit LiteralWriter(const velox::TypePtr& type)
      : nullType_{SparkTypes::toSparkType(type)},
        writeValue_{makeValueWriter(type)} {}

  void write(const velox::Variant& value, Literal& literal) const {
    if (value.isNull()) {
      *literal.mutable_null() = nullType_;
      return;
    }
    writeValue_(value, literal);
  }

 private:
  // Writes a non-null value.
  using ValueWriter = std::function<void(const velox::Variant&, Literal&)>;

  static ValueWriter makeValueWriter(const velox::TypePtr& type);

  // The literal of a null value.
  const spark::connect::DataType nullType_;

  const ValueWriter writeValue_;
};

// static
LiteralWriter::ValueWriter LiteralWriter::makeValueWriter(
    const velox::TypePtr& type) {
  if (type->isDate()) {
    return [](const velox::Variant& value, Literal& literal) {
      literal.set_date(value.value<int32_t>());
    };
  }
  if (type->isDecimal()) {
    const auto [precision, scale] = velox::getDecimalPrecisionScale(*type);
    return [type, precision, scale](
               const velox::Variant& value, Literal& literal) {
      auto* decimal = literal.mutable_decimal();
      decimal->set_value(
          velox::DecimalUtil::toString(
              type->isShortDecimal() ? value.value<int64_t>()
                                     : value.value<velox::int128_t>(),
              *type));
      decimal->set_precision(precision);
      decimal->set_scale(scale);
    };
  }
  switch (type->kind()) {
    case velox::TypeKind::BOOLEAN:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_boolean(value.value<bool>());
      };
    case velox::TypeKind::TINYINT:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_byte(value.value<int8_t>());
      };
    case velox::TypeKind::SMALLINT:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_short_(value.value<int16_t>());
      };
    case velox::TypeKind::INTEGER:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_integer(value.value<int32_t>());
      };
    case velox::TypeKind::BIGINT:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_long_(value.value<int64_t>());
      };
    case velox::TypeKind::REAL:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_float_(value.value<float>());
      };
    case velox::TypeKind::DOUBLE:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_double_(value.value<double>());
      };
    case velox::TypeKind::VARCHAR:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_string(value.value<std::string>());
      };
    case velox::TypeKind::VARBINARY:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_binary(value.value<velox::TypeKind::VARBINARY>());
      };
    case velox::TypeKind::TIMESTAMP:
      return [](const velox::Variant& value, Literal& literal) {
        literal.set_timestamp(value.value<velox::Timestamp>().toMicros());
      };
    case velox::TypeKind::ARRAY: {
      auto elementType = SparkTypes::toSparkType(type->childAt(0));
      auto element = std::make_shared<LiteralWriter>(type->childAt(0));
      return
          [elementType = std::move(elementType), element = std::move(element)](
              const velox::Variant& value, Literal& literal) {
            auto* array = literal.mutable_array();
            *array->mutable_element_type() = elementType;
            for (const auto& item : value.value<velox::TypeKind::ARRAY>()) {
              element->write(item, *array->add_elements());
            }
          };
    }
    default:
      VELOX_NYI(
          "Spark Connect literals cannot carry this type: {}",
          type->toString());
  }
}

} // namespace

// static
spark::connect::Expression::Literal SparkTypes::toLiteral(
    const velox::Variant& value,
    const velox::TypePtr& type) {
  Literal literal;
  LiteralWriter(type).write(value, literal);
  return literal;
}

// static
std::shared_ptr<velox::Variant> SparkTypes::toVariant(
    const spark::connect::Expression::Literal& literal) {
  switch (literal.literal_type_case()) {
    case spark::connect::Expression::Literal::kNull:
      return std::make_shared<velox::Variant>(
          velox::Variant::null(toVeloxType(literal.null())->kind()));

    case spark::connect::Expression::Literal::kBinary:
      return std::make_shared<velox::Variant>(
          velox::Variant::binary(literal.binary()));

    case spark::connect::Expression::Literal::kBoolean:
      return std::make_shared<velox::Variant>(literal.boolean());

    case spark::connect::Expression::Literal::kByte:
      return std::make_shared<velox::Variant>(literal.byte());

    case spark::connect::Expression::Literal::kShort:
      return std::make_shared<velox::Variant>(literal.short_());

    case spark::connect::Expression::Literal::kInteger:
      return std::make_shared<velox::Variant>(literal.integer());

    case spark::connect::Expression::Literal::kLong:
      return std::make_shared<velox::Variant>(literal.long_());

    case spark::connect::Expression::Literal::kFloat:
      return std::make_shared<velox::Variant>(literal.float_());

    case spark::connect::Expression::Literal::kDouble:
      return std::make_shared<velox::Variant>(literal.double_());

    case spark::connect::Expression::Literal::kString:
      return std::make_shared<velox::Variant>(literal.string());

    case spark::connect::Expression::Literal::kDate:
      return std::make_shared<velox::Variant>(literal.date());

    case spark::connect::Expression::Literal::kTimestamp:
      return std::make_shared<velox::Variant>(literal.timestamp());

    default:
      VELOX_NYI(
          "Literal type to variant not implemented yet for '{}'",
          fmt::underlying(literal.literal_type_case()));
  }
}

namespace {

// This is a simple example of a json type created by Spark Connect:
// {
//  "fields":
//   [
//     {"metadata":{},"name":"Name","nullable":true,"type":"string"},
//     {"metadata":{},"name":"Age","nullable":true,"type":"long"},
//     {"metadata":{},"name":"List","nullable":true,"type":
//        {"containsNull":true,"elementType":"string","type":"array"}
//     }
//   ],
//  "type":"struct"
// }
//
// The format is a little wonky so it requires a bit more care in the recursion
// for complex types.
velox::TypePtr jsonToVeloxType(const folly::dynamic& obj) {
  // "leaves" are primitive type.
  if (obj.isString()) {
    const auto& sparkType = obj.asString();

    if (sparkType == "string") {
      return velox::VARCHAR();
    } else if (sparkType == "binary") {
      return velox::VARBINARY();
    } else if (sparkType == "byte") {
      return velox::TINYINT();
    } else if (sparkType == "short") {
      return velox::SMALLINT();
    } else if (sparkType == "integer") {
      return velox::INTEGER();
    } else if (sparkType == "long") {
      return velox::BIGINT();
    } else if (sparkType == "float") {
      return velox::REAL();
    } else if (sparkType == "double") {
      return velox::DOUBLE();
    } else if (sparkType == "boolean") {
      return velox::BOOLEAN();
    } else if (sparkType == "timestamp") {
      return velox::TIMESTAMP();
    } else if (sparkType == "date") {
      return velox::DATE();
    } else if (sparkType == "void") {
      return velox::UNKNOWN();
    }
  }
  // Complex types are handled differently. Rows have a string description as
  // the "type" attributes, while arrays and maps have objects.
  else if (obj.isObject()) {
    if (obj["type"].isString()) {
      const auto& sparkType = obj["type"].asString();

      if (sparkType == "struct") {
        std::vector<velox::TypePtr> types;
        std::vector<std::string> names;

        for (const auto& child : obj["fields"]) {
          types.push_back(jsonToVeloxType(child));
          names.push_back(child["name"].asString());
        }
        return velox::ROW(std::move(names), std::move(types));
      } else if (sparkType == "array") {
        return velox::ARRAY(jsonToVeloxType(obj["elementType"]));
      } else if (sparkType == "map") {
        return velox::MAP(
            jsonToVeloxType(obj["keyType"]), jsonToVeloxType(obj["valueType"]));
      } else {
        return jsonToVeloxType(obj["type"]);
      }
    } else if (obj["type"].isObject()) {
      return jsonToVeloxType(obj["type"]);
    }
  }
  VELOX_NYI("Spark JSON type is not supported: {}", folly::toJson(obj));
}

} // namespace

// static
velox::TypePtr SparkTypes::parseJsonType(std::string_view json) {
  try {
    return jsonToVeloxType(folly::parseJson(json));
  } catch (const folly::json::parse_error& e) {
    VELOX_USER_FAIL("Failed to parse Spark type JSON: {}", e.what());
  }
}

// static
spark::connect::DataType SparkTypes::toSparkType(const velox::TypePtr& type) {
  spark::connect::DataType result;
  if (type->isDate()) {
    result.mutable_date();
    return result;
  }
  if (type->isDecimal()) {
    const auto [precision, scale] = velox::getDecimalPrecisionScale(*type);
    result.mutable_decimal()->set_precision(precision);
    result.mutable_decimal()->set_scale(scale);
    return result;
  }
  switch (type->kind()) {
    case velox::TypeKind::UNKNOWN:
      result.mutable_null();
      break;
    case velox::TypeKind::BOOLEAN:
      result.mutable_boolean();
      break;
    case velox::TypeKind::TINYINT:
      result.mutable_byte();
      break;
    case velox::TypeKind::SMALLINT:
      result.mutable_short_();
      break;
    case velox::TypeKind::INTEGER:
      result.mutable_integer();
      break;
    case velox::TypeKind::BIGINT:
      result.mutable_long_();
      break;
    case velox::TypeKind::REAL:
      result.mutable_float_();
      break;
    case velox::TypeKind::DOUBLE:
      result.mutable_double_();
      break;
    case velox::TypeKind::VARCHAR:
      result.mutable_string();
      break;
    case velox::TypeKind::VARBINARY:
      result.mutable_binary();
      break;
    case velox::TypeKind::TIMESTAMP:
      result.mutable_timestamp();
      break;
    case velox::TypeKind::ARRAY: {
      auto* array = result.mutable_array();
      *array->mutable_element_type() = toSparkType(type->childAt(0));
      array->set_contains_null(true);
      break;
    }
    case velox::TypeKind::MAP: {
      auto* map = result.mutable_map();
      *map->mutable_key_type() = toSparkType(type->childAt(0));
      *map->mutable_value_type() = toSparkType(type->childAt(1));
      map->set_value_contains_null(true);
      break;
    }
    case velox::TypeKind::ROW: {
      const auto& rowType = type->asRow();
      auto* fields = result.mutable_struct_();
      for (uint32_t i = 0; i < rowType.size(); ++i) {
        auto* field = fields->add_fields();
        field->set_name(rowType.nameOf(i));
        *field->mutable_data_type() = toSparkType(rowType.childAt(i));
        field->set_nullable(true);
      }
      break;
    }
    default:
      VELOX_NYI("Type is not supported in a schema: {}", type->toString());
  }
  return result;
}

namespace {

// Returns Spark's name for 'type' in a schema tree.
std::string typeName(const spark::connect::DataType& type) {
  using Kind = spark::connect::DataType::KindCase;
  switch (type.kind_case()) {
    case Kind::kNull:
      return "void";
    case Kind::kBoolean:
      return "boolean";
    case Kind::kByte:
      return "byte";
    case Kind::kShort:
      return "short";
    case Kind::kInteger:
      return "integer";
    case Kind::kLong:
      return "long";
    case Kind::kFloat:
      return "float";
    case Kind::kDouble:
      return "double";
    case Kind::kString:
      return "string";
    case Kind::kBinary:
      return "binary";
    case Kind::kDate:
      return "date";
    case Kind::kTimestamp:
      return "timestamp";
    case Kind::kDecimal:
      return fmt::format(
          "decimal({},{})", type.decimal().precision(), type.decimal().scale());
    case Kind::kArray:
      return "array";
    case Kind::kMap:
      return "map";
    case Kind::kStruct:
      return "struct";
    default:
      VELOX_NYI(
          "Type is not supported in a schema tree: {}",
          spark::connect::DataType::descriptor()
              ->FindFieldByNumber(type.kind_case())
              ->name());
  }
}

// Appends the lines of the fields, element, or key and value of 'type' to
// 'out', each starting with 'prefix'.
void appendTree(
    const spark::connect::DataType& type,
    std::string_view prefix,
    std::string& out) {
  if (!type.has_struct_() && !type.has_array() && !type.has_map()) {
    return;
  }
  const auto nested = fmt::format("{}    |", prefix);
  if (type.has_struct_()) {
    for (const auto& field : type.struct_().fields()) {
      out += fmt::format(
          "{}-- {}: {} (nullable = {})\n",
          prefix,
          field.name(),
          typeName(field.data_type()),
          field.nullable());
      appendTree(field.data_type(), nested, out);
    }
  } else if (type.has_array()) {
    const auto& array = type.array();
    out += fmt::format(
        "{}-- element: {} (containsNull = {})\n",
        prefix,
        typeName(array.element_type()),
        array.contains_null());
    appendTree(array.element_type(), nested, out);
  } else if (type.has_map()) {
    const auto& map = type.map();
    out += fmt::format("{}-- key: {}\n", prefix, typeName(map.key_type()));
    appendTree(map.key_type(), nested, out);
    out += fmt::format(
        "{}-- value: {} (valueContainsNull = {})\n",
        prefix,
        typeName(map.value_type()),
        map.value_contains_null());
    appendTree(map.value_type(), nested, out);
  }
}

} // namespace

// static
std::string SparkTypes::toTreeString(const spark::connect::DataType& schema) {
  VELOX_CHECK(schema.has_struct_(), "A schema must be a struct");
  std::string out = "root\n";
  appendTree(schema, " |", out);
  return out;
}

} // namespace axiom::spark_connect
