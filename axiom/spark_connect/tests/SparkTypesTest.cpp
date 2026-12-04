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

#include <gtest/gtest.h>

#include "axiom/spark_connect/SparkTypes.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/type/Type.h"

using namespace facebook;

namespace axiom::spark_connect::test {
namespace {

class SparkTypesTest : public ::testing::Test {};

TEST_F(SparkTypesTest, toVeloxTypeFromDataType) {
  // Create and test primitive types
  spark::connect::DataType dataType;

  dataType.mutable_boolean();
  EXPECT_EQ(velox::BOOLEAN(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_byte();
  EXPECT_EQ(velox::TINYINT(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_short_();
  EXPECT_EQ(velox::SMALLINT(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_integer();
  EXPECT_EQ(velox::INTEGER(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_long_();
  EXPECT_EQ(velox::BIGINT(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_double_();
  EXPECT_EQ(velox::DOUBLE(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_float_();
  EXPECT_EQ(velox::REAL(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_string();
  EXPECT_EQ(velox::VARCHAR(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_date();
  EXPECT_EQ(velox::DATE(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_timestamp();
  EXPECT_EQ(velox::TIMESTAMP(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_binary();
  EXPECT_EQ(velox::VARBINARY(), SparkTypes::toVeloxType(dataType));

  dataType.mutable_null();
  EXPECT_EQ(velox::UNKNOWN(), SparkTypes::toVeloxType(dataType));

  // DecimalType() is DECIMAL(10, 0).
  dataType.mutable_decimal();
  EXPECT_EQ(*velox::DECIMAL(10, 0), *SparkTypes::toVeloxType(dataType));
  dataType.mutable_decimal()->set_precision(20);
  dataType.mutable_decimal()->set_scale(3);
  EXPECT_EQ(*velox::DECIMAL(20, 3), *SparkTypes::toVeloxType(dataType));

  spark::connect::DataType array;
  array.mutable_array()->mutable_element_type()->mutable_integer();
  EXPECT_EQ(*velox::ARRAY(velox::INTEGER()), *SparkTypes::toVeloxType(array));

  spark::connect::DataType map;
  map.mutable_map()->mutable_key_type()->mutable_string();
  *map.mutable_map()->mutable_value_type() = array;
  EXPECT_EQ(
      *velox::MAP(velox::VARCHAR(), velox::ARRAY(velox::INTEGER())),
      *SparkTypes::toVeloxType(map));

  spark::connect::DataType row;
  auto* first = row.mutable_struct_()->add_fields();
  first->set_name("x");
  first->mutable_data_type()->mutable_long_();
  auto* second = row.mutable_struct_()->add_fields();
  second->set_name("y");
  *second->mutable_data_type() = map;
  EXPECT_EQ(
      *velox::ROW(
          {"x", "y"},
          {velox::BIGINT(),
           velox::MAP(velox::VARCHAR(), velox::ARRAY(velox::INTEGER()))}),
      *SparkTypes::toVeloxType(row));
}

TEST_F(SparkTypesTest, toVeloxTypeFromLiteral) {
  // Test boolean literal
  spark::connect::Expression::Literal boolLiteral;
  boolLiteral.set_boolean(true);
  EXPECT_EQ(velox::BOOLEAN(), SparkTypes::toVeloxType(boolLiteral));

  // Test integer literal
  spark::connect::Expression::Literal intLiteral;
  intLiteral.set_integer(42);
  EXPECT_EQ(velox::INTEGER(), SparkTypes::toVeloxType(intLiteral));

  // Test long literal
  spark::connect::Expression::Literal longLiteral;
  longLiteral.set_long_(42L);
  EXPECT_EQ(velox::BIGINT(), SparkTypes::toVeloxType(longLiteral));

  // Test double literal
  spark::connect::Expression::Literal doubleLiteral;
  doubleLiteral.set_double_(3.14);
  EXPECT_EQ(velox::DOUBLE(), SparkTypes::toVeloxType(doubleLiteral));

  // Test string literal
  spark::connect::Expression::Literal stringLiteral;
  stringLiteral.set_string("hello");
  EXPECT_EQ(velox::VARCHAR(), SparkTypes::toVeloxType(stringLiteral));

  // Test binary literal
  spark::connect::Expression::Literal binaryLiteral;
  binaryLiteral.set_binary("binary data");
  EXPECT_EQ(velox::VARBINARY(), SparkTypes::toVeloxType(binaryLiteral));

  // Test null literal
  spark::connect::Expression::Literal nullLiteral;
  nullLiteral.mutable_null();
  EXPECT_EQ(velox::UNKNOWN(), SparkTypes::toVeloxType(nullLiteral));
}

TEST_F(SparkTypesTest, toVariant) {
  spark::connect::Expression::Literal literal;

  literal.set_boolean(true);
  EXPECT_EQ(SparkTypes::toVariant(literal)->kind(), velox::TypeKind::BOOLEAN);

  literal.set_integer(42);
  EXPECT_EQ(SparkTypes::toVariant(literal)->kind(), velox::TypeKind::INTEGER);

  literal.set_float_(0.99);
  EXPECT_EQ(SparkTypes::toVariant(literal)->kind(), velox::TypeKind::REAL);

  literal.set_string("hello world");
  EXPECT_EQ(SparkTypes::toVariant(literal)->kind(), velox::TypeKind::VARCHAR);

  // Variants operate on the pysical type layer, so they don't understand
  // logical types.
  literal.set_date(0);
  EXPECT_EQ(SparkTypes::toVariant(literal)->kind(), velox::TypeKind::INTEGER);
}

TEST_F(SparkTypesTest, toLiteral) {
  using Literal = spark::connect::Expression::Literal;

  auto literal = SparkTypes::toLiteral(int64_t{42}, velox::BIGINT());
  EXPECT_EQ(literal.literal_type_case(), Literal::kLong);
  EXPECT_EQ(literal.long_(), 42);

  literal = SparkTypes::toLiteral(1.5, velox::DOUBLE());
  EXPECT_EQ(literal.literal_type_case(), Literal::kDouble);
  EXPECT_EQ(literal.double_(), 1.5);

  literal = SparkTypes::toLiteral("hello", velox::VARCHAR());
  EXPECT_EQ(literal.literal_type_case(), Literal::kString);
  EXPECT_EQ(literal.string(), "hello");

  literal = SparkTypes::toLiteral(
      velox::Variant::binary("bytes"), velox::VARBINARY());
  EXPECT_EQ(literal.literal_type_case(), Literal::kBinary);
  EXPECT_EQ(literal.binary(), "bytes");

  literal = SparkTypes::toLiteral(int32_t{10}, velox::DATE());
  EXPECT_EQ(literal.literal_type_case(), Literal::kDate);
  EXPECT_EQ(literal.date(), 10);

  // Spark timestamps are in microseconds.
  literal =
      SparkTypes::toLiteral(velox::Timestamp(2, 3'000), velox::TIMESTAMP());
  EXPECT_EQ(literal.literal_type_case(), Literal::kTimestamp);
  EXPECT_EQ(literal.timestamp(), 2'000'003);

  literal = SparkTypes::toLiteral(
      velox::Variant::null(velox::TypeKind::BIGINT), velox::BIGINT());
  EXPECT_EQ(literal.literal_type_case(), Literal::kNull);
  EXPECT_EQ(SparkTypes::toVeloxType(literal.null()), velox::BIGINT());

  literal = SparkTypes::toLiteral(int64_t{12'345}, velox::DECIMAL(18, 2));
  EXPECT_EQ(literal.literal_type_case(), Literal::kDecimal);
  EXPECT_EQ(literal.decimal().value(), "123.45");
  EXPECT_EQ(literal.decimal().precision(), 18);
  EXPECT_EQ(literal.decimal().scale(), 2);

  literal = SparkTypes::toLiteral(
      velox::HugeInt::build(0, 12'345), velox::DECIMAL(38, 3));
  EXPECT_EQ(literal.decimal().value(), "12.345");

  literal = SparkTypes::toLiteral(
      velox::Variant::array(
          {int64_t{1}, velox::Variant::null(velox::TypeKind::BIGINT)}),
      velox::ARRAY(velox::BIGINT()));
  EXPECT_EQ(literal.literal_type_case(), Literal::kArray);
  EXPECT_EQ(
      SparkTypes::toVeloxType(literal.array().element_type()), velox::BIGINT());
  ASSERT_EQ(literal.array().elements_size(), 2);
  EXPECT_EQ(literal.array().elements(0).long_(), 1);
  EXPECT_EQ(literal.array().elements(1).literal_type_case(), Literal::kNull);

  VELOX_ASSERT_THROW(
      SparkTypes::toLiteral(
          velox::Variant::map({}),
          velox::MAP(velox::BIGINT(), velox::BIGINT())),
      "Spark Connect literals cannot carry this type: MAP<BIGINT,BIGINT>");
}

TEST_F(SparkTypesTest, parseJsonType) {
  // Test simple primitive type.
  EXPECT_EQ(velox::VARCHAR(), SparkTypes::parseJsonType("\"string\""));
  EXPECT_EQ(velox::INTEGER(), SparkTypes::parseJsonType("\"integer\""));
  EXPECT_EQ(velox::BIGINT(), SparkTypes::parseJsonType("\"long\""));

  // Test struct type.
  std::string structJson = R"({
    "type": "struct",
    "fields": [
      {"name": "name", "type": "string"},
      {"name": "age", "type": "integer"},
      {"name": "active", "type": "boolean"}
    ]
  })";

  auto structType = SparkTypes::parseJsonType(structJson);
  EXPECT_TRUE(structType->isRow());
  const auto& rowType = structType->asRow();
  EXPECT_EQ(3, rowType.size());
  EXPECT_EQ("name", rowType.nameOf(0));
  EXPECT_EQ("age", rowType.nameOf(1));
  EXPECT_EQ("active", rowType.nameOf(2));
  EXPECT_EQ(velox::VARCHAR(), rowType.childAt(0));
  EXPECT_EQ(velox::INTEGER(), rowType.childAt(1));
  EXPECT_EQ(velox::BOOLEAN(), rowType.childAt(2));

  // Test array type.
  std::string arrayJson = R"({
    "type": "array",
    "elementType": "string",
    "containsNull": true
  })";

  auto arrayType = SparkTypes::parseJsonType(arrayJson);
  EXPECT_TRUE(arrayType->isArray());
  EXPECT_EQ(velox::VARCHAR(), arrayType->asArray().elementType());

  // Test map type.
  std::string mapJson = R"({
    "type": "map",
    "keyType": "string",
    "valueType": "integer"
  })";

  auto mapType = SparkTypes::parseJsonType(mapJson);
  EXPECT_TRUE(mapType->isMap());
  EXPECT_EQ(velox::VARCHAR(), mapType->asMap().keyType());
  EXPECT_EQ(velox::INTEGER(), mapType->asMap().valueType());
}

} // namespace
} // namespace axiom::spark_connect::test
