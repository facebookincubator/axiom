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

#include <fmt/format.h>
#include <limits>
#include "axiom/sql/presto/tests/ExpectPrestoSqlError.h"
#include "axiom/sql/presto/tests/ExprMatcher.h"
#include "axiom/sql/presto/tests/PrestoParserTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/prestosql/types/JsonType.h"
#include "velox/functions/prestosql/types/QDigestRegistration.h"
#include "velox/functions/prestosql/types/QDigestType.h"
#include "velox/functions/prestosql/types/TDigestRegistration.h"
#include "velox/functions/prestosql/types/TDigestType.h"
#include "velox/functions/prestosql/types/TimeWithTimezoneType.h"
#include "velox/functions/prestosql/types/TimestampWithTimeZoneType.h"
#include "velox/parse/ExpressionsParser.h"

namespace axiom::sql::presto::test {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;
using facebook::axiom::logical_plan::test::ExprMatcher;

namespace {

class ExpressionParserTest : public PrestoParserTestBase {
 protected:
  lp::ExprPtr parseExpr(
      std::string_view sql,
      uint32_t maxExpressionWidth = ParserOptions::kMaxExpressionWidthDefault) {
    ParserOptions options;
    options.maxExpressionWidth = maxExpressionWidth;
    return PrestoParser(
               kConnectorId, "default", makeParserSession(std::move(options)))
        .parseExpression(sql, true);
  }

  lp::ExprPtr parseStrictExpr(std::string_view sql) {
    return makeStrictParser().parseExpression(sql, true);
  }

  // Matches a parsed expression against a reference expression (DuckDB syntax).
  bool match(const lp::ExprPtr& expr, const std::string& expected) {
    return ExprMatcher::match(expr, duckParser_.parseExpr(expected));
  }

  // Parses 'SELECT <expr> FROM nation' and verifies the project expression
  // matches expectedExpr via toString().
  void testNationExpr(std::string_view expr, std::string_view expectedExpr) {
    SCOPED_TRACE(expr);
    testSelect(
        fmt::format("SELECT {} FROM nation", expr),
        matchScan()
            .project([expectedExpr](const lp::LogicalPlanNodePtr& node) {
              auto& project = *node->as<lp::ProjectNode>();
              ASSERT_EQ(1, project.expressions().size());
              EXPECT_EQ(
                  std::string(expectedExpr),
                  project.expressionAt(0)->toString());
            })
            .output());
  }

  // Parses a decimal literal and verifies its value and type.
  template <typename T>
  void testDecimal(std::string_view sql, T value, const TypePtr& type) {
    SCOPED_TRACE(sql);

    auto expr = parseExpr(sql);

    ASSERT_TRUE(expr->isConstant());
    ASSERT_EQ(expr->type()->toString(), type->toString());

    auto v = expr->as<lp::ConstantExpr>()->value();
    ASSERT_FALSE(v->isNull());
    ASSERT_EQ(v->value<T>(), value);
  }

  facebook::velox::parse::DuckSqlExpressionsParser duckParser_;
};

TEST_F(ExpressionParserTest, types) {
  // Verifies that cast and try_cast produce the expected type and are preserved
  // as kCast and kTryCast special forms respectively.
  auto test = [&](std::string_view type, const TypePtr& expectedType) {
    SCOPED_TRACE(type);

    auto castExpr =
        parseExpr(fmt::format("cast(n_name as {}) FROM nation", type));
    VELOX_EXPECT_EQ_TYPES(castExpr->type(), expectedType);
    ASSERT_TRUE(castExpr->isSpecialForm());
    ASSERT_EQ(
        castExpr->as<lp::SpecialFormExpr>()->form(), lp::SpecialForm::kCast);

    auto tryCastExpr =
        parseExpr(fmt::format("try_cast(n_name as {}) FROM nation", type));
    VELOX_EXPECT_EQ_TYPES(tryCastExpr->type(), expectedType);
    ASSERT_TRUE(tryCastExpr->isSpecialForm());
    ASSERT_EQ(
        tryCastExpr->as<lp::SpecialFormExpr>()->form(),
        lp::SpecialForm::kTryCast);
  };

  test("boolean", BOOLEAN());
  test("tinyint", TINYINT());
  test("smallint", SMALLINT());
  test("int", INTEGER());
  test("integer", INTEGER());
  test("bIgInT", BIGINT());
  test("date", DATE());
  test("timestamp", TIMESTAMP());
  test("decimal(3)", DECIMAL(3, 0));
  test("decimal(3, 2)", DECIMAL(3, 2));
  test("decimal(33, 10)", DECIMAL(33, 10));
  // DECIMAL without parameters defaults to DECIMAL(38, 0), matching Presto.
  test("decimal", DECIMAL(38, 0));

  facebook::velox::registerTDigestType();
  facebook::velox::registerQDigestType();

  test("tdigest(double)", TDIGEST(DOUBLE()));
  test("qdigest(bigint)", QDIGEST(BIGINT()));
  test("qdigest(real)", QDIGEST(REAL()));
  test("qdigest(double)", QDIGEST(DOUBLE()));

  test("int array", ARRAY(INTEGER()));
  test("varchar array", ARRAY(VARCHAR()));
  test("map(integer, real)", MAP(INTEGER(), REAL()));
  test("row(int, double)", ROW({INTEGER(), DOUBLE()}));
  test("row(a int, b double)", ROW({"a", "b"}, {INTEGER(), DOUBLE()}));
}

TEST_F(ExpressionParserTest, decimal) {
  auto testShort =
      [&](std::string_view sql, int64_t value, const TypePtr& type) {
        testDecimal<int64_t>(sql, value, type);
      };

  auto testLong =
      [&](std::string_view sql, std::string_view value, const TypePtr& type) {
        testDecimal<int128_t>(sql, folly::to<int128_t>(value), type);
      };

  // Short decimals.
  testShort("DECIMAL '1.2'", 12, DECIMAL(2, 1));
  testShort("DECIMAL '-1.23'", -123, DECIMAL(3, 2));
  testShort("DECIMAL '+12.3'", 123, DECIMAL(3, 1));
  testShort("DECIMAL '1.2345'", 12345, DECIMAL(5, 4));
  testShort("DECIMAL '12'", 12, DECIMAL(2, 0));
  testShort("DECIMAL '12.'", 12, DECIMAL(2, 0));
  testShort("DECIMAL '.12'", 12, DECIMAL(2, 2));
  testShort("DECIMAL '000001.2'", 12, DECIMAL(2, 1));
  testShort("DECIMAL '-000001.2'", -12, DECIMAL(2, 1));

  // Long decimals.
  testLong(
      "decimal '11111222223333344444555556666677777888'",
      "11111222223333344444555556666677777888",
      DECIMAL(38, 0));
  testLong(
      "decimal '000000011111222223333344444555556666677777888'",
      "11111222223333344444555556666677777888",
      DECIMAL(38, 0));
  testLong(
      "decimal '11111222223333344444.55'",
      "1111122222333334444455",
      DECIMAL(22, 2));
  testLong(
      "decimal '00000000000000011111222223333344444.55'",
      "1111122222333334444455",
      DECIMAL(22, 2));
  testLong(
      "decimal '-11111.22222333334444455555'",
      "-1111122222333334444455555",
      DECIMAL(25, 20));

  // Zeros.
  testShort("DECIMAL '0'", 0, DECIMAL(1, 0));
  testShort("DECIMAL '00000000000000000000000'", 0, DECIMAL(1, 0));
  testShort("DECIMAL '0.'", 0, DECIMAL(1, 0));
  testShort("DECIMAL '0.0'", 0, DECIMAL(1, 1));
  testShort("DECIMAL '0.000'", 0, DECIMAL(3, 3));
  testShort("DECIMAL '.0'", 0, DECIMAL(1, 1));

  testLong(
      "DECIMAL '0.00000000000000000000000000000000000000'",
      "0",
      DECIMAL(38, 38));
}

TEST_F(ExpressionParserTest, doubleLiteral) {
  auto test = [&](std::string_view sql, double expected) {
    SCOPED_TRACE(sql);
    auto expr = parseExpr(sql);

    ASSERT_TRUE(expr->isConstant());
    ASSERT_EQ(expr->type()->toString(), DOUBLE()->toString());

    auto value = expr->as<lp::ConstantExpr>()->value();
    ASSERT_FALSE(value->isNull());
    ASSERT_DOUBLE_EQ(value->value<double>(), expected);
  };

  test("1E10", 1e10);
  test("1.5E10", 1.5e10);
  test("1.23E-5", 1.23e-5);
  test(".5E2", 0.5e2);
  test("1E+5", 1e5);

  // Magnitudes below DBL_MIN parse to their exact subnormal value.
  test("1.02537302548306E-309", 1.02537302548306e-309);
  test("5E-324", 5e-324);

  // Without an exponent the literal is a decimal, parsed as DOUBLE by default.
  test("0." + std::string(308, '0') + "1", 1e-309);
}

TEST_F(ExpressionParserTest, decimalLiteralAsDecimal) {
  // By default, 1.5 is parsed as DOUBLE.
  auto expr = parseExpr("1.5");
  VELOX_EXPECT_EQ_TYPES(expr->type(), DOUBLE());

  // With parseDecimalLiteralAsDouble=false, 1.5 is parsed as DECIMAL(2, 1).
  ParserOptions options;
  options.parseDecimalLiteralAsDouble = false;
  PrestoParser parser(
      kConnectorId, "default", makeParserSession(std::move(options)));
  expr = parser.parseExpression("1.5");
  VELOX_EXPECT_EQ_TYPES(expr->type(), DECIMAL(2, 1));

  expr = parser.parseExpression("123.45");
  VELOX_EXPECT_EQ_TYPES(expr->type(), DECIMAL(5, 2));
}

TEST_F(ExpressionParserTest, digitSeparators) {
  // Integer with underscores.
  auto expr = parseExpr("10_000");
  ASSERT_TRUE(expr->isConstant());
  VELOX_EXPECT_EQ_TYPES(expr->type(), INTEGER());
  EXPECT_EQ(expr->as<lp::ConstantExpr>()->value()->value<int32_t>(), 10'000);

  // Negative integer with underscores. Exercises stripDigitSeparators on the
  // fold path for negative literals (tryFoldNegatedIntegerLiteral).
  expr = parseExpr("-10_000");
  ASSERT_TRUE(expr->isConstant());
  VELOX_EXPECT_EQ_TYPES(expr->type(), INTEGER());
  EXPECT_EQ(expr->as<lp::ConstantExpr>()->value()->value<int32_t>(), -10'000);

  // Double with underscores.
  expr = parseExpr("1_000.5E2");
  ASSERT_TRUE(expr->isConstant());
  ASSERT_DOUBLE_EQ(
      expr->as<lp::ConstantExpr>()->value()->value<double>(), 1000.5e2);

  // Rejected when Friendly SQL is disabled.
  VELOX_ASSERT_THROW(
      parseStrictExpr("10_000"),
      "Underscores in numeric literals require Friendly SQL mode");
}

TEST_F(ExpressionParserTest, binaryLiteral) {
  auto test = [&](std::string_view sql, std::string_view expectedBytes) {
    SCOPED_TRACE(sql);
    auto expr = parseExpr(sql);

    ASSERT_TRUE(expr->isConstant());
    ASSERT_EQ(*expr->type(), *VARBINARY());

    auto value = expr->as<lp::ConstantExpr>()->value();
    ASSERT_FALSE(value->isNull());
    EXPECT_EQ(value->value<TypeKind::VARBINARY>(), expectedBytes);
  };

  test("X'48454C4C4F'", "HELLO");
  test(
      "X'abcdef1234567890ABCDEF'",
      "\xab\xcd\xef\x12\x34\x56\x78\x90\xAB\xCD\xEF");
  test("X'00'", std::string("\x00", 1));
  test("X''", "");

  test("x''", "");
  test("x' '", "");
  test("X'AB CD'", "\xAB\xCD");

  // Odd number of hex digits.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("X'a b c'"), "even number of digits");

  // Non-hexadecimal character.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(parseExpr("X'az'"), "hexadecimal digits");
}

TEST_F(ExpressionParserTest, stringLiteralEscapedQuotes) {
  auto test = [&](std::string_view sql, std::string_view expected) {
    SCOPED_TRACE(sql);
    auto expr = parseExpr(sql);

    ASSERT_TRUE(expr->isConstant());
    ASSERT_EQ(*expr->type(), *VARCHAR());

    auto value = expr->as<lp::ConstantExpr>()->value();
    ASSERT_FALSE(value->isNull());
    EXPECT_EQ(value->value<std::string>(), expected);
  };

  // Simple string without escapes.
  test("'hello'", "hello");

  // Doubled single quote should produce a single quote.
  test("'it''s'", "it's");

  // Multiple escaped quotes.
  test("'it''s a ''test'''", "it's a 'test'");

  // Quote at start.
  test("'''hello'", "'hello");

  // Quote at end.
  test("'hello'''", "hello'");

  // Only escaped quotes.
  test("''''", "'");

  // Empty string.
  test("''", "");
}

TEST_F(ExpressionParserTest, unicodeStringLiteral) {
  auto test = [&](std::string_view sql, std::string_view expected) {
    SCOPED_TRACE(sql);
    auto expr = parseExpr(sql);

    ASSERT_TRUE(expr->isConstant());
    ASSERT_EQ(*expr->type(), *VARCHAR());

    auto value = expr->as<lp::ConstantExpr>()->value();
    ASSERT_FALSE(value->isNull());
    EXPECT_EQ(value->value<std::string>(), expected);
  };

  // Doubled single quote in unicode string literal.
  test(R"(U&'it''s')", "it's");

  // 4-digit unicode escape: \000A is newline.
  test(R"(U&'hello\000Aworld')", "hello\nworld");

  // 6-digit escape with +.
  test(R"(U&'hello\+00000Aworld')", "hello\nworld");

  // Escaped backslash: \\ produces a single backslash.
  test(R"(U&'hello\\world')", "hello\\world");

  // Custom escape character via UESCAPE.
  test(R"(U&'hello#000Aworld' UESCAPE '#')", "hello\nworld");

  // No escape sequences.
  test(R"(U&'hello world')", "hello world");

  // Multi-byte character: \00E9 is 'é'.
  test(R"(U&'caf\00E9')", "caf\xC3\xA9");

  // Empty string.
  test(R"(U&'')", "");

  // Incomplete 4-digit escape sequence.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\6dB\8Bd5')"), "Incomplete escape sequence");

  // Incomplete escape at end of string.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\')"), "Incomplete escape sequence");

  // Incomplete 6-digit escape with +.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\+')"), "Incomplete escape sequence");

  // Invalid hex digit.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\K6B\8Bd5')"), "Invalid hexadecimal digit");

  // Invalid code point (out of range).
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\+FFFFFD\8Bd5')"), "Invalid escaped character");

  // Surrogate code point (4-digit).
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\DBFF')"),
      "Invalid escaped character. Escaped character is a surrogate");

  // Surrogate code point (6-digit).
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\+00DBFF')"),
      "Invalid escaped character. Escaped character is a surrogate");

  // Invalid UESCAPE: multi-character.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\8Bd5' UESCAPE '%%')"),
      "Invalid Unicode escape character");

  // Invalid UESCAPE: single quote.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr("U&'hello\\8Bd5' UESCAPE ''''"),
      "Invalid Unicode escape character");

  // Invalid UESCAPE: space.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\8Bd5' UESCAPE ' ')"),
      "Invalid Unicode escape character");

  // Invalid UESCAPE: hex digit.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\8Bd5' UESCAPE '1')"),
      "Invalid Unicode escape character");

  // Invalid UESCAPE: plus.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr(R"(U&'hello\8Bd5' UESCAPE '+')"),
      "Invalid Unicode escape character");
}

TEST_F(ExpressionParserTest, timestampLiteral) {
  auto test = [&](std::string_view sql, const TypePtr& expectedType) {
    SCOPED_TRACE(sql);
    auto expr = parseExpr(sql);

    VELOX_ASSERT_EQ_TYPES(expr->type(), expectedType);
  };

  test("TIMESTAMP '2020-01-01'", TIMESTAMP());
  test("TIMESTAMP '2020-01-01 00:00:00'", TIMESTAMP());
  test("TIMESTAMP '2020-01-01 00:00:00.000'", TIMESTAMP());
  test(
      "TIMESTAMP '2020-01-01 00:00 America/Los_Angeles'",
      TIMESTAMP_WITH_TIME_ZONE());

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("TIMESTAMP 'foo'"), "Not a valid timestamp literal");
}

TEST_F(ExpressionParserTest, timeLiteral) {
  auto test = [&](std::string_view sql) {
    SCOPED_TRACE(sql);
    VELOX_ASSERT_EQ_TYPES(parseExpr(sql)->type(), TIME());
  };

  test("TIME '00:00:00'");
  test("TIME '23:59:59'");
  test("TIME '01:02:03.456'");

  // A fixed offset makes it TIME WITH TIME ZONE, written with or without a
  // space. A named zone is not supported, as in Presto C++.
  VELOX_ASSERT_EQ_TYPES(
      parseExpr("TIME '01:02:03+00:00'")->type(), TIME_WITH_TIME_ZONE());
  VELOX_ASSERT_EQ_TYPES(
      parseExpr("TIME '01:02:03-07:00'")->type(), TIME_WITH_TIME_ZONE());
  VELOX_ASSERT_EQ_TYPES(
      parseExpr("TIME '01:02:03 +05:30'")->type(), TIME_WITH_TIME_ZONE());

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("TIME '01:02:03 UTC'"),
      "Not a valid time literal: Invalid time format: unexpected trailing "
      "characters");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("TIME 'foo'"),
      "Not a valid time literal: Invalid time format: failed to parse hour");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("TIME '24:00:00'"),
      "Not a valid time literal: Invalid hour value: 24");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("TIME '01:02:60'"),
      "Not a valid time literal: Invalid second value: 60");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("TIME '01:02:03+99:00'"),
      "Not a valid time literal: Invalid time format: unexpected trailing "
      "characters");
}

// JSON literals (json '...') should be translated as json_parse('...'),
// not CAST('...' AS JSON). CAST wraps the value as a JSON string, while
// json_parse interprets the value as JSON.
TEST_F(ExpressionParserTest, jsonLiteral) {
  auto expr = parseExpr(R"(json '{"a": 1}')");
  ASSERT_TRUE(expr->isConstant());
  VELOX_EXPECT_EQ_TYPES(expr->type(), JSON());
  EXPECT_EQ(
      expr->as<lp::ConstantExpr>()->value()->value<TypeKind::VARCHAR>(),
      R"({"a":1})");
}

TEST_F(ExpressionParserTest, normalize) {
  // The 1-arg normalize() defaults the form to NFC in Velox.
  ASSERT_TRUE(
      match(parseExpr("normalize(n_name) FROM nation"), "normalize(n_name)"));

  ASSERT_TRUE(match(
      parseExpr("normalize(n_name, NFC) FROM nation"),
      "normalize(n_name, 'NFC')"));
  ASSERT_TRUE(match(
      parseExpr("normalize(n_name, NFD) FROM nation"),
      "normalize(n_name, 'NFD')"));
  ASSERT_TRUE(match(
      parseExpr("normalize(n_name, NFKC) FROM nation"),
      "normalize(n_name, 'NFKC')"));
  ASSERT_TRUE(match(
      parseExpr("normalize(n_name, NFKD) FROM nation"),
      "normalize(n_name, 'NFKD')"));

  // The form is passed through as written, not upper-cased.
  ASSERT_TRUE(match(
      parseExpr("normalize(n_name, nfc) FROM nation"),
      "normalize(n_name, 'nfc')"));
}

TEST_F(ExpressionParserTest, atTimeZone) {
  // AT TIME ZONE translates to at_timezone().
  testNationExpr(
      "from_unixtime(n_nationkey, 'UTC') AT TIME ZONE 'America/New_York'",
      "at_timezone(from_unixtime(CAST(n_nationkey AS DOUBLE), UTC), America/New_York)");
  testNationExpr(
      "date_format(date_trunc('hour', from_unixtime(n_nationkey, 'UTC') AT TIME ZONE 'GMT'), '%Y-%m-%d+%H:00')",
      "date_format(date_trunc(hour, at_timezone(from_unixtime(CAST(n_nationkey AS DOUBLE), UTC), GMT)), %Y-%m-%d+%H:00)");
}

TEST_F(ExpressionParserTest, extract) {
  // EXTRACT(field FROM x) translates to a scalar function call.
  auto test = [&](std::string_view field, const std::string& expectedFunction) {
    auto sql = fmt::format(
        "EXTRACT({} FROM cast(n_name AS TIMESTAMP)) FROM nation", field);
    SCOPED_TRACE(sql);
    auto expr = parseExpr(sql);
    ASSERT_TRUE(expr->isCall());
    ASSERT_EQ(expr->as<lp::CallExpr>()->name(), expectedFunction);
  };

  test("YEAR", "year");
  test("MONTH", "month");
  test("DAY", "day");
  test("HOUR", "hour");
  test("MINUTE", "minute");
  test("SECOND", "second");
}

TEST_F(ExpressionParserTest, specialDateTimeFunctions) {
  // Special date/time keywords translate to zero-argument function calls,
  // which fold to the query's start time.
  for (const auto& [sql, type] : std::vector<std::pair<std::string, TypePtr>>{
           {"CURRENT_DATE", DATE()},
           {"current_date", DATE()},
           {"CURRENT_TIME", TIME_WITH_TIME_ZONE()},
           {"CURRENT_TIMESTAMP", TIMESTAMP_WITH_TIME_ZONE()},
           {"LOCALTIME", TIME()},
           {"LOCALTIMESTAMP", TIMESTAMP()},
       }) {
    SCOPED_TRACE(sql);
    const auto expr = parseExpr(sql);
    EXPECT_TRUE(expr->isConstant());
    VELOX_EXPECT_EQ_TYPES(expr->type(), type);
  }

  // Precision is not supported.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("CURRENT_TIME(3)"),
      "Precision for date/time functions is not supported yet");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("CURRENT_TIMESTAMP(6)"),
      "Precision for date/time functions is not supported yet");

  // The precision is an integer literal, so underscores separate digits.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("CURRENT_TIMESTAMP(1_2)"),
      "Precision for date/time functions is not supported yet");
  VELOX_ASSERT_THROW(
      parseStrictExpr("CURRENT_TIMESTAMP(1_2)"),
      "Underscores in numeric literals require Friendly SQL mode");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("CURRENT_TIMESTAMP(3000000000)"), "Precision out of range");
}

TEST_F(ExpressionParserTest, currentUser) {
  auto expr = parseExpr("CURRENT_USER");
  ASSERT_TRUE(expr->isConstant());
  ASSERT_EQ(*expr->type(), *VARCHAR());
  EXPECT_EQ(
      expr->as<lp::ConstantExpr>()->value()->value<std::string>(), "test");
}

TEST_F(ExpressionParserTest, nullif) {
  auto verifyNullIf = [&](const std::string& sql,
                          const TypePtr& expectedType,
                          const TypePtr& expectedCommonType) {
    auto expr = parseExpr(sql);
    ASSERT_TRUE(expr->isSpecialForm());

    auto* nullIf = expr->as<lp::SpecialFormExpr>();
    ASSERT_EQ(nullIf->form(), lp::SpecialForm::kNullIf);
    ASSERT_EQ(nullIf->inputs().size(), 3);

    VELOX_ASSERT_EQ_TYPES(expr->type(), expectedType);
    VELOX_EXPECT_EQ_TYPES(nullIf->inputAt(2)->type(), expectedCommonType);
  };

  // Same types.
  verifyNullIf("NULLIF(1, 2)", INTEGER(), INTEGER());
  verifyNullIf("nullif(1, 1)", INTEGER(), INTEGER());
  verifyNullIf("NULLIF('foo', 'bar')", VARCHAR(), VARCHAR());

  // Different types: return type is first arg's type, common type is the
  // least common supertype.
  verifyNullIf("NULLIF(TINYINT '1', 2)", TINYINT(), INTEGER());
  verifyNullIf("NULLIF(SMALLINT '1', BIGINT '2')", SMALLINT(), BIGINT());

  // Complex type: ARRAY(TINYINT) vs ARRAY(BIGINT) → common type is
  // ARRAY(BIGINT).
  verifyNullIf(
      "NULLIF(ARRAY[TINYINT '1'], ARRAY[BIGINT '2'])",
      ARRAY(TINYINT()),
      ARRAY(BIGINT()));

  // ROW with fields coerced in opposite directions. Neither ROW is coercible
  // to the other, but leastCommonSuperType produces ROW(BIGINT, BIGINT).
  verifyNullIf(
      "NULLIF(ROW(TINYINT '1', BIGINT '2'), ROW(BIGINT '1', TINYINT '2'))",
      ROW({TINYINT(), BIGINT()}),
      ROW({BIGINT(), BIGINT()}));

  // No common type.
  VELOX_ASSERT_THROW(
      parseExpr("NULLIF(1, 'a')"),
      "Cannot find common type for NULLIF arguments");
}

TEST_F(ExpressionParserTest, null) {
  testNationExpr("n_name is null", "is_null(n_name)");
  testNationExpr("n_name IS NULL", "is_null(n_name)");

  testNationExpr("n_name is not null", "not(is_null(n_name))");
  testNationExpr("n_name IS NOT NULL", "not(is_null(n_name))");
}

TEST_F(ExpressionParserTest, unaryArithmetic) {
  EXPECT_EQ("-1", parseExpr("-1")->toString());
  EXPECT_EQ("1", parseExpr("+1")->toString());
  testNationExpr(
      "-(n_nationkey + n_regionkey)", "negate(plus(n_nationkey, n_regionkey))");
}

TEST_F(ExpressionParserTest, integerLiteralBoundaries) {
  auto expectLiteral = [&](std::string_view sql, const Variant& expected) {
    SCOPED_TRACE(sql);
    auto expr = parseExpr(sql);
    ASSERT_TRUE(expr->isConstant());
    VELOX_EXPECT_EQ_TYPES(expr->type(), expected.inferType());
    EXPECT_EQ(*expr->as<lp::ConstantExpr>()->value(), expected);
  };

  // A literal is INTEGER when its signed value fits in INTEGER. Presto types
  // -2147483648 as BIGINT.
  expectLiteral("2147483647", std::numeric_limits<int32_t>::max());
  expectLiteral("-2147483648", std::numeric_limits<int32_t>::min());
  expectLiteral("2147483648", int64_t{2'147'483'648});
  expectLiteral("-2147483649", int64_t{-2'147'483'649});

  expectLiteral("9223372036854775807", std::numeric_limits<int64_t>::max());
  expectLiteral("-9223372036854775808", std::numeric_limits<int64_t>::min());
  expectLiteral(
      "-9223372036854775807", std::numeric_limits<int64_t>::min() + 1);

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("9223372036854775808"), "out of range");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("-99999999999999999999"), "out of range");
}

TEST_F(ExpressionParserTest, distinctFrom) {
  testNationExpr(
      "n_nationkey is distinct from n_regionkey",
      "distinct_from(n_nationkey, n_regionkey)");
  testNationExpr(
      "n_nationkey is not distinct from n_regionkey",
      "not(distinct_from(n_nationkey, n_regionkey))");
}

TEST_F(ExpressionParserTest, ifClause) {
  testNationExpr(
      "if (n_nationkey > n_regionkey, 100)",
      "IF(gt(n_nationkey, n_regionkey), 100, null)");
  testNationExpr(
      "if (n_nationkey > n_regionkey, 100, 200)",
      "IF(gt(n_nationkey, n_regionkey), 100, 200)");

  testNationExpr(
      "if (n_nationkey between 10 and 13, 'foo')",
      "IF(between(n_nationkey, 10, 13), foo, null)");
}

TEST_F(ExpressionParserTest, notBetween) {
  // NOT BETWEEN translates to not(between(x, low, high)).
  testNationExpr(
      "n_nationkey NOT BETWEEN 10 AND 20", "not(between(n_nationkey, 10, 20))");
}

TEST_F(ExpressionParserTest, switch) {
  // Searched CASE (CASE WHEN cond THEN result).
  testNationExpr(
      "case when n_nationkey > 2 then 100 when n_regionkey > 4 then 200 end",
      "SWITCH(gt(n_nationkey, 2), 100, gt(n_regionkey, 4), 200)");
  testNationExpr(
      "case when n_nationkey > 2 then 100 when n_regionkey > 4 then 200 else 300 end",
      "SWITCH(gt(n_nationkey, 2), 100, gt(n_regionkey, 4), 200, 300)");

  // An UNKNOWN condition, such as NULL, is coerced to boolean, and the CASE
  // keeps the type of its results.
  for (const auto& [sql, type] : std::vector<std::pair<std::string, TypePtr>>{
           {"case when null then 1 end", INTEGER()},
           {"case when null then 1 else 2 end", INTEGER()},
           {"case when null then 'x' end", VARCHAR()},
           {"case when null then 0 when 1 > 2 then 100 end", INTEGER()},
           {"case when if(true, null) then 1 end", INTEGER()},
       }) {
    SCOPED_TRACE(sql);
    VELOX_EXPECT_EQ_TYPES(parseExpr(sql)->type(), type);
  }
  testNationExpr(
      "case when null then n_nationkey end", "SWITCH(null, n_nationkey)");

  // Simple CASE (CASE x WHEN v THEN result) parses to CASE(x, v, result, ...,
  // [else]).
  testNationExpr(
      "case n_nationkey when 1 then 100 when 2 then 200 end",
      "CASE(n_nationkey, 1, 100, 2, 200)");
  testNationExpr(
      "case n_nationkey when 1 then 100 when 2 then 200 else 300 end",
      "CASE(n_nationkey, 1, 100, 2, 200, 300)");

  // The operand and the WHEN values are coerced to a common type.
  testNationExpr(
      "case cast(n_nationkey as integer) when 3000000000 then 100 end",
      "CASE(CAST(CAST(n_nationkey AS INTEGER) AS BIGINT), 3000000000, 100)");

  // So are the results.
  testNationExpr(
      "case n_nationkey when 1 then n_regionkey else 2.5 end",
      "CASE(n_nationkey, 1, CAST(n_regionkey AS DOUBLE), 2.5)");
}

TEST_F(ExpressionParserTest, in) {
  // A list of literals is IN_ARRAY over one ARRAY constant.
  testNationExpr("n_nationkey in (2,3,4)", "IN_ARRAY(n_nationkey, [2,3,4])");
  testNationExpr("n_nationkey IN (2,3,4)", "IN_ARRAY(n_nationkey, [2,3,4])");

  testNationExpr(
      "n_nationkey not in (2,3,4)", "not(IN_ARRAY(n_nationkey, [2,3,4]))");
  testNationExpr(
      "n_nationkey NOT IN (2,3,4)", "not(IN_ARRAY(n_nationkey, [2,3,4]))");

  // Integer literals widen to the widest of them.
  testNationExpr(
      "n_nationkey in (2, 3000000000)",
      "IN_ARRAY(n_nationkey, [2,3000000000])");

  // A NULL takes the type of the other literals.
  testNationExpr("n_nationkey in (2, null)", "IN_ARRAY(n_nationkey, [2,null])");

  // Rows of literals, field by field.
  testNationExpr(
      "(n_nationkey, n_regionkey) in ((1, 2), (3, null))",
      "IN_ARRAY(ROW_CONSTRUCTOR(n_nationkey, n_regionkey), [[1,2],[3,null]])");

  // A single value, or any non-literal value, keeps IN with one input per
  // value.
  testNationExpr("n_nationkey in (2)", "IN(n_nationkey, 2)");
  testNationExpr(
      "1 in (n_nationkey, n_regionkey)", "IN(1, n_nationkey, n_regionkey)");
  testNationExpr(
      "n_nationkey in (2, n_regionkey + 1)",
      "IN(n_nationkey, 2, plus(n_regionkey, 1))");

  // Coercion converts the values when it leaves them unchanged: integer
  // widening, NULLs, and rows of those.
  testNationExpr("n_nationkey in (1, 2, 3)", "IN_ARRAY(n_nationkey, [1,2,3])");

  // Any other conversion keeps IN with one input per value, each cast.
  testNationExpr(
      "cast(n_nationkey as double) in (1, 2)",
      "IN(CAST(n_nationkey AS DOUBLE), 1, 2)");

  // Subquery IN in WHERE clause produces a filter with IN(column, subquery).
  testSelect(
      "SELECT * FROM nation WHERE n_regionkey IN (SELECT r_regionkey FROM region WHERE r_name like 'A%')",
      matchScan()
          .filter(R"("in"(n_regionkey, any_subquery()))")
          .project()
          .output());

  // Subquery IN in SELECT clause produces a project with IN(column, subquery).
  testSelect(
      "SELECT n_regionkey IN (SELECT r_regionkey FROM region WHERE r_name like 'A%') FROM nation",
      matchScan().project({R"("in"(n_regionkey, any_subquery()))"}).output());
}

TEST_F(ExpressionParserTest, quantifiedComparison) {
  // '= ANY' and '= SOME' mean IN; '<> ALL' means NOT IN.
  testSelect(
      "SELECT * FROM nation WHERE n_regionkey = ANY (SELECT r_regionkey FROM region)",
      matchScan()
          .filter(R"("in"(n_regionkey, any_subquery()))")
          .project()
          .output());
  testSelect(
      "SELECT * FROM nation WHERE n_regionkey = SOME (SELECT r_regionkey FROM region)",
      matchScan()
          .filter(R"("in"(n_regionkey, any_subquery()))")
          .project()
          .output());
  testSelect(
      "SELECT * FROM nation WHERE n_regionkey <> ALL (SELECT r_regionkey FROM region)",
      matchScan()
          .filter(R"(not("in"(n_regionkey, any_subquery())))")
          .project()
          .output());

  // The remaining operator and quantifier combinations have no lowering.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseSelect(
          "SELECT * FROM nation "
          "WHERE n_regionkey > ALL (SELECT r_regionkey FROM region)"),
      "Quantified comparison is not supported: > ALL");
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseSelect(
          "SELECT * FROM nation "
          "WHERE n_regionkey <= ANY (SELECT r_regionkey FROM region)"),
      "Quantified comparison is not supported: <= ANY");
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseSelect(
          "SELECT * FROM nation "
          "WHERE n_regionkey = ALL (SELECT r_regionkey FROM region)"),
      "Quantified comparison is not supported: = ALL");
}

TEST_F(ExpressionParserTest, notLike) {
  // NOT LIKE translates to not(like(x, pattern)).
  testNationExpr("n_name NOT LIKE 'A%'", "not(like(n_name, A%))");
}

TEST_F(ExpressionParserTest, likeEscape) {
  // LIKE with ESCAPE translates to a 3-argument like() call.
  testNationExpr("n_name LIKE 'A%' ESCAPE '#'", "like(n_name, A%, #)");
  testNationExpr("n_name NOT LIKE 'A%' ESCAPE '#'", "not(like(n_name, A%, #))");
}

TEST_F(ExpressionParserTest, coalesce) {
  testNationExpr("coalesce(n_name, 'foo')", "COALESCE(n_name, foo)");
  testNationExpr("COALESCE(n_name, 'foo')", "COALESCE(n_name, foo)");

  // Coercions.
  testNationExpr("coalesce(n_regionkey, 1)", "COALESCE(n_regionkey, 1)");
}

TEST_F(ExpressionParserTest, concat) {
  // || translates to concat().
  testNationExpr("n_name || n_comment", "concat(n_name, n_comment)");
}

TEST_F(ExpressionParserTest, position) {
  // POSITION(x IN y) translates to strpos(y, x).
  testNationExpr("POSITION('A' IN n_name)", "strpos(n_name, A)");
  testNationExpr("POSITION(n_comment IN n_name)", "strpos(n_name, n_comment)");
}

TEST_F(ExpressionParserTest, substringFrom) {
  // SUBSTRING(x FROM y FOR z) translates to substr(x, y, z).
  testNationExpr("SUBSTRING(n_name FROM 1)", "substr(n_name, 1)");
  testNationExpr("SUBSTRING(n_name FROM 2 FOR 3)", "substr(n_name, 2, 3)");
}

TEST_F(ExpressionParserTest, random) {
  // random() is an alias for rand().
  testNationExpr("random()", "rand()");
  testNationExpr("RANDOM()", "rand()");
  testNationExpr("random(10)", "rand(10)");
}

TEST_F(ExpressionParserTest, subscript) {
  testNationExpr(
      "array[n_nationkey, 2, 3][1]",
      "subscript(array_constructor(n_nationkey, 2, 3), 1)");
  testNationExpr(
      "row(n_nationkey, 2)[2]",
      "DEREFERENCE(ROW_CONSTRUCTOR(n_nationkey, 2), 1)");

  VELOX_ASSERT_THROW(
      parseExpr("row(1, 2)['a']"),
      "ROW subscript index must be an integer constant: a");
  VELOX_ASSERT_THROW(
      parseExpr("row(1, 2)[rand()]"),
      "ROW subscript index must be an integer constant: rand()");
}

TEST_F(ExpressionParserTest, unsupportedIdentifiers) {
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr("`a`"),
      "Backquoted identifiers are not supported. Use double quotes to quote "
      "identifiers.");
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseExpr("1a"),
      "Identifiers must not start with a digit. Surround the identifier with "
      "double quotes.");
}

TEST_F(ExpressionParserTest, dereference) {
  // Named field dereference.
  testNationExpr(
      "cast(row(n_nationkey, 2) as row(a int, b int)).a",
      "DEREFERENCE(CAST(ROW_CONSTRUCTOR(n_nationkey, 2) AS ROW<a:INTEGER,b:INTEGER>), a)");

  // Legacy field name dereference.
  for (const auto& [field, index] : std::vector<std::pair<std::string, int>>{
           {"field0", 0}, {"field000", 0}, {"field1", 1}, {"field01", 1}}) {
    testNationExpr(
        fmt::format("row(n_nationkey, 2).{}", field),
        fmt::format("DEREFERENCE(ROW_CONSTRUCTOR(n_nationkey, 2), {})", index));
  }

  VELOX_ASSERT_THROW(
      parseExpr("row(1, 2).field2"), "Invalid legacy field name: field2");

  VELOX_ASSERT_THROW(
      parseExpr("cast(row(1, 2) as row(a int, b int)).c"),
      "Cannot resolve field: c");

  VELOX_ASSERT_THROW(
      parseExpr("array[1].a"),
      "Cannot access a field of a non-ROW type: 'a' ARRAY<INTEGER>");

  VELOX_ASSERT_THROW(
      parseExpr("cast(row(1, 2) as row(a int, b int)).field0"),
      "Cannot access named field using legacy field name: field0 vs. a");

  auto expr = parseExpr(
      R"(cast(json_parse('{"foo": 1, "bar": 2}') as row(foo bigint, "BAR" int)).BAR)");
  VELOX_EXPECT_EQ_TYPES(expr->type(), INTEGER());
}

// A remote inference function resolves to the return type its signature
// declares.
TEST_F(ExpressionParserTest, inferenceFunction) {
  exec::rpc::AsyncRPCFunctionRegistry::registerFunction(
      "test_inference",
      []() -> std::shared_ptr<exec::rpc::AsyncRPCFunction> { return nullptr; },
      {exec::FunctionSignatureBuilder()
           .returnType("array(real)")
           .argumentType("varchar")
           .build(),
       exec::FunctionSignatureBuilder()
           .returnType("array(real)")
           .argumentType("bigint")
           .build(),
       exec::FunctionSignatureBuilder()
           .returnType("array(real)")
           .argumentType("varchar")
           .argumentType("varchar")
           .argumentType("varchar")
           .build()});
  SCOPE_EXIT {
    exec::rpc::AsyncRPCFunctionRegistry::testingClear();
  };

  testSelect(
      "SELECT test_inference(n_name) AS embedding FROM nation",
      matchScan()
          .project({"test_inference(n_name)"})
          .output(ROW("embedding", ARRAY(REAL()))));

  // An argument that needs widening resolves against the bigint overload and
  // carries the cast the coercion asks for.
  testSelect(
      "SELECT test_inference(CAST(n_nationkey AS INTEGER)) FROM nation",
      matchScan()
          .project(
              {"test_inference(CAST(CAST(n_nationkey AS INTEGER) AS BIGINT))"})
          .output());

  testSelect(
      "SELECT test_inference('a', 'b', 'c') AS e3 FROM nation",
      matchScan().project({"test_inference('a', 'b', 'c')"}).output());

  // A constant argument resolves like any other; the call is not folded.
  testSelect(
      "SELECT test_inference('hello') AS embedding FROM nation",
      matchScan()
          .project({"test_inference('hello')"})
          .output(ROW("embedding", ARRAY(REAL()))));

  VELOX_ASSERT_THROW(
      parseSelect("SELECT test_inference(n_comment, n_name) FROM nation"),
      "Inference function signature is not supported: test_inference(VARCHAR, VARCHAR).");

  VELOX_ASSERT_THROW(
      parseSelect("SELECT not_registered(n_name) FROM nation"),
      "Scalar function doesn't exist: not_registered.");
}

TEST_F(ExpressionParserTest, methodCall) {
  // Basic method call: expr.func() desugars to func(expr).
  testNationExpr("n_name.upper()", "upper(n_name)");

  // Method call with arguments: expr.func(args) desugars to func(expr, args).
  testNationExpr("n_name.substr(1, 3)", "substr(n_name, 1, 3)");

  // Multi-level chaining: a.f().g() desugars to g(f(a)).
  testNationExpr("n_name.trim().upper()", "upper(trim(n_name))");

  // Chaining on parenthesized expression.
  testNationExpr(
      "(n_nationkey + n_regionkey).abs()",
      "abs(plus(n_nationkey, n_regionkey))");

  // Chaining on function call result.
  testNationExpr("upper(n_name).substr(1, 3)", "substr(upper(n_name), 1, 3)");

  // Dereference without parentheses still works as struct field access.
  testNationExpr(
      "cast(row(n_nationkey, 2) as row(a int, b int)).a",
      "DEREFERENCE(CAST(ROW_CONSTRUCTOR(n_nationkey, 2) AS ROW<a:INTEGER,b:INTEGER>), a)");
}

TEST_F(ExpressionParserTest, methodCallNoFriendlySql) {
  // Method call syntax is rejected when Friendly SQL is disabled.
  VELOX_ASSERT_THROW(
      parseStrictExpr("'hello'.upper()"),
      "Method-call syntax requires Friendly SQL mode");
}

// A later SELECT item that names a lateral column alias reads the aliased
// item's column. A computed item is projected below the items that read it,
// so it is evaluated once.
TEST_F(ExpressionParserTest, lateralColumnAlias) {
  // The nation columns followed by 'columns'.
  auto withNation = [](std::vector<std::string> columns) {
    std::vector<std::string> all{
        "n_nationkey", "n_name", "n_regionkey", "n_comment", "\"$row_id\""};
    all.insert(all.end(), columns.begin(), columns.end());
    return all;
  };

  testSelect(
      "SELECT n_regionkey + 1 AS j, j + 2 AS k FROM nation",
      matchScan()
          .project(withNation({"n_regionkey + 1 as j"}))
          .project({"j", "j + 2 as k"})
          .output({"j", "k"}));

  // Each alias references the previous one. A column needs no projection of
  // its own.
  testSelect(
      "SELECT n_regionkey AS x, x + 1 AS y, y * 2 AS z FROM nation",
      matchScan()
          .project(withNation({"n_regionkey + 1 as y"}))
          .project({"n_regionkey as x", "y", "y * 2 as z"})
          .output({"x", "y", "z"}));

  testSelect(
      "SELECT upper(n_name) AS u, u.substr(1, 3) AS s FROM nation",
      matchScan()
          .project(withNation({"upper(n_name) as u"}))
          .project({"u", "substr(u, 1, 3) as s"})
          .output({"u", "s"}));

  testSelect(
      "SELECT random() AS r, r + 1 AS s FROM nation",
      matchScan()
          .project(withNation({"rand() as r"}))
          .project({"r", "r + 1.0 as s"})
          .output({"r", "s"}));

  // A lambda body reads the aliased item's column too.
  testSelect(
      "SELECT random() AS r, transform(array[n_nationkey], x -> x + r) AS t "
      "FROM nation",
      matchScan()
          .project(withNation({"rand() as r"}))
          .project(
              {"r",
               "transform(array_constructor(n_nationkey), x -> cast(x as double) + r) as t"})
          .output({"r", "t"}));

  // The window function and k read j's column; j is computed once.
  testSelect(
      "SELECT n_regionkey + 1 AS j, j + row_number() OVER (ORDER BY j) AS k "
      "FROM nation",
      matchScan()
          .project(withNation({"n_regionkey + 1 as j"}))
          .project(withNation({"j", "row_number() OVER (ORDER BY j) as rn"}))
          .project({"j", "j + rn as k"})
          .output({"j", "k"}));
}

TEST_F(ExpressionParserTest, lateralColumnAliasErrors) {
  // Forward reference: j is used before it's defined.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT j + 2 AS k, n_regionkey + 1 AS j FROM nation"),
      "Cannot resolve column: j");

  // Self-reference: j is not yet in the alias map when the expression is
  // evaluated, so it resolves as a (non-existent) column reference.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT j + 1 AS j FROM nation"), "Cannot resolve column: j");

  // Lateral column aliases are not available when Friendly SQL is disabled.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseStrictSql("SELECT n_regionkey + 1 AS j, j + 2 AS k FROM nation"),
      "Cannot resolve column: j");
}

TEST_F(ExpressionParserTest, unresolvedColumn) {
  // The error names the column and the columns in scope.
  auto verify = [&](std::string_view sql, const std::string& message) {
    EXPECT_THAT(
        [&]() { parseSql(sql); },
        testing::Throws<PrestoSqlError>(
            testing::Property(&PrestoSqlError::message, testing::Eq(message))));
  };

  verify(
      "SELECT a FROM nation",
      "Cannot resolve column: a. Columns in scope: n_nationkey, n_name, n_regionkey, n_comment");

  // Hidden columns are left out, as SELECT * leaves them out.
  connector_->addTable(
      "t", ROW({"x", "y"}, INTEGER()), ROW({"$path"}, VARCHAR()));
  verify("SELECT a FROM t", "Cannot resolve column: a. Columns in scope: x, y");

  // A name on both sides of a join is listed with its alias.
  verify(
      "SELECT a FROM region x JOIN region y ON x.r_regionkey = y.r_regionkey",
      "Cannot resolve column: a. Columns in scope: x.r_regionkey, x.r_name, x.r_comment, y.r_regionkey, y.r_name, y.r_comment");

  // A subquery lists the columns of the enclosing query after its own.
  verify(
      "SELECT (SELECT max(a) FROM region) FROM nation",
      "Cannot resolve column: a. Columns in scope: r_regionkey, r_name, r_comment, n_nationkey, n_name, n_regionkey, n_comment");

  // A subquery's column hides the enclosing query's column of the same name.
  verify(
      "SELECT (SELECT max(a) FROM nation) FROM nation",
      "Cannot resolve column: a. Columns in scope: n_nationkey, n_name, n_regionkey, n_comment");

  // A name ambiguous in a subquery hides the enclosing query's column of that
  // name, which is listed with its alias.
  verify(
      "SELECT (SELECT max(a) FROM region x JOIN region y ON x.r_regionkey = y.r_regionkey) FROM region",
      "Cannot resolve column: a. Columns in scope: x.r_regionkey, x.r_name, x.r_comment, y.r_regionkey, y.r_name, y.r_comment, region.r_regionkey, region.r_name, region.r_comment");
}

TEST_F(ExpressionParserTest, unresolvedOperandOrder) {
  // When several operands fail to resolve, the error names the leftmost one, as
  // Presto Java does.
  for (const auto* expression :
       {"a = b",
        "a + b",
        "a BETWEEN b AND c",
        "n_nationkey BETWEEN a AND b",
        "a = ANY (SELECT b FROM region)",
        "a = SOME (SELECT b FROM region)",
        "a <> ALL (SELECT b FROM region)",
        "a[b]"}) {
    SCOPED_TRACE(expression);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(fmt::format("SELECT {} FROM nation", expression)),
        "Cannot resolve column: a");
  }
}

TEST_F(ExpressionParserTest, lateralColumnAliasNotVisibleInSubquery) {
  // A lateral column alias belongs to its own SELECT block, so it must not be
  // visible inside a subquery. Here the outer alias `r_regionkey` collides with
  // region.r_regionkey; the subquery's bare `r_regionkey` must bind to
  // region.r_regionkey.
  auto subqueryMatcher =
      matchScan("region").aggregate({}, {"max(r_regionkey)"}).build();

  testSelect(
      "SELECT n_regionkey AS r_regionkey, "
      "       (SELECT max(r_regionkey) FROM region) "
      "FROM nation",
      matchScan("nation")
          .project([&](const lp::LogicalPlanNodePtr& node) {
            auto& project = *node->as<lp::ProjectNode>();
            ASSERT_EQ(2, project.expressions().size());

            const auto& subqueryExpr = project.expressionAt(1);
            ASSERT_EQ(lp::ExprKind::kSubquery, subqueryExpr->kind());

            const auto& subquery =
                subqueryExpr->as<lp::SubqueryExpr>()->subquery();
            ASSERT_TRUE(subqueryMatcher->match(subquery))
                << subquery->toString();
          })
          .output());
}

// A column of an enclosing query outranks a lateral column alias, as a column
// of the subquery's own FROM does.
TEST_F(ExpressionParserTest, lateralAliasPriority) {
  auto plan = parseSelect(
      "SELECT (SELECT y FROM "
      "  (SELECT r_regionkey * 10 AS n_regionkey, n_regionkey AS y "
      "   FROM region)) "
      "FROM nation");

  // Finds the derived relation's projection: the one producing 2 columns.
  std::function<const lp::ProjectNode*(const lp::LogicalPlanNode&)> find =
      [&](const lp::LogicalPlanNode& node) -> const lp::ProjectNode* {
    if (node.is(lp::NodeKind::kProject) &&
        node.as<lp::ProjectNode>()->expressions().size() == 2) {
      return node.as<lp::ProjectNode>();
    }
    for (const auto& input : node.inputs()) {
      if (auto* found = find(*input)) {
        return found;
      }
    }
    if (node.is(lp::NodeKind::kProject)) {
      for (const auto& expr : node.as<lp::ProjectNode>()->expressions()) {
        if (expr->kind() == lp::ExprKind::kSubquery) {
          if (auto* found = find(*expr->as<lp::SubqueryExpr>()->subquery())) {
            return found;
          }
        }
      }
    }
    return nullptr;
  };

  // 'y' reads the enclosing query's column: a column the projection's input
  // does not have.
  const auto* project = find(*plan);
  ASSERT_NE(project, nullptr);
  const auto& y = project->expressionAt(1);
  ASSERT_TRUE(y->isInputReference()) << y->toString();
  EXPECT_FALSE(project->onlyInput()->outputType()->containsChild(
      y->as<lp::InputReferenceExpr>()->name()));
}

TEST_F(ExpressionParserTest, row) {
  testNationExpr(
      "row(n_regionkey, n_name)", "ROW_CONSTRUCTOR(n_regionkey, n_name)");
}

TEST_F(ExpressionParserTest, namedRow) {
  // Named ROW constructor with literals.
  auto expr = parseExpr("row(1 as x, 'hello' as y)");
  VELOX_EXPECT_EQ_TYPES(expr->type(), ROW({"x", "y"}, {INTEGER(), VARCHAR()}));

  // Single field.
  expr = parseExpr("row(42 as answer)");
  VELOX_EXPECT_EQ_TYPES(expr->type(), ROW({"answer"}, {INTEGER()}));
}

TEST_F(ExpressionParserTest, namedRowNoFriendlySql) {
  // Named ROW constructor is rejected when Friendly SQL is disabled.
  VELOX_ASSERT_THROW(
      parseStrictExpr("row(1 as x, 'hello' as y)"),
      "Named ROW constructor requires Friendly SQL mode");
}

TEST_F(ExpressionParserTest, namedRowDereference) {
  // Field access on named ROW.
  auto expr = parseExpr("row(1 as x, 2 as y).x");
  VELOX_EXPECT_EQ_TYPES(expr->type(), INTEGER());

  expr = parseExpr("row(1 as x, 'hello' as y).y");
  VELOX_EXPECT_EQ_TYPES(expr->type(), VARCHAR());
}

TEST_F(ExpressionParserTest, windowFunction) {
  // row_number() with ORDER BY: SQL standard default frame when ORDER BY is
  // present without explicit frame is RANGE UNBOUNDED PRECEDING to CURRENT ROW.
  testNationExpr(
      "row_number() OVER (ORDER BY n_nationkey)",
      "row_number() OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");

  // row_number() with PARTITION BY and ORDER BY: same default applies.
  testNationExpr(
      "row_number() OVER (PARTITION BY n_regionkey ORDER BY n_nationkey)",
      "row_number() OVER (PARTITION BY n_regionkey ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");

  // Aggregate function as window function without ORDER BY: default frame is
  // entire partition (UNBOUNDED PRECEDING to UNBOUNDED FOLLOWING).
  testNationExpr(
      "sum(n_nationkey) OVER (PARTITION BY n_regionkey)",
      "sum(n_nationkey) OVER (PARTITION BY n_regionkey RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)");

  // ORDER BY DESC NULLS FIRST with default frame.
  testNationExpr(
      "row_number() OVER (ORDER BY n_nationkey DESC NULLS FIRST)",
      "row_number() OVER (ORDER BY n_nationkey DESC NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");

  // Explicit ROWS frame is preserved.
  testNationExpr(
      "sum(n_nationkey) OVER (ORDER BY n_nationkey ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
      "sum(n_nationkey) OVER (ORDER BY n_nationkey ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");

  // ROWS frame with bounded preceding and following.
  testNationExpr(
      "sum(n_nationkey) OVER (ORDER BY n_nationkey ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)",
      "sum(n_nationkey) OVER (ORDER BY n_nationkey ASC NULLS LAST ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)");

  // RANGE frame.
  testNationExpr(
      "sum(n_nationkey) OVER (ORDER BY n_nationkey RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)",
      "sum(n_nationkey) OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)");

  // Multiple window functions in SELECT: first has ORDER BY (default to CURRENT
  // ROW), second has no ORDER BY (default to UNBOUNDED FOLLOWING).
  testSelect(
      "SELECT row_number() OVER (ORDER BY n_nationkey), sum(n_nationkey) OVER (PARTITION BY n_regionkey) FROM nation",
      matchScan()
          .project({
              "row_number() OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
              "sum(n_nationkey) OVER (PARTITION BY n_regionkey RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
          })
          .output());

  // Mix of scalar and window functions.
  testSelect(
      "SELECT n_name, length(n_name), row_number() OVER (ORDER BY n_nationkey) FROM nation",
      matchScan()
          .project({
              "n_name",
              "length(n_name)",
              "row_number() OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
          })
          .output());

  // Window function with alias.
  testSelect(
      "SELECT row_number() OVER (ORDER BY n_nationkey) AS row_num FROM nation",
      matchScan()
          .project({
              "row_number() OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
          })
          .output());

  // Pure window function with coercion: ntile expects BIGINT, integer literal
  // 1 is INTEGER.
  testNationExpr(
      "ntile(1) OVER (ORDER BY n_nationkey)",
      "ntile(1) OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");

  // Aggregate as window function with coercion: corr is registered for both
  // (real, real) and (double, double); columns are BIGINT. Presto's coercer
  // makes BIGINT -> REAL cheaper than BIGINT -> DOUBLE, so corr(real, real)
  // wins.
  testNationExpr(
      "corr(n_nationkey, n_regionkey) OVER (ORDER BY n_nationkey)",
      "corr(CAST(n_nationkey AS REAL), CAST(n_regionkey AS REAL)) OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)");
}

TEST_F(ExpressionParserTest, namedWindowResolution) {
  testSelect(
      "SELECT row_number() OVER W FROM nation "
      "WINDOW w AS (PARTITION BY n_regionkey ORDER BY n_nationkey)",
      matchScan()
          .project({
              "row_number() OVER (PARTITION BY n_regionkey ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
          })
          .output());

  testSelect(
      "SELECT sum(n_nationkey) OVER w FROM nation "
      "WINDOW w AS (ORDER BY n_nationkey "
      "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
      matchScan()
          .project({
              "sum(n_nationkey) OVER (ORDER BY n_nationkey ASC NULLS LAST ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
          })
          .output());

  testSelect(
      "SELECT sum(n_nationkey) OVER (w "
      "RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM nation "
      "WINDOW w AS (ORDER BY n_nationkey)",
      matchScan()
          .project({
              "sum(n_nationkey) OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN minus(n_nationkey, 1) PRECEDING AND CURRENT ROW)",
          })
          .output());
}

TEST_F(ExpressionParserTest, namedWindowNames) {
  auto verifyError = [&](std::string_view sql, std::string_view error) {
    SCOPED_TRACE(sql);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(parseSelect(sql), error);
  };

  verifyError(
      "SELECT row_number() OVER w FROM nation WINDOW w AS (), W AS ()",
      "WINDOW name is specified more than once: W");
  verifyError(
      "SELECT row_number() OVER w FROM nation",
      "Cannot resolve WINDOW name: w");
  verifyError(
      "SELECT row_number() OVER w2 FROM nation "
      "WINDOW w2 AS (w1), w1 AS ()",
      "Cannot resolve WINDOW name: w1");
  verifyError(
      "SELECT (SELECT row_number() OVER w) FROM nation WINDOW w AS ()",
      "Cannot resolve WINDOW name: w");
}

TEST_F(ExpressionParserTest, namedWindowInheritance) {
  auto verifyError = [&](std::string_view sql, std::string_view error) {
    SCOPED_TRACE(sql);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(parseSelect(sql), error);
  };

  verifyError(
      "SELECT row_number() OVER (w PARTITION BY n_nationkey) FROM nation "
      "WINDOW w AS (PARTITION BY n_regionkey)",
      "Cannot specify PARTITION BY after referencing WINDOW: w");
  verifyError(
      "SELECT row_number() OVER (w ORDER BY n_regionkey) FROM nation "
      "WINDOW w AS (ORDER BY n_nationkey)",
      "Cannot specify ORDER BY after referencing WINDOW with ORDER BY: w");
  verifyError(
      "SELECT row_number() OVER w2 FROM nation "
      "WINDOW w1 AS (ROWS CURRENT ROW), w2 AS (w1)",
      "Cannot reference WINDOW with a frame: w1");
  verifyError(
      "SELECT row_number() OVER (w) FROM nation "
      "WINDOW w AS (ROWS CURRENT ROW)",
      "Cannot reference WINDOW with a frame: w");
}

TEST_F(ExpressionParserTest, unusedNamedWindow) {
  testSelect(
      "SELECT 1 FROM nation WINDOW unused AS (ORDER BY sum(n_nationkey))",
      matchScan().aggregate({}, {"sum(n_nationkey)"}).project({"1"}).output());

  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT * FROM nation "
          "WINDOW unused AS (ORDER BY sum(n_nationkey))"),
      "Cannot resolve column: n_nationkey");
  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT COLUMNS('n_.*') FROM nation "
          "WINDOW unused AS (ORDER BY sum(n_nationkey))"),
      "Cannot resolve column: n_nationkey");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT max(n_name) FROM nation GROUP BY n_regionkey "
          "WINDOW unused AS (PARTITION BY n_nationkey)"),
      "Column must be an aggregate expression or appear in GROUP BY clause: n_nationkey");

  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseSelect(
          "SELECT n_nationkey FROM nation "
          "WINDOW unused AS (GROUPS CURRENT ROW)"),
      "GROUPS frame type is not supported yet");
}

TEST_F(ExpressionParserTest, lambda) {
  ASSERT_NO_THROW(parseExpr("filter(array[1,2,3], x -> x > 1)"));
  ASSERT_NO_THROW(parseExpr("FILTER(array[1,2,3], x -> x > 1)"));

  ASSERT_NO_THROW(parseExpr("filter(array[], x -> true)"));

  ASSERT_NO_THROW(parseExpr("reduce(array[], map(), (s, x) -> s, s -> 123)"));

  ASSERT_NO_THROW(parseExpr(
      "reduce(array[], map(), (s, x) -> map(array[1], array[2]), s -> 123)"));

  // array_sort w/ comparator.
  ASSERT_NO_THROW(parseExpr(
      "array_sort(array[3, 1, 2], (x, y) -> IF(x < y, -1, IF(x > y, 1, 0)))"));

  // Mixed-case lambda parameter names.
  ASSERT_NO_THROW(
      parseExpr("reduce(array[1,2,3], 0, (x, fooBar) -> x + fooBar, s -> s)"));
}

// A lambda parameter shadows a column or a table alias of the same name inside
// the lambda body.
TEST_F(ExpressionParserTest, lambdaShadowing) {
  // The bare name reads the parameter; a qualified reference still reads the
  // column.
  testSelect(
      "SELECT transform(array[n_nationkey], "
      "  n_regionkey -> n_regionkey + nation.n_regionkey) AS t "
      "FROM nation",
      matchScan()
          .project({"transform(array_constructor(n_nationkey), "
                    "x -> x + n_regionkey) AS t"})
          .output({"t"}));

  // 'x.a' reads the field 'a' of the parameter 'x' (a ROW), not the column 'a'
  // of the table aliased 'x'.
  connector_->addTable(
      "t",
      ROW({
          {"a", ARRAY(BIGINT())},
          {"b", ARRAY(ROW("a", ARRAY(BIGINT())))},
      }));

  testSelect(
      "SELECT FILTER(x.b, x -> x.a IS NOT NULL) FROM t x GROUP BY x.b",
      matchScan()
          .aggregate({"b"}, {})
          .project({"filter(b, y -> y.a IS NOT NULL)"})
          .output());
}

// The left operand and every row in an IN list are coerced to one common row
// type, even when a different side of the comparison widens per field.
TEST_F(ExpressionParserTest, rowInListCoercion) {
  auto expr = parseExpr(
      "(integer '1', integer '2') IN ((bigint '3', tinyint '4'), (1, 2))");

  ASSERT_EQ(expr->as<lp::SpecialFormExpr>()->form(), lp::SpecialForm::kIn);

  const auto expectedType = ROW({BIGINT(), INTEGER()});
  for (const auto& input : expr->inputs()) {
    SCOPED_TRACE(input->toString());
    VELOX_EXPECT_EQ_TYPES(input->type(), expectedType);
  }

  VELOX_ASSERT_THROW(
      parseExpr("(integer '1', integer '2') IN ((varchar 'x', 2))"),
      "All inputs to IN must be coercible to a single type");
}

// Presto allows BIGINT -> REAL coercion: real / bigint returns REAL.
TEST_F(ExpressionParserTest, bigintToRealCoercion) {
  VELOX_EXPECT_EQ_TYPES(parseExpr("real '1' / bigint '2'")->type(), REAL());
}

// Integer operands preserve DECIMAL arithmetic through their DECIMAL coercion
// targets.
TEST_F(ExpressionParserTest, integerToDecimal) {
  const auto division =
      parseExpr("CAST(n_name AS DECIMAL(38, 8)) / 100 FROM nation");
  VELOX_EXPECT_EQ_TYPES(division->inputAt(1)->type(), DECIMAL(10, 0));
  VELOX_EXPECT_EQ_TYPES(division->type(), DECIMAL(38, 8));

  struct TestCase {
    std::string_view integerLiteral;
    TypePtr coercionType;
    TypePtr resultType;
  };

  const std::vector<TestCase> testCases{
      {"TINYINT '1'", DECIMAL(3, 0), DECIMAL(11, 2)},
      {"SMALLINT '1'", DECIMAL(5, 0), DECIMAL(11, 2)},
      {"INTEGER '1'", DECIMAL(10, 0), DECIMAL(13, 2)},
      {"BIGINT '1'", DECIMAL(19, 0), DECIMAL(22, 2)},
  };

  for (const auto& testCase : testCases) {
    SCOPED_TRACE(testCase.integerLiteral);
    const auto expr = parseExpr(
        fmt::format(
            "CAST(n_nationkey AS DECIMAL(10, 2)) + {} FROM nation",
            testCase.integerLiteral));
    VELOX_EXPECT_EQ_TYPES(expr->inputAt(1)->type(), testCase.coercionType);
    VELOX_EXPECT_EQ_TYPES(expr->type(), testCase.resultType);
  }
}

// Operands sharing DECIMAL parameters widen to one common DECIMAL type.
TEST_F(ExpressionParserTest, sharedDecimalCoercion) {
  const auto between = parseExpr(
      "CAST(n_nationkey AS DECIMAL(10, 2)) BETWEEN 1 AND 2 FROM nation");
  ASSERT_EQ(between->inputs().size(), 3);
  for (const auto& input : between->inputs()) {
    VELOX_EXPECT_EQ_TYPES(input->type(), DECIMAL(12, 2));
  }
}

// An UNKNOWN operand uses DECIMAL(1, 0) in decimal arithmetic.
TEST_F(ExpressionParserTest, unknownToDecimal) {
  const auto withNull =
      parseExpr("CAST(n_nationkey AS DECIMAL(10, 2)) + NULL FROM nation");
  VELOX_EXPECT_EQ_TYPES(withNull->inputAt(1)->type(), DECIMAL(1, 0));
  VELOX_EXPECT_EQ_TYPES(withNull->type(), DECIMAL(11, 2));
}

// SQL identifiers are case-insensitive: a table resolves when named with any
// case, and so does a column declared with mixed case in the table schema.
TEST_F(ExpressionParserTest, mixedCaseColumnName) {
  connector_->addTable("t", ROW({"orderingId"}, {BIGINT()}));

  ASSERT_NO_THROW(
      testSelect("SELECT orderingId FROM t", matchScan().project().output()));
  ASSERT_NO_THROW(
      testSelect("SELECT orderingid FROM t", matchScan().project().output()));
  ASSERT_NO_THROW(
      testSelect("SELECT ORDERINGID FROM T", matchScan().project().output()));
}

TEST_F(ExpressionParserTest, nestingDepthCapped) {
  auto chain =
      [](std::string_view head, std::string_view unit, uint32_t repetitions) {
        std::string sql{head};
        for (uint32_t i = 0; i < repetitions; ++i) {
          sql += unit;
        }
        return sql;
      };

  // A shallow expression parses.
  EXPECT_NE(nullptr, parseExpr(chain("1", " + 0", 8)));

  // Parentheses cost several grammar rules per term.
  std::string parens = "0 = 0";
  for (uint32_t i = 1; i < 150; ++i) {
    parens = fmt::format("{} = 0 OR ({})", i, parens);
  }
  EXPECT_NE(nullptr, parseExpr(parens));

  // Nesting past the cap fails cleanly, regardless of construct kind.
  const uint32_t past = ParserOptions::kMaxExpressionDepthDefault + 1;
  auto expectRejected = [&](std::string_view head, std::string_view unit) {
    SCOPED_TRACE(head);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseExpr(chain(head, unit, past)),
        "Expression exceeds maximum nesting depth");
  };
  expectRejected("1", " + 0");
  expectRejected("'a'", " || 'a'");
  expectRejected("x", "[1]");

  // UNION nests at the statement level, so it goes through parseSql.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(chain("SELECT 1", " UNION ALL SELECT 1", past)),
      "Expression exceeds maximum nesting depth");
}

// A same-operator chain past the depth cap flattens into one n-ary call.
TEST_F(ExpressionParserTest, deepChainFlattens) {
  const uint32_t numTerms = ParserOptions::kMaxExpressionDepthDefault + 1;
  auto test = [&](std::string_view op, lp::SpecialForm form) {
    SCOPED_TRACE(op);
    std::string sql = "1 = 0";
    for (uint32_t i = 1; i < numTerms; ++i) {
      sql += fmt::format(" {} 1 = {}", op, i);
    }
    auto expr = parseExpr(sql);
    ASSERT_TRUE(expr->isSpecialForm());
    auto* special = expr->as<lp::SpecialFormExpr>();
    EXPECT_EQ(special->form(), form);
    EXPECT_EQ(special->inputs().size(), numTerms);
  };
  test("OR", lp::SpecialForm::kOr);
  test("AND", lp::SpecialForm::kAnd);
}

// Operands keep source order after flattening.
TEST_F(ExpressionParserTest, flattenPreservesOperandOrder) {
  ASSERT_TRUE(match(
      parseExpr(
          "n_nationkey = n_regionkey OR n_nationkey < n_regionkey OR n_nationkey > n_regionkey FROM nation"),
      R"("or"(n_nationkey = n_regionkey, n_nationkey < n_regionkey, n_nationkey > n_regionkey))"));
}

// Operators of different kinds are not merged; the AND stays nested in the OR.
TEST_F(ExpressionParserTest, mixedOperatorsNotFlattened) {
  ASSERT_TRUE(match(
      parseExpr(
          "n_nationkey = n_regionkey AND n_nationkey < n_regionkey OR n_nationkey > n_regionkey FROM nation"),
      "(n_nationkey = n_regionkey AND n_nationkey < n_regionkey) OR n_nationkey > n_regionkey"));
}

// A parenthesized chain stays grouped; only a plain chain is flattened.
TEST_F(ExpressionParserTest, parenthesizedChainNotFlattened) {
  ASSERT_TRUE(match(
      parseExpr(
          "n_nationkey = n_regionkey OR (n_nationkey < n_regionkey OR n_nationkey > n_regionkey) FROM nation"),
      R"("or"(n_nationkey = n_regionkey, "or"(n_nationkey < n_regionkey, n_nationkey > n_regionkey)))"));
}

// A flattened chain wider than max_expression_width is rejected.
TEST_F(ExpressionParserTest, chainWiderThanCapRejected) {
  // A chain at exactly the cap is accepted and flattens to that many operands.
  auto atCap = parseExpr("1 = 0 OR 1 = 1 OR 1 = 2", /*maxExpressionWidth=*/3);
  ASSERT_TRUE(atCap->isSpecialForm());
  auto* atCapOr = atCap->as<lp::SpecialFormExpr>();
  EXPECT_EQ(atCapOr->form(), lp::SpecialForm::kOr);
  EXPECT_EQ(atCapOr->inputs().size(), 3u);

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr("1 = 0 OR 1 = 1 OR 1 = 2 OR 1 = 3", /*maxExpressionWidth=*/3),
      "Expression exceeds maximum width");
}

// The width cap applies to each flattened node, not just the outermost.
TEST_F(ExpressionParserTest, nestedChainWidthEnforcedPerNode) {
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseExpr(
          "(1 = 0 AND 1 = 1 AND 1 = 2 AND 1 = 3) OR 1 = 4",
          /*maxExpressionWidth=*/3),
      "Expression exceeds maximum width");
}

} // namespace
} // namespace axiom::sql::presto::test
