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

#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/logical_plan/Expr.h"
#include "axiom/logical_plan/ExprApi.h"
#include "axiom/logical_plan/ExprResolver.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "velox/common/serialization/Serializable.h"
#include "velox/type/Type.h"

namespace facebook::axiom::logical_plan {
namespace {

// Returns a resolver with no constant folding, rewrite hook, subqueries, fail
// function, standard function names or SQL-invoked functions.
ExprResolver makeResolver(const velox::TypeCoercer* coercer) {
  return ExprResolver(
      /*constantEvaluator=*/nullptr,
      coercer,
      /*hook=*/nullptr,
      /*planNodeIdGenerator=*/nullptr,
      /*nameAllocator=*/nullptr,
      /*failFunction=*/"",
      /*standardFunctionNames=*/nullptr,
      /*sqlFunctionResolver=*/nullptr);
}

class ExprSerdeTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    velox::Type::registerSerDe();
    Expr::registerSerDe();
    LogicalPlanNode::registerSerDe();
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();
  }

  // Verifies that an expression deserializes to one equal to the original.
  void testRoundTrip(const ExprPtr& expr) {
    auto serialized = expr->serialize();
    auto deserialized =
        velox::ISerializable::deserialize<Expr>(serialized, nullptr);
    ASSERT_NE(deserialized, nullptr);
    EXPECT_EQ(*expr, *deserialized);
  }

  // Resolves an ExprApi expression and verifies round-trip serialization.
  void testRoundTrip(const ExprApi& expr, velox::RowTypePtr schema) {
    testRoundTrip(resolve(expr, schema));
  }

  // Helper to test constant expression serialization.
  void testConstant(velox::TypePtr type, velox::Variant value) {
    testRoundTrip(
        std::make_shared<ConstantExpr>(
            std::move(type),
            std::make_shared<velox::Variant>(std::move(value))));
  }

  // Resolves an ExprApi expression to an Expr using a schema for column types.
  ExprPtr resolve(const ExprApi& expr, velox::RowTypePtr schema) {
    auto resolver = makeResolver(/*coercer=*/nullptr);
    return resolver.resolveScalarTypes(
        expr.expr(),
        [&schema](const std::optional<std::string>&, const std::string& name)
            -> ExprPtr {
          return std::make_shared<InputReferenceExpr>(
              schema->findChild(name), name);
        });
  }

  // Resolves a window ExprApi expression to an Expr using a schema for column
  // types.
  ExprPtr resolveWindow(const ExprApi& expr, velox::RowTypePtr schema) {
    VELOX_CHECK(expr.expr()->is(velox::core::IExpr::Kind::kWindow));
    auto resolver = makeResolver(/*coercer=*/nullptr);
    return resolver.resolveWindowTypes(
        *expr.expr()->as<velox::core::WindowCallExpr>(),
        [&schema](const std::optional<std::string>&, const std::string& name)
            -> ExprPtr {
          return std::make_shared<InputReferenceExpr>(
              schema->findChild(name), name);
        });
  }
};

TEST_F(ExprSerdeTest, constantInteger) {
  testConstant(velox::BIGINT(), velox::Variant(123LL));
}

TEST_F(ExprSerdeTest, constantDouble) {
  testConstant(velox::DOUBLE(), velox::Variant(3.14));
}

TEST_F(ExprSerdeTest, constantString) {
  testConstant(velox::VARCHAR(), velox::Variant("hello world"));
}

TEST_F(ExprSerdeTest, constantBoolean) {
  testConstant(velox::BOOLEAN(), velox::Variant(true));
}

TEST_F(ExprSerdeTest, constantNull) {
  testConstant(velox::BIGINT(), velox::Variant::null(velox::TypeKind::BIGINT));
}

TEST_F(ExprSerdeTest, constantArray) {
  testConstant(
      velox::ARRAY(velox::INTEGER()), velox::Variant::array({1, 2, 3}));
}

TEST_F(ExprSerdeTest, placeholder) {
  testRoundTrip(std::make_shared<PlaceholderExpr>(velox::BIGINT(), 1));
}

TEST_F(ExprSerdeTest, inputReference) {
  auto schema = velox::ROW({{"column_name", velox::BIGINT()}});
  testRoundTrip(Col("column_name"), schema);
}

TEST_F(ExprSerdeTest, callExpr) {
  auto schema = velox::ROW({{"a", velox::BIGINT()}, {"b", velox::BIGINT()}});
  testRoundTrip(Call("plus", Col("a"), Col("b")), schema);
}

TEST_F(ExprSerdeTest, pythonCallExpr) {
  // Pickles are binary, so the code includes bytes that are not UTF-8.
  auto function = std::make_shared<PythonFunction>(PythonFunction{
      .name = "classify",
      .pickledFunction = std::string{"\x80\x05\x00\xff", 4},
      .environmentUri = "file:///usr/bin/python3",
      .pythonVersion = "3.12",
      .deterministic = true,
  });
  testRoundTrip(
      std::make_shared<PythonCallExpr>(
          velox::VARCHAR(),
          function,
          std::make_shared<InputReferenceExpr>(velox::BIGINT(), "a")));
}

TEST_F(ExprSerdeTest, specialFormExpr) {
  auto schema =
      velox::ROW({{"cond", velox::BOOLEAN()}, {"x", velox::BIGINT()}});
  testRoundTrip(Call("if", Col("cond"), Lit(1LL), Lit(2LL)), schema);
  auto inArray = resolve(In(Col("x"), Lit(1LL), Lit(2LL)), schema);
  ASSERT_EQ(inArray->toString(), "IN_ARRAY(x, [1,2])");
  testRoundTrip(inArray);
}

TEST_F(ExprSerdeTest, aggregateExpr) {
  auto schema = velox::ROW({{"x", velox::BIGINT()}});
  auto x = resolve(Col("x"), schema);
  testRoundTrip(
      std::make_shared<AggregateExpr>(
          velox::BIGINT(), "sum", std::vector<ExprPtr>{x}));
}

TEST_F(ExprSerdeTest, aggregateExprWithFilter) {
  auto schema =
      velox::ROW({{"x", velox::BIGINT()}, {"flag", velox::BOOLEAN()}});
  auto x = resolve(Col("x"), schema);
  auto flag = resolve(Col("flag"), schema);
  testRoundTrip(
      std::make_shared<AggregateExpr>(
          velox::BIGINT(),
          "sum",
          std::vector<ExprPtr>{x},
          flag,
          std::vector<SortingField>{},
          false));
}

TEST_F(ExprSerdeTest, aggregateExprDistinct) {
  auto schema = velox::ROW({{"x", velox::BIGINT()}});
  auto x = resolve(Col("x"), schema);
  testRoundTrip(
      std::make_shared<AggregateExpr>(
          velox::BIGINT(),
          "sum",
          std::vector<ExprPtr>{x},
          nullptr,
          std::vector<SortingField>{},
          true));
}

TEST_F(ExprSerdeTest, windowExpr) {
  auto schema =
      velox::ROW({{"x", velox::BIGINT()}, {"category", velox::VARCHAR()}});

  using BoundType = velox::core::WindowCallExpr::BoundType;

  // row_number() with ORDER BY.
  testRoundTrip(resolveWindow(
      Call("row_number").over(WindowSpec().orderBy({SortKey(Col("x"), ASC)})),
      schema));

  // row_number() with PARTITION BY and ORDER BY.
  testRoundTrip(resolveWindow(
      Call("row_number")
          .over(
              WindowSpec()
                  .partitionBy({Col("category")})
                  .orderBy({SortKey(Col("x"), DESC)})),
      schema));

  // sum() with PARTITION BY and ROWS frame with value bounds.
  testRoundTrip(resolveWindow(
      Call("sum", Col("x"))
          .over(
              WindowSpec()
                  .partitionBy({Col("category")})
                  .orderBy({SortKey(Col("x"), ASC)})
                  .rows(
                      BoundType::kPreceding,
                      Lit(3LL),
                      BoundType::kFollowing,
                      Lit(5LL))),
      schema));

  // sum() with PARTITION BY and RANGE frame.
  testRoundTrip(resolveWindow(
      Call("sum", Col("x"))
          .over(
              WindowSpec()
                  .partitionBy({Col("category")})
                  .orderBy({SortKey(Col("x"), ASC)})
                  .range(
                      BoundType::kUnboundedPreceding,
                      {},
                      BoundType::kCurrentRow,
                      {})),
      schema));

  // sum() with PARTITION BY and GROUPS frame.
  testRoundTrip(resolveWindow(
      Call("sum", Col("x"))
          .over(
              WindowSpec()
                  .partitionBy({Col("category")})
                  .orderBy({SortKey(Col("x"), ASC)})
                  .groups(
                      BoundType::kPreceding,
                      Lit(2LL),
                      BoundType::kCurrentRow,
                      {})),
      schema));
}

TEST_F(ExprSerdeTest, lambdaExpr) {
  auto schema = velox::ROW({{"arr", velox::ARRAY(velox::BIGINT())}});
  testRoundTrip(
      Call(
          "filter", Col("arr"), Lambda({"x"}, Call("gt", Col("x"), Lit(10LL)))),
      schema);
}

TEST_F(ExprSerdeTest, subqueryExpr) {
  // Create a simple ValuesNode as the subquery
  auto subqueryPlan = std::make_shared<ValuesNode>(
      "values_0",
      velox::ROW({"x"}, {velox::BIGINT()}),
      ValuesNode::Variants{velox::Variant::row({42LL})});

  auto subqueryExpr = std::make_shared<SubqueryExpr>(subqueryPlan);
  testRoundTrip(subqueryExpr);
}

} // namespace
} // namespace facebook::axiom::logical_plan
