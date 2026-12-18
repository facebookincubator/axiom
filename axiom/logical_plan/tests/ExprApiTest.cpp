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

#include "axiom/logical_plan/ExprApi.h"
#include <gtest/gtest.h>
#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/logical_plan/DuckSql.h"
#include "axiom/logical_plan/PlanBuilder.h"

using namespace facebook::velox;

namespace facebook::axiom::logical_plan {
namespace {

class ExprApiTest : public testing::Test {
 protected:
  void SetUp() override {
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();
  }

  std::string toString(const ExprApi& expr) {
    return expr.expr()->toString();
  }
};

TEST_F(ExprApiTest, arithmetic) {
  EXPECT_EQ(
      toString(Call("mod", {Col("a"), Lit(3)})),
      toString(DuckSql::parse("a % 3")));
  EXPECT_EQ(
      toString(Call("plus", Col("a"), Lit(10))),
      toString(DuckSql::parse("a + 10")));
}

TEST_F(ExprApiTest, standardFunctions) {
  const auto check = [](const ExprApi& expr,
                        StandardFunction function,
                        std::string_view expected) {
    SCOPED_TRACE(expected);
    const auto* call = expr.expr()->as<velox::core::StandardCallExpr>();
    ASSERT_NE(call, nullptr);
    EXPECT_EQ(call->function(), function);
    EXPECT_EQ(call->toString(), expected);
  };

  check(Col("a") + 1, StandardFunction::kPlus, "(\"a\" + 1)");
  check(Col("a") - 1, StandardFunction::kMinus, "(\"a\" - 1)");
  check(Col("a") * 1, StandardFunction::kMultiply, "(\"a\" * 1)");
  check(Col("a") / 1, StandardFunction::kDivide, "(\"a\" / 1)");
  check(Col("a") % 1, StandardFunction::kModulus, "(\"a\" % 1)");
  check(Col("a") == 1, StandardFunction::kEqual, "(\"a\" = 1)");
  check(Col("a") != 1, StandardFunction::kNotEqual, "(\"a\" <> 1)");
  check(Col("a") < 1, StandardFunction::kLessThan, "(\"a\" < 1)");
  check(Col("a") <= 1, StandardFunction::kLessThanOrEqual, "(\"a\" <= 1)");
  check(Col("a") > 1, StandardFunction::kGreaterThan, "(\"a\" > 1)");
  check(Col("a") >= 1, StandardFunction::kGreaterThanOrEqual, "(\"a\" >= 1)");
  check(Col("a") && Col("b"), StandardFunction::kAnd, "(\"a\" AND \"b\")");
  check(Col("a") || Col("b"), StandardFunction::kOr, "(\"a\" OR \"b\")");
  check(Col("a").isNull(), StandardFunction::kIsNull, "(\"a\" IS NULL)");
  check(Col("a").isNotNull(), StandardFunction::kNot, "(NOT (\"a\" IS NULL))");
}

TEST_F(ExprApiTest, standardFunctionEquality) {
  const auto lessThan = (Col("a") < Col("b")).expr();

  EXPECT_EQ(*lessThan, *(Col("a") < Col("b")).expr());
  EXPECT_EQ(lessThan->hash(), (Col("a") < Col("b")).expr()->hash());
  EXPECT_FALSE(*lessThan == *(Col("a") > Col("b")).expr());
  EXPECT_FALSE(*lessThan == *(Col("b") < Col("a")).expr());
  EXPECT_FALSE(*lessThan == *lessThan->withAlias("c"));

  // A plain call of a function named like the standard function is a
  // different expression, compared either way.
  const auto plainCall = Call("less_than", Col("a"), Col("b")).expr();
  EXPECT_FALSE(*lessThan == *plainCall);
  EXPECT_FALSE(*plainCall == *lessThan);

  const auto aliased = lessThan->withAlias("c");
  EXPECT_EQ(aliased->alias(), "c");
  EXPECT_EQ(*aliased->dropAlias(), *lessThan);
  EXPECT_EQ(
      *aliased->replaceInputs({Col("x").expr(), Col("y").expr()}),
      *(Col("x") < Col("y")).expr()->withAlias("c"));
}

TEST_F(ExprApiTest, call) {
  EXPECT_EQ(toString(Call("rand")), toString(DuckSql::parse("rand()")));
  EXPECT_EQ(
      toString(Call("abs", Col("a"))), toString(DuckSql::parse("abs(a)")));
  EXPECT_EQ(
      toString(Call("gt", Col("a"), DuckSql::parse("b * c"))),
      toString(DuckSql::parse("a > b * c")));
}

TEST_F(ExprApiTest, cast) {
  EXPECT_EQ(
      toString(Cast(BIGINT(), Col("a"))),
      toString(DuckSql::parse("cast(a as bigint)")));
  EXPECT_EQ(toString(Cast(DOUBLE(), 1)), toString(DuckSql::parse("1::double")));
}

TEST_F(ExprApiTest, lambda) {
  EXPECT_EQ(
      toString(Call(
          "filter", Col("a"), Lambda({"x"}, Call("gt", Col("x"), Lit(0))))),
      toString(DuckSql::parse("filter(a, x -> x > 0)")));

  EXPECT_EQ(
      toString(Call(
          "transform_values",
          Col("m"),
          Lambda({"k", "v"}, Call("plus", Col("k"), Lit(10))))),
      toString(DuckSql::parse("transform_values(m, (k, v) -> k + 10)")));
}

TEST_F(ExprApiTest, subquery) {
  auto subquery = Subquery(
      PlanBuilder(DuckSql::context())
          .values(
              ROW("a", BIGINT()), std::vector<Variant>{Variant::row({123LL})})
          .aggregate({}, {"sum(a) as x"})
          .build());

  EXPECT_EQ(toString(Col("a") < subquery), "(\"a\" < <subquery>)");
  EXPECT_EQ(subquery.name(), "x");
  EXPECT_EQ(subquery.as("y").name(), "y");
}

TEST_F(ExprApiTest, alias) {
  EXPECT_EQ(Col("a").name(), "a");
  EXPECT_EQ(Col("a").as("b").name(), "b");

  EXPECT_FALSE(Lit(1).name().has_value());

  EXPECT_EQ((Col("a") + 1).as("b").name(), "b");
  EXPECT_FALSE((Col("a") + 1).name().has_value());
}

TEST_F(ExprApiTest, inSubquery) {
  auto subquery = Subquery(
      PlanBuilder(DuckSql::context())
          .values(
              ROW("a", BIGINT()), std::vector<Variant>{Variant::row({123LL})})
          .build());
  EXPECT_EQ(toString(In(Col("a"), subquery)), "in(\"a\",<subquery>)");
}

TEST_F(ExprApiTest, existsSubquery) {
  auto subquery = Subquery(
      PlanBuilder(DuckSql::context())
          .values(
              ROW("a", BIGINT()), std::vector<Variant>{Variant::row({123LL})})
          .build());
  EXPECT_EQ(toString(Exists(subquery)), "exists(<subquery>)");
}

TEST_F(ExprApiTest, inList) {
  EXPECT_EQ(toString(In(Col("a"), Lit(1), Lit(2), Lit(3))), "in(\"a\",1,2,3)");
  EXPECT_EQ(
      toString(In(Col("a"), Lit("hello"), Lit("world"))),
      "in(\"a\",hello,world)");
  EXPECT_EQ(
      toString(In(Col("a"), Lit(1.1), Lit(2.2), Lit(3.3))),
      "in(\"a\",1.1,2.2,3.3)");
}

} // namespace
} // namespace facebook::axiom::logical_plan
