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
#include "axiom/logical_plan/PlanBuilder.h"
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/connectors/tests/TestConnectorContext.h"
#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/logical_plan/DuckSql.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/sql/presto/PrestoStandardFunctions.h"
#include "axiom/sql/presto/tests/ExprMatcher.h"
#include "axiom/sql/presto/tests/LogicalPlanMatcher.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/core/QueryCtx.h"

using namespace facebook::velox;

namespace facebook::axiom::logical_plan {
namespace {

using Name = PlanBuilder::OutputColumnName;

class PlanBuilderTest : public testing::Test {
 public:
  static PlanBuilder makePlanBuilder() {
    return PlanBuilder(DuckSql::context());
  }

  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();

    context_.connectorContext = connector::makeTestContext(kConnectorId);
    context_.standardFunctionNames =
        &::axiom::sql::presto::PrestoStandardFunctions::names();
    connector_ = std::make_shared<connector::TestConnector>(kConnectorId);
    velox::connector::ConnectorRegistry::global().insert(
        kConnectorId, connector_);
    connector::ConnectorMetadataRegistry::global().insert(
        kConnectorId, connector_->metadata());
    connector_->addTable(
        "t", ROW({"a", "b"}, BIGINT()), ROW({"$path"}, VARCHAR()));
  }

  void TearDown() override {
    connector::ConnectorMetadataRegistry::global().erase(kConnectorId);
    velox::connector::ConnectorRegistry::global().erase(kConnectorId);
  }

 protected:
  static constexpr auto kConnectorId = "test";

  // Returns a matcher builder starting with a values node.
  static test::LogicalPlanMatcherBuilder matchValues() {
    return test::LogicalPlanMatcherBuilder().values();
  }

  // Returns a builder that scans table 't', with columns 'a' and 'b' and
  // hidden columns '$path' and '$row_id', including its hidden columns.
  PlanBuilder scanWithHiddenColumns() {
    return PlanBuilder(context_, /*allowAmbiguousOutputNames=*/true)
        .tableScan("t", /*includeHiddenColumns=*/true);
  }

  // Returns the output names of 'builder', with its hidden columns if
  // 'includeHiddenColumns'.
  static std::vector<std::string> names(
      const PlanBuilder& builder,
      bool includeHiddenColumns) {
    std::vector<std::string> names;
    for (const auto& name : builder.outputNames(includeHiddenColumns)) {
      names.push_back(name.value_or(""));
    }
    return names;
  }

  PlanBuilder::Context context_{DuckSql::context(
      kConnectorId,
      std::string{connector::TestConnector::kDefaultSchema})};
  std::shared_ptr<connector::TestConnector> connector_;

  PlanBuilder makeEmptyValues(
      PlanBuilder::Context& context,
      const std::vector<TypePtr>& types) {
    std::vector<std::string> names;
    names.reserve(types.size());
    for (size_t i = 0; i < types.size(); ++i) {
      names.push_back(fmt::format("c{}", i));
    }
    return PlanBuilder(context).emptyValues(ROW(std::move(names), types));
  }
};

TEST_F(PlanBuilderTest, anonymousOutputNames) {
  auto builder =
      makePlanBuilder()
          .values(
              ROW({"a"}, BIGINT()), std::vector<Variant>{Variant::row({123LL})})
          .project({"a + 1", "a + 2 as b"});

  EXPECT_EQ(2, builder.numOutput());
  EXPECT_EQ((Name{std::nullopt, "expr"}), builder.findOrAssignOutputNameAt(0));
  EXPECT_EQ((Name{std::nullopt, "b"}), builder.findOrAssignOutputNameAt(1));

  builder.with({"b * 2"});

  EXPECT_EQ(3, builder.numOutput());

  EXPECT_THAT(
      builder.findOrAssignOutputNames(),
      testing::ElementsAre(
          Name{std::nullopt, "expr"},
          Name{std::nullopt, "b"},
          Name{std::nullopt, "expr_0"}));
}

TEST_F(PlanBuilderTest, defaultSqlParser) {
  auto builder = PlanBuilder(PlanBuilder::Context{})
                     .values(ROW("a", BIGINT()), {Variant::row({int64_t{1}})});
  VELOX_ASSERT_THROW(builder.filter("a > 0"), "SQL parsing is not supported");
}

TEST_F(PlanBuilderTest, constantFolding) {
  auto context = DuckSql::context();
  context.constantEvaluator =
      ExprResolver::makeConstantEvaluator(core::QueryCtx::create());
  const auto project = [&](const std::string& expr) {
    const auto plan =
        PlanBuilder(context)
            .values(ROW("a", BIGINT()), {Variant::row({int64_t{1}})})
            .project({expr})
            .build();
    return plan->as<ProjectNode>()->expressionAt(0);
  };
  const auto expectConstant =
      [&](const std::string& expr, const Variant& value, const TypePtr& type) {
        SCOPED_TRACE(expr);
        const ExprPtr folded = project(expr);
        ASSERT_TRUE(folded->isConstant());
        EXPECT_EQ(*folded->as<ConstantExpr>()->value(), value);
        EXPECT_EQ(*folded->type(), *type);
      };

  expectConstant("1 + 2", Variant(int64_t{3}), BIGINT());
  expectConstant("cast('7' as integer)", Variant(int32_t{7}), INTEGER());
  expectConstant("1 in (1, 2)", Variant(true), BOOLEAN());

  // The function is non-deterministic, or a column is read.
  EXPECT_FALSE(project("rand()")->isConstant());
  EXPECT_FALSE(project("a + 1")->isConstant());

  // Evaluation fails: without a fail function, the expression stays.
  test::ExprMatcher::match(project("1 / 0"), DuckSql::parse("1 / 0").expr());
  test::ExprMatcher::match(
      project("cast('a' as integer)"),
      DuckSql::parse("cast('a' as integer)").expr());

  // With one, it becomes cast(fail(<message>) AS <type>).
  context.failFunction = "fail";
  test::ExprMatcher::match(
      project("1 / 0"),
      DuckSql::parse("cast(fail('division by zero') as bigint)").expr());

  // The message is kept verbatim, braces included.
  test::ExprMatcher::match(
      project("cast('{a}' as integer)"),
      DuckSql::parse(
          "cast(fail('Cannot cast VARCHAR ''{a}'' to INTEGER. Invalid leading character: \"\"') as integer)")
          .expr());

  // TRY_CAST folds to NULL even with a fail function.
  expectConstant(
      "try_cast('a' as integer)", Variant::null(TypeKind::INTEGER), INTEGER());

  // So does TRY of an expression whose evaluation fails.
  expectConstant("try(1 / 0)", Variant::null(TypeKind::BIGINT), BIGINT());
  expectConstant("try(1 / 0 + 1)", Variant::null(TypeKind::BIGINT), BIGINT());

  const auto expectMatches =
      [&](const std::vector<std::pair<std::string, std::string>>& cases) {
        for (const auto& [expr, expected] : cases) {
          SCOPED_TRACE(expr);
          test::ExprMatcher::match(
              project(expr), DuckSql::parse(expected).expr());
        }
      };

  // An expression that always evaluates a failing input fails too: a function
  // call, deterministic or not, a cast, and a special form's first input.
  expectMatches({
      {"1 / 0 + a", "cast(fail('division by zero') as bigint)"},
      {"rand(1 / 0)", "cast(fail('division by zero') as bigint)"},
      {"cast(1 / 0 as double)", "cast(fail('division by zero') as double)"},
      {"if(1 / 0 > a, 1, 2)", "cast(fail('division by zero') as bigint)"},
      {"coalesce(1 / 0, a)", "cast(fail('division by zero') as bigint)"},
      {"nullif(1 / 0, a)", "cast(fail('division by zero') as bigint)"},
  });

  // A special form's input that it may not evaluate keeps its failure, and
  // the special form doesn't fail. Any input of AND and OR may be skipped.
  expectMatches({
      {"if(a > 0, 1 / 0, a)",
       "if(\"any\"(), cast(fail('division by zero') as bigint), \"any\"())"},
      {"if(a > 0, 1 / 0, a) + 1",
       "if(\"any\"(), cast(fail('division by zero') as bigint), \"any\"()) + 1"},
      {"coalesce(a, 1 / 0)",
       "coalesce(\"any\"(), cast(fail('division by zero') as bigint))"},
      {"nullif(a, 1 / 0)",
       "nullif(\"any\"(), cast(fail('division by zero') as bigint))"},
      {"a > 0 or 1 / 0 > 0",
       "\"any\"() or cast(fail('division by zero') as boolean)"},
      {"1 / 0 > 0 and a > 0",
       "cast(fail('division by zero') as boolean) and \"any\"()"},
  });
}

TEST_F(PlanBuilderTest, standardFunctions) {
  auto context = DuckSql::context();
  const auto values = [&]() {
    return PlanBuilder(context).values(
        ROW({"a", "b"}, BIGINT()), {Variant::row({int64_t{1}, int64_t{2}})});
  };

  const auto expectResolvesTo = [&](const ExprApi& expr,
                                    const std::string& sql) {
    SCOPED_TRACE(sql);
    const auto plan = values().project({expr, DuckSql::parse(sql)}).build();
    const auto* project = plan->as<ProjectNode>();
    EXPECT_EQ(
        project->expressionAt(0)->toString(),
        project->expressionAt(1)->toString());
  };

  VELOX_ASSERT_THROW(
      values().project({Col("a") + Col("b")}),
      "Dialect has no name for standard function: plus");

  context.standardFunctionNames =
      &::axiom::sql::presto::PrestoStandardFunctions::names();

  expectResolvesTo(Col("a") + Col("b"), "plus(a, b)");
  expectResolvesTo(Col("a") - Col("b"), "minus(a, b)");
  expectResolvesTo(Col("a") * Col("b"), "multiply(a, b)");
  expectResolvesTo(Col("a") / Col("b"), "divide(a, b)");
  expectResolvesTo(Col("a") % Col("b"), "mod(a, b)");
  expectResolvesTo(Col("a") == Col("b"), "eq(a, b)");
  expectResolvesTo(Col("a") != Col("b"), "neq(a, b)");
  expectResolvesTo(Col("a") < Col("b"), "lt(a, b)");
  expectResolvesTo(Col("a") <= Col("b"), "lte(a, b)");
  expectResolvesTo(Col("a") > Col("b"), "gt(a, b)");
  expectResolvesTo(Col("a") >= Col("b"), "gte(a, b)");
  expectResolvesTo(
      (Col("a") < Col("b")) && (Col("b") < Col("a")), "lt(a, b) AND lt(b, a)");
  expectResolvesTo(
      (Col("a") < Col("b")) || (Col("b") < Col("a")), "lt(a, b) OR lt(b, a)");
  expectResolvesTo(Col("a").isNull(), "is_null(a)");
  expectResolvesTo(Col("a").isNotNull(), "not(is_null(a))");

  // A dialect without a not-equal function compares with NOT of equal, and
  // the alias names the result.
  auto withoutNotEqual = ::axiom::sql::presto::PrestoStandardFunctions::names();
  withoutNotEqual.erase(StandardFunction::kNotEqual);
  context.standardFunctionNames = &withoutNotEqual;
  expectResolvesTo(Col("a") != Col("b"), "not(eq(a, b))");
  EXPECT_EQ(
      values()
          .project({(Col("a") != Col("b")).as("c")})
          .build()
          ->outputType()
          ->nameOf(0),
      "c");
}

TEST_F(PlanBuilderTest, projectWithHiddenColumns) {
  {
    SCOPED_TRACE("hidden columns follow the projections");
    auto builder = scanWithHiddenColumns().projectWithHiddenColumns(
        {(Col("a") + Lit(int64_t{1})).as("x")});
    EXPECT_THAT(names(builder, false), testing::ElementsAre("x"));
    EXPECT_THAT(
        names(builder, true), testing::ElementsAre("x", "$path", "$row_id"));
  }
  {
    SCOPED_TRACE("project drops hidden columns");
    auto builder = scanWithHiddenColumns().project({Col("a")});
    EXPECT_THAT(names(builder, true), testing::ElementsAre("a"));
  }
  {
    SCOPED_TRACE("reading a hidden column makes it visible");
    auto builder =
        scanWithHiddenColumns().projectWithHiddenColumns({Col("$path")});
    EXPECT_THAT(names(builder, false), testing::ElementsAre("$path"));
    EXPECT_THAT(names(builder, true), testing::ElementsAre("$path", "$row_id"));
  }
  {
    SCOPED_TRACE("a projection takes a hidden column's name");
    auto builder = scanWithHiddenColumns().projectWithHiddenColumns(
        {Col("b").as("$path")});
    EXPECT_THAT(names(builder, false), testing::ElementsAre("$path"));
    EXPECT_THAT(names(builder, true), testing::ElementsAre("$path", "$row_id"));
  }
  {
    SCOPED_TRACE("an ambiguous projection name takes a hidden column's name");
    auto builder = scanWithHiddenColumns().projectWithHiddenColumns(
        {Col("a").as("$path"), Col("b").as("$path")});
    EXPECT_THAT(names(builder, false), testing::ElementsAre("$path", "$path"));
    EXPECT_THAT(
        names(builder, true),
        testing::ElementsAre("$path", "$path", "$row_id"));
  }
  {
    // After a join, each side's $path has only a qualified name, l.$path or
    // r.$path. A projection named $path takes both.
    SCOPED_TRACE("a projection takes a hidden column's unqualified name");
    auto builder = scanWithHiddenColumns()
                       .as("l")
                       .crossJoin(scanWithHiddenColumns().as("r"))
                       .projectWithHiddenColumns({Lit(int64_t{1}).as("$path")});
    EXPECT_THAT(
        names(builder, true),
        testing::ElementsAre("$path", "$row_id", "$row_id"));
  }
}

// Verifies that findOrAssignOutputNames returns aliases for all ambiguous
// column names from a join where both sides have the same columns.
TEST_F(PlanBuilderTest, ambiguousOutputNamesFullOverlap) {
  auto context = DuckSql::context();

  auto buildValues = [&](const std::string& alias) {
    return PlanBuilder(context, /*allowAmbiguousOutputNames=*/true)
        .emptyValues(ROW({"a", "b"}, BIGINT()))
        .as(alias);
  };

  auto builder = buildValues("t").innerJoin(buildValues("u"), "t.a = u.a");

  auto names = builder.findOrAssignOutputNames();
  EXPECT_THAT(
      names,
      testing::ElementsAre(
          Name{"t", "a"}, Name{"t", "b"}, Name{"u", "a"}, Name{"u", "b"}));

  ASSERT_NO_THROW(builder.project({
      names[0].toCol(),
      names[1].toCol(),
      names[2].toCol(),
      names[3].toCol(),
  }));
}

// Verifies that findOrAssignOutputNames returns aliases only for ambiguous
// columns when tables partially overlap.
TEST_F(PlanBuilderTest, ambiguousOutputNamesPartialOverlap) {
  auto context = DuckSql::context();

  auto buildValues = [&](const std::string& alias) {
    return PlanBuilder(context, /*allowAmbiguousOutputNames=*/true)
        .emptyValues(ROW({"a", "b"}, BIGINT()))
        .as(alias);
  };

  // Rename "b" to "c" on the left side so only "a" overlaps.
  auto builder = buildValues("t")
                     .project({"a", "b as c"})
                     .as("t")
                     .innerJoin(buildValues("u"), "t.a = u.a");

  auto names = builder.findOrAssignOutputNames();

  // "a" is ambiguous — both tables have it. "c" and "b" are unique.
  EXPECT_THAT(
      names,
      testing::ElementsAre(
          Name{"t", "a"},
          Name{std::nullopt, "c"},
          Name{"u", "a"},
          Name{std::nullopt, "b"}));

  ASSERT_NO_THROW(builder.project({
      names[0].toCol(),
      names[1].toCol(),
      names[2].toCol(),
      names[3].toCol(),
  }));
}

TEST_F(PlanBuilderTest, duplicateAliasAllowed) {
  auto context = DuckSql::context();

  auto makeBuilder = [&context]() {
    return PlanBuilder(context, /*allowAmbiguousOutputNames=*/true);
  };

  // Project: duplicate aliases get unique access names.
  {
    auto builder = makeBuilder()
                       .emptyValues(ROW({"a", "b"}, BIGINT()))
                       .with({"a as x", "b as x"});

    auto names = builder.findOrAssignOutputNames();
    EXPECT_EQ(4, names.size());
    EXPECT_THAT(
        (std::vector<std::string>{
            names[2].outputName(), names[3].outputName()}),
        testing::ElementsAre("x", "x"));
    EXPECT_THAT(names[2].name, testing::StartsWith("x_"));
    EXPECT_THAT(names[3].name, testing::StartsWith("x_"));
    EXPECT_THAT(names[2].name, testing::Ne(names[3].name));

    EXPECT_THAT(
        builder.findOrAssignOutputNames(), testing::ElementsAreArray(names));

    builder.project({names[2].toCol(), names[3].toCol()});
    EXPECT_THAT(
        builder.outputNames(),
        testing::ElementsAre(
            testing::Optional(testing::Eq("x")),
            testing::Optional(testing::Eq("x"))));
  }

  // The duplicate is a column passed through rather than another projection.
  {
    auto builder = makeBuilder()
                       .emptyValues(ROW({"a", "b"}, BIGINT()))
                       .as("u")
                       .with({"u.a as a"});

    auto names = builder.findOrAssignOutputNames();
    EXPECT_EQ(3, names.size());
    EXPECT_EQ("b", names[1].name);
    EXPECT_THAT(
        (std::vector<std::string>{
            names[0].outputName(), names[2].outputName()}),
        testing::ElementsAre("a", "a"));
    EXPECT_THAT(names[0].name, testing::StartsWith("a_"));
    EXPECT_THAT(names[2].name, testing::StartsWith("a_"));
    EXPECT_THAT(names[0].name, testing::Ne(names[2].name));
  }

  // Assigning access names does not make a duplicate alias resolvable.
  {
    auto builder = makeBuilder()
                       .emptyValues(ROW({"a", "b"}, BIGINT()))
                       .with({"a as x", "b as x"});

    builder.findOrAssignOutputNames();
    VELOX_ASSERT_THROW(builder.project({"x"}), "Cannot resolve");
  }

  // Unnest: duplicate names allowed.
  {
    auto builder =
        makeBuilder()
            .emptyValues(ROW({"a", "arr"}, {BIGINT(), ARRAY(BIGINT())}))
            .unnest({Col("arr").unnestAs("a")});

    auto names = builder.findOrAssignOutputNames();
    EXPECT_EQ(3, names.size());
    EXPECT_TRUE(names[0].name.starts_with("a"));
    EXPECT_TRUE(names[2].name.starts_with("a"));
    EXPECT_THAT(
        builder.build()->outputType()->names(),
        testing::ElementsAre("a", "arr", "a"));
  }

  // Unnest: ordinality alias duplicates an unnest alias.
  {
    auto builder = makeBuilder()
                       .emptyValues(ROW({"a"}, ARRAY(BIGINT())))
                       .unnest({Col("a").unnestAs("x")}, Ordinality().as("x"));

    auto names = builder.findOrAssignOutputNames();
    EXPECT_EQ(3, names.size());
    EXPECT_TRUE(names[1].name.starts_with("x"));
    EXPECT_TRUE(names[2].name.starts_with("x"));
    EXPECT_NE(names[1].name, names[2].name);
    EXPECT_THAT(
        builder.build()->outputType()->names(),
        testing::ElementsAre("a", "x", "x"));
  }

  // Aggregate: duplicate aliases get unique physical names.
  {
    auto builder = makeBuilder()
                       .emptyValues(ROW({"a", "b"}, BIGINT()))
                       .aggregate({}, {"sum(a) as x", "sum(b) as x"});

    auto names = builder.findOrAssignOutputNames();
    EXPECT_EQ(2, names.size());
    EXPECT_TRUE(names[0].name.starts_with("x"));
    EXPECT_TRUE(names[1].name.starts_with("x"));
    EXPECT_NE(names[0].name, names[1].name);
    EXPECT_THAT(
        builder.build()->outputType()->names(), testing::ElementsAre("x", "x"));
  }
}

TEST_F(PlanBuilderTest, emptyAliasAllowed) {
  auto context = DuckSql::context();

  auto makeValues = [&context](const RowTypePtr& rowType) {
    return PlanBuilder(context, /*allowAmbiguousOutputNames=*/true)
        .emptyValues(rowType);
  };

  auto assertOutputNames = [](PlanBuilder builder,
                              const std::vector<std::string>& expected) {
    auto plan = builder.build();
    EXPECT_THAT(
        plan->outputType()->names(), testing::ElementsAreArray(expected));
  };

  // Unnest: empty aliases for array.
  assertOutputNames(
      makeValues(ROW("a", ARRAY(BIGINT()))).unnest({Col("a").unnestAs("")}),
      {"a", ""});

  // Unnest: empty aliases for map.
  assertOutputNames(
      makeValues(ROW("m", MAP(BIGINT(), BIGINT())))
          .unnest({Col("m").unnestAs("", "")}),
      {"m", "", ""});

  // Unnest: empty ordinality alias.
  assertOutputNames(
      makeValues(ROW("a", ARRAY(BIGINT())))
          .unnest({Col("a").unnestAs("elem")}, Ordinality().as("")),
      {"a", "elem", ""});
}

TEST_F(PlanBuilderTest, qualifiedNameAfterAggregate) {
  auto builder = makePlanBuilder()
                     .emptyValues(ROW({"ds", "v"}, BIGINT()))
                     .as("e")
                     .aggregate({"ds"}, {"sum(v) as total"});

  // Grouping by 'ds' of relation 'e' leaves the key reachable as 'e.ds' above
  // the aggregation.
  EXPECT_NO_THROW(builder.project({"e.ds", "total"}));

  // 'as day' renames the column, so 'e.ds' no longer names it.
  builder.project({"e.ds as day"});
  VELOX_ASSERT_THROW(
      builder.project({"e.ds"}),
      "Cannot resolve column: e. Input columns: day");
}

TEST_F(PlanBuilderTest, duplicateAliasThrows) {
  // Duplicate aliases throw by default in project/aggregate operations.
  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .emptyValues(ROW({"a", "b"}, BIGINT()))
          .with({"a as x", "b as x"}),
      "Duplicate name: x");
}

TEST_F(PlanBuilderTest, unnestOrdinality) {
  auto assertOutputNames = [](PlanBuilder builder,
                              const std::vector<std::string>& expected) {
    auto plan = builder.build();
    EXPECT_THAT(
        plan->outputType()->names(), testing::ElementsAreArray(expected));
  };

  auto makeValues = [] {
    return makePlanBuilder().emptyValues(ROW("a", ARRAY(BIGINT())));
  };

  // Without alias.
  assertOutputNames(
      makeValues().unnest({Col("a").unnestAs("elem")}, Ordinality()),
      {"a", "elem", "ordinality"});

  // With alias.
  assertOutputNames(
      makeValues().unnest({Col("a").unnestAs("elem")}, Ordinality().as("ord")),
      {"a", "elem", "ord"});
}

// A list names the unnested columns in order across the expressions, as SQL's
// UNNEST(...) AS u(c1, c2, ...) does.
TEST_F(PlanBuilderTest, unnestColumnList) {
  auto makeValues = [] {
    return makePlanBuilder().emptyValues(
        ROW({"a", "m"}, {ARRAY(BIGINT()), MAP(BIGINT(), BIGINT())}));
  };
  auto outputNames = [](PlanBuilder builder) {
    return builder.build()->outputType()->names();
  };

  EXPECT_THAT(
      outputNames(
          makeValues().unnest(
              {Col("a"), Col("m")}, std::nullopt, "u", {"x", "k", "v"})),
      testing::ElementsAre("a", "m", "x", "k", "v"));
  EXPECT_THAT(
      outputNames(
          makeValues()
              .unnest({Col("a"), Col("m")}, std::nullopt, "u", {"x", "k", "v"})
              .project({"u.x", "u.k", "u.v"})),
      testing::ElementsAre("x", "k", "v"));

  // With ordinality, the list names the ordinality column last.
  EXPECT_THAT(
      outputNames(
          makeValues().unnest({Col("a")}, Ordinality(), "u", {"x", "i"})),
      testing::ElementsAre("a", "m", "x", "i"));

  // The list must name every unnested column, then the ordinality column.
  const std::vector<std::pair<bool, std::vector<std::string>>> wrongSizes = {
      {false, {"x", "k"}},
      {false, {"x", "k", "v", "w"}},
      {true, {"x", "k", "v"}},
  };
  for (const auto& [withOrdinality, aliases] : wrongSizes) {
    SCOPED_TRACE(
        std::to_string(aliases.size()) + " aliases" +
        (withOrdinality ? ", with ordinality" : ""));
    VELOX_ASSERT_THROW(
        makeValues().unnest(
            {Col("a"), Col("m")},
            withOrdinality ? std::make_optional(Ordinality()) : std::nullopt,
            "u",
            aliases),
        "Column alias list size does not match the number of unnest output "
        "columns: u");
  }

  VELOX_ASSERT_THROW(
      makeValues().unnest(
          {Col("a").unnestAs("x"), Col("m")}, std::nullopt, "u", {"k", "v"}),
      "Unnested columns must be named either per expression or as one list, "
      "not both");
  VELOX_ASSERT_THROW(
      makeValues().unnest({Col("a")}, Ordinality().as("i"), "u", {"x", "j"}),
      "The ordinality column must be named either by Ordinality().as() or by "
      "the column list, not both");
  VELOX_ASSERT_THROW(
      makeValues().unnest({Col("a")}, std::nullopt, std::nullopt, {"x"}),
      "A column alias list requires a relation alias");
}

TEST_F(PlanBuilderTest, setOperationTypeCoercion) {
  // (INTEGER, REAL) + (BIGINT, DOUBLE) -> (BIGINT, DOUBLE)
  {
    auto context = DuckSql::context();
    context.coercer = &velox::TypeCoercer::defaults();
    auto plan = PlanBuilder(context)
                    .setOperation(
                        SetOperation::kUnionAll,
                        {
                            makeEmptyValues(context, {INTEGER(), REAL()}),
                            makeEmptyValues(context, {BIGINT(), DOUBLE()}),
                        })
                    .build();

    EXPECT_EQ(*plan->outputType(), *ROW({"c0", "c1"}, {BIGINT(), DOUBLE()}));

    auto matcher =
        matchValues()
            .project()
            .setOperation(SetOperation::kUnionAll, matchValues().build())
            .project()
            .build();
    AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher);
  }

  // Same types stay the same. No project nodes needed.
  {
    auto context = DuckSql::context();
    context.coercer = &velox::TypeCoercer::defaults();
    auto plan = PlanBuilder(context)
                    .setOperation(
                        SetOperation::kUnionAll,
                        {
                            makeEmptyValues(context, {BIGINT()}),
                            makeEmptyValues(context, {BIGINT()}),
                        })
                    .build();

    EXPECT_EQ(*plan->outputType(), *ROW("c0", BIGINT()));

    auto matcher =
        matchValues()
            .setOperation(SetOperation::kUnionAll, matchValues().build())
            .build();
    AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher);
  }

  // Incompatible types fail.
  {
    auto context = DuckSql::context();
    context.coercer = &velox::TypeCoercer::defaults();
    VELOX_ASSERT_THROW(
        PlanBuilder(context)
            .setOperation(
                SetOperation::kUnionAll,
                {
                    makeEmptyValues(context, {VARCHAR()}),
                    makeEmptyValues(context, {INTEGER()}),
                })
            .build(),
        "Set operation inputs have incompatible column types: c0 (column 1): VARCHAR, INTEGER");
  }

  // Mismatched types fail when coercions are disabled.
  {
    auto context = DuckSql::context();
    VELOX_ASSERT_THROW(
        PlanBuilder(context)
            .setOperation(
                SetOperation::kUnionAll,
                {
                    makeEmptyValues(context, {INTEGER()}),
                    makeEmptyValues(context, {BIGINT()}),
                })
            .build(),
        "Set operation inputs have incompatible column types: c0 (column 1): INTEGER, BIGINT");
  }

  // Inputs with different numbers of columns fail, with and without
  // coercions.
  for (bool coerce : {true, false}) {
    PlanBuilder::Context context;
    context.coercer = coerce ? &velox::TypeCoercer::defaults() : nullptr;
    VELOX_ASSERT_THROW(
        PlanBuilder(context)
            .setOperation(
                SetOperation::kUnionAll,
                {
                    makeEmptyValues(context, {INTEGER(), INTEGER()}),
                    makeEmptyValues(context, {INTEGER()}),
                })
            .build(),
        "Set operation inputs have different numbers of columns: 2, 1");
  }
}

// A vector search rejects a join type other than inner and left, a condition
// that is not boolean, embeddings that are not ARRAY(REAL), a 'k' or
// num_probes hint that is not a positive integer and a column of neither
// input.
TEST_F(PlanBuilderTest, vectorSearchErrors) {
  const PlanBuilder::VectorSearch valid{
      .probeEmbedding = "b",
      .buildEmbedding = "e",
      .k = 1,
      .scoreName = "score"};
  auto searchWith = [](const PlanBuilder::VectorSearch& search,
                       const std::string& condition = "c = d",
                       JoinType joinType = JoinType::kInner,
                       bool columnsById = false) {
    auto context = DuckSql::context();
    context.columnsById = columnsById;
    PlanBuilder(context)
        .emptyValues(
            ROW({{"a", BIGINT()}, {"b", ARRAY(REAL())}, {"c", VARCHAR()}}))
        .vectorSearch(
            PlanBuilder(context).emptyValues(
                ROW({{"d", VARCHAR()}, {"e", ARRAY(REAL())}})),
            condition,
            joinType,
            search);
  };
  searchWith(valid);

  VELOX_ASSERT_THROW(
      searchWith(valid, "c = d", JoinType::kRight),
      "Vector search supports only INNER and LEFT join types: RIGHT");
  VELOX_ASSERT_THROW(
      searchWith(valid, "a"),
      "Vector search condition must be boolean: BIGINT");
  VELOX_ASSERT_THROW(
      searchWith(valid, "c = x"),
      "Cannot resolve column in join input: x. Input columns: a, b, c, d, e");

  auto search = valid;
  search.probeEmbedding = "a";
  VELOX_ASSERT_THROW(
      searchWith(search),
      "Vector search probe embedding must be an ARRAY(REAL): a BIGINT");

  search = valid;
  search.buildEmbedding = "d";
  VELOX_ASSERT_THROW(
      searchWith(search),
      "Vector search build embedding must be an ARRAY(REAL): d VARCHAR");

  search = valid;
  search.k = 0;
  VELOX_ASSERT_THROW(searchWith(search), "Vector search k must be at least 1");

  search = valid;
  search.hints = {{"num_probes", "0"}};
  VELOX_ASSERT_THROW(
      searchWith(search),
      "Vector search hint must be a positive integer: num_probes = 0");

  search = valid;
  search.hints = {{"num_probes", "1"}, {"num_probes", "50"}};
  VELOX_ASSERT_THROW(
      searchWith(search), "Duplicate vector search hint: num_probes");

  search = valid;
  search.probeEmbedding = "e";
  VELOX_ASSERT_THROW(
      searchWith(search),
      "Cannot resolve column in vector search probe input: e. Input columns: a, b, c");

  // By ID, the input columns are listed by their IDs.
  VELOX_ASSERT_THROW(
      searchWith(valid, "c = x", JoinType::kInner, /*columnsById=*/true),
      "Cannot resolve column: x. Input columns: a, b, c, d, e");
  VELOX_ASSERT_THROW(
      searchWith(search, "c = d", JoinType::kInner, /*columnsById=*/true),
      "Cannot resolve column in vector search probe input: e. Input columns: a, b, c");
}

// A join hint has a known name and value, appears once, and asks to ship
// the left input's keys only for an INNER or LEFT join with a condition.
TEST_F(PlanBuilderTest, joinHints) {
  const std::vector<std::vector<std::string>> rows = {{"1"}};
  const auto join =
      [&](const std::optional<std::string>& condition,
          JoinType joinType,
          std::vector<std::pair<std::string, std::string>> hints) {
        return makePlanBuilder()
            .values({"x"}, rows)
            .join(
                makePlanBuilder().values({"a"}, rows),
                condition.value_or(""),
                joinType,
                std::move(hints));
      };
  const std::pair<std::string, std::string> shipLeftKeys{
      JoinNode::kDistribution, JoinNode::kShipLeftKeys};

  for (const auto joinType : {JoinType::kInner, JoinType::kLeft}) {
    const auto plan = join("x = a", joinType, {shipLeftKeys}).planNode();
    EXPECT_TRUE(plan->as<JoinNode>()->shipsLeftKeys());
  }
  EXPECT_FALSE(join("x = a", JoinType::kInner, {})
                   .planNode()
                   ->as<JoinNode>()
                   ->shipsLeftKeys());

  VELOX_ASSERT_THROW(
      join("x = a", JoinType::kInner, {{"broadcast", "right"}}),
      "Unknown join hint");
  VELOX_ASSERT_THROW(
      join(
          "x = a", JoinType::kInner, {{shipLeftKeys.first, "ship_right_keys"}}),
      "Unknown join hint value");
  VELOX_ASSERT_THROW(
      join("x = a", JoinType::kInner, {shipLeftKeys, shipLeftKeys}),
      "Duplicate join hint: distribution");
  VELOX_ASSERT_THROW(
      join("x = a", JoinType::kRight, {shipLeftKeys}),
      "Join hint requires an INNER or LEFT join: distribution = "
      "ship_left_keys, RIGHT join");
  VELOX_ASSERT_THROW(
      join(std::nullopt, JoinType::kInner, {shipLeftKeys}),
      "Join hint requires a join condition: distribution = ship_left_keys");
}

TEST_F(PlanBuilderTest, joinUsingTypeCoercion) {
  auto makeBuilders = [](PlanBuilder::Context& context,
                         const velox::RowTypePtr& leftType,
                         const velox::RowTypePtr& rightType,
                         bool enableCoercions = true) {
    context.standardFunctionNames =
        &::axiom::sql::presto::PrestoStandardFunctions::names();
    if (enableCoercions) {
      context.coercer = &velox::TypeCoercer::defaults();
    }
    auto left = PlanBuilder(context).emptyValues(leftType);
    auto right = PlanBuilder(context).emptyValues(rightType);
    return std::make_pair(std::move(left), std::move(right));
  };

  // INTEGER vs BIGINT -> BIGINT.
  {
    auto context = DuckSql::context();
    auto [left, right] = makeBuilders(
        context,
        ROW({"c0", "c1"}, {INTEGER(), VARCHAR()}),
        ROW({"c0", "c1"}, {BIGINT(), VARCHAR()}));

    auto plan = left.joinUsing(right, {"c0"}, JoinType::kInner).build();

    VELOX_EXPECT_EQ_TYPES(
        plan->outputType(),
        ROW({"c0", "c1", "c1_1"}, {BIGINT(), VARCHAR(), VARCHAR()}));

    auto matcher =
        matchValues().join(matchValues().build()).project().project().build();
    AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher);
  }

  // Same types on both sides.
  {
    auto context = DuckSql::context();
    auto [left, right] = makeBuilders(
        context,
        ROW({"c0", "c1"}, {BIGINT(), VARCHAR()}),
        ROW({"c0", "c1"}, {BIGINT(), VARCHAR()}));

    auto plan = left.joinUsing(right, {"c0"}, JoinType::kInner).build();

    VELOX_EXPECT_EQ_TYPES(
        plan->outputType(),
        ROW({"c0", "c1", "c1_1"}, {BIGINT(), VARCHAR(), VARCHAR()}));

    auto matcher = matchValues().join(matchValues().build()).project().build();
    AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher);
  }

  // Incompatible types (VARCHAR vs INTEGER) fail even with coercions enabled.
  {
    auto context = DuckSql::context();
    auto [left, right] = makeBuilders(
        context,
        ROW({"c0", "c1"}, {VARCHAR(), BIGINT()}),
        ROW({"c0", "c1"}, {INTEGER(), BIGINT()}));

    VELOX_ASSERT_THROW(
        left.joinUsing(right, {"c0"}, JoinType::kInner),
        "USING column has incompatible types");
  }

  // Mismatched types fail when coercions are disabled.
  {
    auto context = DuckSql::context();
    auto [left, right] = makeBuilders(
        context,
        ROW({"c0", "c1"}, {INTEGER(), VARCHAR()}),
        ROW({"c0", "c1"}, {BIGINT(), VARCHAR()}),
        /*enableCoercions=*/false);

    VELOX_ASSERT_THROW(
        left.joinUsing(right, {"c0"}, JoinType::kInner),
        "USING column has different types");
  }

  // RIGHT JOIN with coercion.
  {
    auto context = DuckSql::context();
    auto [left, right] = makeBuilders(
        context,
        ROW({"c0", "c1"}, {INTEGER(), VARCHAR()}),
        ROW({"c0", "c1"}, {BIGINT(), VARCHAR()}));

    auto plan = left.joinUsing(right, {"c0"}, JoinType::kRight).build();

    VELOX_EXPECT_EQ_TYPES(
        plan->outputType(),
        ROW({"c0", "c1", "c1_1"}, {BIGINT(), VARCHAR(), VARCHAR()}));

    auto matcher =
        matchValues().join(matchValues().build()).project().project().build();
    AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher);
  }

  // FULL OUTER JOIN with coercion.
  {
    auto context = DuckSql::context();
    auto [left, right] = makeBuilders(
        context,
        ROW({"c0", "c1"}, {INTEGER(), VARCHAR()}),
        ROW({"c0", "c1"}, {BIGINT(), VARCHAR()}));

    auto plan = left.joinUsing(right, {"c0"}, JoinType::kFull).build();

    VELOX_EXPECT_EQ_TYPES(
        plan->outputType(),
        ROW({"c0", "c1", "c1_1"}, {BIGINT(), VARCHAR(), VARCHAR()}));

    auto matcher =
        matchValues().join(matchValues().build()).project().project().build();
    AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher);
  }

  // Nested ROW field names are reconciled in join keys and USING outputs.
  for (const auto joinType : {JoinType::kInner, JoinType::kFull}) {
    auto context = DuckSql::context();
    auto [left, right] = makeBuilders(
        context,
        ROW("c0", ROW("x", INTEGER())),
        ROW("c0", ROW("X", INTEGER())));

    auto plan = left.joinUsing(right, {"c0"}, joinType).build();

    VELOX_EXPECT_EQ_TYPES(plan->outputType(), ROW("c0", ROW("", INTEGER())));

    auto matcher =
        matchValues().join(matchValues().build()).project().project().build();
    AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher);
  }

  // Multiple USING columns with mixed match/mismatch.
  {
    auto context = DuckSql::context();
    auto [left, right] = makeBuilders(
        context,
        ROW({"c0", "c1", "c2"}, {INTEGER(), VARCHAR(), REAL()}),
        ROW({"c0", "c1", "c2"}, {BIGINT(), VARCHAR(), DOUBLE()}));

    auto plan = left.joinUsing(right, {"c0", "c1"}, JoinType::kInner).build();

    VELOX_EXPECT_EQ_TYPES(
        plan->outputType(),
        ROW({"c0", "c1", "c2", "c2_2"},
            {BIGINT(), VARCHAR(), REAL(), DOUBLE()}));

    auto matcher =
        matchValues().join(matchValues().build()).project().project().build();
    AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher);
  }
}

TEST_F(PlanBuilderTest, joinUsingInvalidColumns) {
  auto left = PlanBuilder(context_).emptyValues(ROW({"a", "b"}, BIGINT()));
  auto right = PlanBuilder(context_).emptyValues(ROW({"a", "c"}, BIGINT()));

  VELOX_ASSERT_USER_THROW(
      left.joinUsing(right, {}, JoinType::kInner),
      "USING columns cannot be empty");
  VELOX_ASSERT_USER_THROW(
      left.joinUsing(right, {"c"}, JoinType::kInner),
      "USING column not found on the left side of the join: c");
  VELOX_ASSERT_USER_THROW(
      left.joinUsing(right, {"b"}, JoinType::kInner),
      "USING column not found on the right side of the join: b");
  VELOX_ASSERT_USER_THROW(
      left.joinUsing(right, {"a", "a"}, JoinType::kInner),
      "Column appears multiple times in USING clause: a");
}

TEST_F(PlanBuilderTest, groupingSetsEmptyAggregatesAndKeys) {
  auto rowType = ROW({"a", "b"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10}),
  };

  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .values(rowType, data)
          .aggregate(
              std::vector<std::vector<std::string>>{{}},
              std::vector<std::string>{},
              "$grouping_set_id")
          .build(),
      "Aggregation node must specify at least one aggregate or grouping key");
}

TEST_F(PlanBuilderTest, observeErrors) {
  auto rowType = ROW({"a", "b"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10}),
  };

  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .values(rowType, data)
          .observe("stats", {"sum(a) AS total"}, {"total"})
          .build(),
      "Observed value must have an alias: \"total\"");

  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .values(rowType, data)
          .observe("stats", {"sum(a) AS total"}, {"b AS v"})
          .build(),
      "Observed value must read the observation's aggregates: b");

  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .values(rowType, data)
          .observe("stats", {"sum(a) AS total"}, {"total AS v", "total AS v"})
          .build(),
      "Observation value names must be unique: v");

  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .values(rowType, data)
          .observe("stats", {"count(DISTINCT a) AS n"}, {"n AS n"})
          .build(),
      "DISTINCT is not supported in observed aggregates");

  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .values(rowType, data)
          .observe("stats", {"array_agg(a ORDER BY b) AS a"}, {"a AS a"})
          .build(),
      "ORDER BY is not supported in observed aggregates");
}

TEST_F(PlanBuilderTest, groupingSetsOutOfBoundIndices) {
  auto rowType = ROW({"a", "b", "c"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100}),
  };

  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .values(rowType, data)
          .aggregate(
              {"a", "b"},
              {{0, 1}, {0, 2}},
              {"sum(c) as total"},
              "$grouping_set_id")
          .build(),
      "Grouping set index 2 is out of bounds");
}

TEST_F(PlanBuilderTest, groupingSetsDuplicateKeys) {
  auto rowType = ROW({"a", "b", "c"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100}),
  };

  VELOX_ASSERT_THROW(
      makePlanBuilder()
          .values(rowType, data)
          .aggregate(
              {"a", "a"}, {{0, 1}}, {"sum(c) as total"}, "$grouping_set_id")
          .build(),
      "Duplicate grouping key");
}

TEST_F(PlanBuilderTest, groupingSetsWithIndices) {
  auto rowType = ROW({"a", "b", "c", "d"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100, 1000}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .aggregate(
                      {"a", "b", "c"},
                      {{0, 1}, {0, 1, 2}},
                      {"sum(d) as total"},
                      "$grouping_set_id")
                  .build();

  EXPECT_THAT(
      plan->outputType()->names(),
      testing::ElementsAre("a", "b", "c", "total", "$grouping_set_id"));

  auto aggNode = std::dynamic_pointer_cast<const AggregateNode>(plan);
  ASSERT_NE(aggNode, nullptr);
  EXPECT_THAT(
      aggNode->groupingSets(),
      testing::ElementsAre(
          std::vector<int32_t>{0, 1}, std::vector<int32_t>{0, 1, 2}));
}

TEST_F(PlanBuilderTest, rollup) {
  auto rowType = ROW({"a", "b", "c"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .rollup({"a", "b"}, {"sum(c) as total"}, "$grouping_set_id")
                  .build();

  // Output should have: a, b (grouping keys), total, $grouping_set_id
  EXPECT_THAT(
      plan->outputType()->names(),
      testing::ElementsAre("a", "b", "total", "$grouping_set_id"));

  // Verify ROLLUP(a, b) expands to: [[0,1], [0], []]
  auto aggNode = std::dynamic_pointer_cast<const AggregateNode>(plan);
  ASSERT_NE(aggNode, nullptr);
  EXPECT_THAT(
      aggNode->groupingSets(),
      testing::ElementsAre(
          std::vector<int32_t>{0, 1},
          std::vector<int32_t>{0},
          std::vector<int32_t>{}));
}

TEST_F(PlanBuilderTest, cube) {
  auto rowType = ROW({"a", "b", "c"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100}),
  };

  auto plan = makePlanBuilder()
                  .values(rowType, data)
                  .cube({"a", "b"}, {"sum(c) as total"}, "$grouping_set_id")
                  .build();

  // Output should have: a, b (grouping keys), total, $grouping_set_id
  EXPECT_THAT(
      plan->outputType()->names(),
      testing::ElementsAre("a", "b", "total", "$grouping_set_id"));

  // Verify CUBE(a, b) expands to: [[0,1], [0], [1], []]
  auto aggNode = std::dynamic_pointer_cast<const AggregateNode>(plan);
  ASSERT_NE(aggNode, nullptr);
  EXPECT_THAT(
      aggNode->groupingSets(),
      testing::ElementsAre(
          std::vector<int32_t>{0, 1},
          std::vector<int32_t>{0},
          std::vector<int32_t>{1},
          std::vector<int32_t>{}));
}

TEST_F(PlanBuilderTest, cubeThreeKeys) {
  auto rowType = ROW({"a", "b", "c", "d"}, INTEGER());
  std::vector<Variant> data{
      Variant::row({1, 10, 100, 1000}),
  };

  auto plan =
      makePlanBuilder()
          .values(rowType, data)
          .cube({"a", "b", "c"}, {"sum(d) as total"}, "$grouping_set_id")
          .build();

  // Verify CUBE(a, b, c) expands to 2^3 = 8 grouping sets.
  auto aggNode = std::dynamic_pointer_cast<const AggregateNode>(plan);
  ASSERT_NE(aggNode, nullptr);
  EXPECT_THAT(
      aggNode->groupingSets(),
      testing::ElementsAre(
          std::vector<int32_t>{0, 1, 2},
          std::vector<int32_t>{0, 1},
          std::vector<int32_t>{0, 2},
          std::vector<int32_t>{0},
          std::vector<int32_t>{1, 2},
          std::vector<int32_t>{1},
          std::vector<int32_t>{2},
          std::vector<int32_t>{}));
}

namespace {
LogicalPlanNodePtr buildValues(
    const std::vector<std::string>& columns,
    const std::vector<std::vector<std::string>>& rows,
    bool enableCoercions = true) {
  auto context = DuckSql::context();
  if (enableCoercions) {
    context.coercer = &velox::TypeCoercer::defaults();
  }
  return PlanBuilder(context).values(columns, rows).build();
}
} // namespace

TEST_F(PlanBuilderTest, valuesTypeCoercion) {
  // Scalar: BIGINT + INTEGER → BIGINT, with nulls.
  VELOX_EXPECT_EQ_TYPES(
      buildValues(
          {"a", "b"},
          {{"CAST(123 AS bigint)", "CAST(1 AS integer)"},
           {"CAST(null AS integer)", "CAST(null AS bigint)"}})
          ->outputType(),
      ROW({"a", "b"}, {BIGINT(), BIGINT()}));

  // Progressive widening: INTEGER → BIGINT → DOUBLE.
  VELOX_EXPECT_EQ_TYPES(
      buildValues(
          {"x"},
          {{"CAST(1 AS integer)"},
           {"CAST(2 AS bigint)"},
           {"CAST(3.0 AS double)"}})
          ->outputType(),
      ROW("x", DOUBLE()));

  // Complex type with mixed-direction coercion per child.
  // MAP(INTEGER, DOUBLE) + MAP(BIGINT, REAL): key widens INT→BIGINT,
  // value widens REAL→DOUBLE. leastCommonSuperType picks direction per child.
  VELOX_EXPECT_EQ_TYPES(
      buildValues(
          {"x"},
          {{"MAP(ARRAY[CAST(1 AS integer)], ARRAY[CAST(1.0 AS double)])"},
           {"MAP(ARRAY[CAST(2 AS bigint)], ARRAY[CAST(2.0 AS real)])"}})
          ->outputType(),
      ROW({"x"}, {MAP(BIGINT(), DOUBLE())}));
}

TEST_F(PlanBuilderTest, valuesTypeCoercionErrors) {
  // Incompatible scalar types.
  VELOX_ASSERT_THROW(
      buildValues({"x"}, {{"true"}, {"CAST(123 AS bigint)"}}),
      "Incompatible types in VALUES row 2, column 1: "
      "expected BOOLEAN, got BIGINT");

  // Incompatible null types.
  VELOX_ASSERT_THROW(
      buildValues({"x"}, {{"CAST(null AS boolean)"}, {"CAST(null AS bigint)"}}),
      "Incompatible types in VALUES row 2, column 1: "
      "expected BOOLEAN, got BIGINT");

  // Incompatible complex types.
  VELOX_ASSERT_THROW(
      buildValues(
          {"x"}, {{"ARRAY[CAST(1 AS integer)]"}, {"MAP(ARRAY[1], ARRAY[2])"}}),
      "Incompatible types in VALUES row 2, column 1: "
      "expected ARRAY<INTEGER>, got MAP<BIGINT,BIGINT>");

  // Coercions disabled.
  VELOX_ASSERT_THROW(
      buildValues(
          {"x"},
          {{"CAST(null AS boolean)"}, {"CAST(null AS bigint)"}},
          /*enableCoercions=*/false),
      "All values should have equivalent types: BIGINT vs. ROW<x:BOOLEAN>");
}

namespace {
// Values with an INTEGER column 'a' and a null literal column, which types as
// UNKNOWN.
PlanBuilder makeValuesWithNull(bool enableCoercions = true) {
  auto context = DuckSql::context();
  if (enableCoercions) {
    context.coercer = &velox::TypeCoercer::defaults();
  }
  const std::vector<std::vector<std::string>> rows{
      {"CAST(1 AS integer)", "null"}};
  return PlanBuilder(context).values({"a", "n"}, rows);
}

PlanBuilder makeBooleanValues() {
  auto context = DuckSql::context();
  context.coercer = &velox::TypeCoercer::defaults();
  const std::vector<std::vector<std::string>> rows{{"true"}};
  return PlanBuilder(context).values({"m"}, rows);
}
} // namespace

TEST_F(PlanBuilderTest, predicateTypeCoercion) {
  auto plan = makeValuesWithNull().filter("n").build();
  EXPECT_EQ(*plan->as<FilterNode>()->predicate()->type(), *BOOLEAN());

  auto joinPlan =
      makeValuesWithNull().leftJoin(makeBooleanValues(), "n").build();
  EXPECT_EQ(*joinPlan->as<JoinNode>()->condition()->type(), *BOOLEAN());

  auto lateralPlan = makeValuesWithNull()
                         .lateralJoin(makeBooleanValues(), "n", JoinType::kLeft)
                         .build();
  EXPECT_EQ(
      *lateralPlan->as<LateralJoinNode>()->condition()->type(), *BOOLEAN());

  VELOX_ASSERT_THROW(
      makeValuesWithNull().filter("a"),
      "Filter predicate must be coercible to boolean: INTEGER");

  VELOX_ASSERT_THROW(
      makeValuesWithNull(/*enableCoercions=*/false).filter("n"),
      "Filter predicate must be boolean: UNKNOWN");
}

TEST_F(PlanBuilderTest, conjunctTypeCoercion) {
  auto plan = makeValuesWithNull().filter("n AND a = 1").build();

  const auto& predicate = plan->as<FilterNode>()->predicate();
  ASSERT_EQ(predicate->as<SpecialFormExpr>()->form(), SpecialForm::kAnd);
  for (const auto& input : predicate->inputs()) {
    EXPECT_EQ(*input->type(), *BOOLEAN()) << input->toString();
  }
}

TEST_F(PlanBuilderTest, fixedPoint) {
  auto context = DuckSql::context();
  context.standardFunctionNames =
      &::axiom::sql::presto::PrestoStandardFunctions::names();
  auto anchor = PlanBuilder(context).values(
      ROW("n", BIGINT()), std::vector<Variant>{Variant::row({1LL})});

  // A step may read the loop's state inside a lateral join's right side: for
  // each edge, the right side reads the state rows at the edge's source.
  auto edges = PlanBuilder(context).values(
      ROW({"src", "dst"}, BIGINT()),
      std::vector<Variant>{Variant::row({1LL, 2LL})});
  auto lateralStep = PlanBuilder(edges)
                         .lateralJoin(
                             PlanBuilder(
                                 context,
                                 /*allowAmbiguousOutputNames=*/false,
                                 edges.scope())
                                 .fixedPointState("t", anchor)
                                 .filter("n = src"),
                             /*condition=*/std::nullopt,
                             JoinType::kInner)
                         .project({"dst AS n"});
  EXPECT_NO_THROW(PlanBuilder(anchor).recursiveCte("t", lateralStep));

  // Convergence and bound.
  auto step =
      PlanBuilder(context).fixedPointState("t", anchor).project({"n + 1 as n"});
  auto converging = [&](const PlanBuilder& convergence,
                        int32_t maxIterations,
                        const std::vector<std::string>& keyColumns) {
    return PlanBuilder(anchor).iterateUntil(
        "t",
        step,
        convergence,
        maxIterations,
        /*failAtBound=*/false,
        keyColumns);
  };
  auto stateConvergence = [&](const std::vector<std::string>& projections) {
    return PlanBuilder(context)
        .fixedPointState("t", anchor)
        .aggregate({}, {"max(n) as m"})
        .project(projections);
  };

  VELOX_ASSERT_USER_THROW(
      converging(
          PlanBuilder(anchor)
              .aggregate({}, {"max(n) as m"})
              .project({"m >= 10"}),
          10,
          {}),
      "FixedPointNode convergence must contain at least one RecursiveReferenceNode named 't'");

  VELOX_ASSERT_USER_THROW(
      converging(stateConvergence({"m"}), 10, {}),
      "FixedPointNode convergence must produce a BOOLEAN column: BIGINT");

  VELOX_ASSERT_USER_THROW(
      converging(stateConvergence({"m > 0", "m > 1"}), 10, {}),
      "FixedPointNode convergence must produce one column");

  VELOX_ASSERT_USER_THROW(
      converging(stateConvergence({"m >= 10"}), 0, {}),
      "FixedPointNode maxIterations must be positive");

  VELOX_ASSERT_USER_THROW(
      PlanBuilder(anchor).iterateUntil(
          "t",
          PlanBuilder(context),
          stateConvergence({"m >= 10"}),
          10,
          false,
          {}),
      "iterateUntil requires a step plan");
  VELOX_ASSERT_USER_THROW(
      PlanBuilder(anchor).iterateUntil(
          "t", step, PlanBuilder(context), 10, false, {}),
      "iterateUntil requires a convergence plan");

  // A read of the state inside a subquery counts.
  EXPECT_NO_THROW(converging(
      PlanBuilder(context)
          .values(ROW({}), std::vector<Variant>{Variant::row({})})
          .project({Subquery(PlanBuilder(context)
                                 .fixedPointState("t", anchor)
                                 .filter("n > 10")
                                 .limit(1)
                                 .project({"n"})
                                 .planNode())
                        .isNull()}),
      10,
      {}));

  // A loop that replaces its state a fixed number of times.
  {
    auto iterating = std::dynamic_pointer_cast<const FixedPointNode>(
        PlanBuilder(anchor)
            .iterate("t", step, /*numIterations=*/20, /*keyColumns=*/{"n"})
            .planNode());
    EXPECT_EQ(iterating->outputMode(), FixedPointNode::OutputMode::kReplace);
    EXPECT_EQ(iterating->convergence(), nullptr);
    EXPECT_EQ(iterating->maxIterations(), 20);
    EXPECT_FALSE(iterating->failAtBound());
    EXPECT_THAT(
        iterating->keyColumns(),
        testing::ElementsAre(anchor.planNode()->outputType()->nameOf(0)));

    VELOX_ASSERT_USER_THROW(
        PlanBuilder(anchor).iterate("t", PlanBuilder(context), 20, {}),
        "iterate requires a step plan");
    VELOX_ASSERT_USER_THROW(
        PlanBuilder(anchor).iterate("t", step, 20, {"x"}),
        "Key column not found in the anchor: x");
  }

  // Key columns.
  auto keyed = std::dynamic_pointer_cast<const FixedPointNode>(
      converging(stateConvergence({"m >= 10"}), 10, {"n"}).planNode());
  EXPECT_THAT(
      keyed->keyColumns(),
      testing::ElementsAre(anchor.planNode()->outputType()->nameOf(0)));

  VELOX_ASSERT_USER_THROW(
      converging(stateConvergence({"m >= 10"}), 10, {"x"}),
      "Key column not found in the anchor: x");

  VELOX_ASSERT_USER_THROW(
      converging(stateConvergence({"m >= 10"}), 10, {"n", "n"}),
      "FixedPointNode key column appears more than once");

  VELOX_ASSERT_USER_THROW(
      std::make_shared<FixedPointNode>(
          "fp",
          "t",
          anchor.planNode(),
          step.planNode(),
          FixedPointNode::OutputMode::kAppend,
          /*convergence=*/nullptr,
          /*maxIterations=*/std::nullopt,
          /*failAtBound=*/true,
          std::vector<std::string>{anchor.planNode()->outputType()->nameOf(0)}),
      "FixedPointNode keyColumns require replace mode");
}

// An inner loop can start from the outer state, and its step and convergence
// read only its own state.
TEST_F(PlanBuilderTest, nestedFixedPoint) {
  // The first case builds this plan. Each other case changes where the inner
  // loop runs or which state one of its parts reads:
  //
  //   outer = VALUES (0, 1) AS t(key, val);
  //   for (i = 0; i < 2; ++i) {
  //     inner = outer;
  //     for (j = 0; j < 5; ++j) {
  //       inner = SELECT key, val + 1 AS val FROM inner;
  //       if (SELECT max(val) >= 3 FROM inner) break;
  //     }
  //     outer = inner;
  //   }
  auto outerAnchor = PlanBuilder(context_).values(
      ROW({"key", "val"}, BIGINT()),
      std::vector<Variant>{Variant::row({0LL, 1LL})});
  // Both loops' states have the outer anchor's columns.
  auto read = [&](const std::string& state) {
    return PlanBuilder(context_).fixedPointState(state, outerAnchor);
  };
  // The inner loop above, whose anchor, step and convergence read the given
  // states.
  auto innerLoop = [&](const std::string& anchorState,
                       const std::string& stepState,
                       const std::string& convergenceState) {
    return read(anchorState)
        .iterateUntil(
            "inner",
            read(stepState).project({"key", "val + 1 AS val"}),
            read(convergenceState)
                .aggregate({}, {"max(val) AS m"})
                .project({"m >= 3"}),
            /*maxIterations=*/5,
            /*failAtBound=*/false,
            /*keyColumns=*/{});
  };
  auto outerLoop = [&](const PlanBuilder& inner) {
    return PlanBuilder(outerAnchor)
        .iterate("outer", inner, /*numIterations=*/2, /*keyColumns=*/{});
  };

  EXPECT_NO_THROW(outerLoop(innerLoop("outer", "inner", "inner")));

  // The inner loop can also run in the outer convergence.
  EXPECT_NO_THROW(PlanBuilder(outerAnchor)
                      .iterateUntil(
                          "outer",
                          read("outer").project({"key", "val + 1 AS val"}),
                          innerLoop("outer", "inner", "inner")
                              .aggregate({}, {"max(val) AS m"})
                              .project({"m >= 3"}),
                          /*maxIterations=*/2,
                          /*failAtBound=*/false,
                          /*keyColumns=*/{}));

  // The inner anchor reads only the outer state.
  VELOX_ASSERT_USER_THROW(
      outerLoop(innerLoop("elsewhere", "inner", "inner")),
      "(elsewhere vs. outer) RecursiveReferenceNode names an unknown fixed-point state");

  // The inner step and convergence read only the inner state.
  VELOX_ASSERT_USER_THROW(
      outerLoop(innerLoop("outer", "outer", "inner")),
      "(outer vs. inner) RecursiveReferenceNode names an unknown fixed-point state");
  VELOX_ASSERT_USER_THROW(
      outerLoop(innerLoop("outer", "inner", "outer")),
      "(outer vs. inner) RecursiveReferenceNode names an unknown fixed-point state");
}

} // namespace
} // namespace facebook::axiom::logical_plan
