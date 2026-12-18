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

#include "axiom/logical_plan/TableFunction.h"
#include <gtest/gtest.h>
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/connectors/tests/TestConnectorContext.h"
#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/logical_plan/DuckSql.h"
#include "axiom/logical_plan/tests/TestTableFunctions.h"
#include "axiom/sql/presto/tests/LogicalPlanMatcher.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/core/QueryCtx.h"

using namespace facebook::velox;

namespace facebook::axiom::logical_plan {
namespace {

// Tests what binding a call checks and rejects. Calls that bind are optimized
// and executed in axiom/optimizer/tests.
class TableFunctionTest : public testing::Test {
 public:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  void SetUp() override {
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();

    connector_ = std::make_shared<connector::TestConnector>(kConnectorId);
    velox::connector::ConnectorRegistry::global().insert(
        kConnectorId, connector_);
    connector::ConnectorMetadataRegistry::global().insert(
        kConnectorId, connector_->metadata());
    connector_->addTable("t", ROW({"a", "b"}, BIGINT()));
    connector_->addTable("s", ROW({"a", "b"}, {INTEGER(), VARCHAR()}));

    registry_ = test::TestTableFunctions::makePrestoRegistry();
    context_.connectorContext = connector::makeTestContext(kConnectorId);
    context_.coercer = &TypeCoercer::defaults();
    context_.tableFunctions = registry_;
    context_.constantEvaluator =
        ExprResolver::makeConstantEvaluator(core::QueryCtx::create());
  }

  void TearDown() override {
    connector::ConnectorMetadataRegistry::global().erase(kConnectorId);
    velox::connector::ConnectorRegistry::global().erase(kConnectorId);
  }

 protected:
  static constexpr auto kConnectorId = "test";

  // Plans a scan of 'table' with 'projections' on top.
  TableFunctionCall::Argument::TablePlanner planner(
      std::string table,
      std::vector<std::string> projections) {
    return
        [this, table = std::move(table), projections = std::move(projections)] {
          auto builder = PlanBuilder(context_).tableScan(table);
          if (!projections.empty()) {
            builder.project(projections);
          }
          return builder;
        };
  }

  // Registers a function of 'signatures' and 'expand' under 'name'.
  void registerFunction(
      std::string_view name,
      std::vector<TableFunctionSignature::Builder> signatures,
      TableFunction::Expander expand) {
    test::TestTableFunctions::registerFunction(
        *registry_, name, std::move(signatures), std::move(expand));
  }

  // Registers a function of one signature.
  void registerFunction(
      std::string_view name,
      TableFunctionSignature::Builder signature,
      TableFunction::Expander expand) {
    test::TestTableFunctions::registerFunction(
        *registry_, name, std::move(signature), std::move(expand));
  }

  // Calls 'name' with 'arguments'.
  LogicalPlanNodePtr call(
      std::string name,
      std::vector<TableFunctionCall::Argument> arguments) {
    return PlanBuilder(context_)
        .tableFunction(
            {.name = std::move(name), .arguments = std::move(arguments)})
        .build();
  }

  PlanBuilder::Context context_{DuckSql::context(
      kConnectorId,
      std::string{connector::TestConnector::kDefaultSchema})};
  std::shared_ptr<TableFunctionRegistry> registry_;
  std::shared_ptr<connector::TestConnector> connector_;
};

TEST_F(TableFunctionTest, invalidArguments) {
  const auto input = planner("t", {"b AS k", "a"});
  const auto five = Lit(int64_t{5});

  VELOX_ASSERT_USER_THROW(
      call("missing", {}), "Table function not found: missing");
  VELOX_ASSERT_USER_THROW(
      call("above_then_all", {}), "Missing argument: above_then_all(input)");
  VELOX_ASSERT_USER_THROW(
      call(
          "above_then_all",
          {{.value = input}, {.name = "limit", .value = five}}),
      "Unknown argument: above_then_all(limit)");
  VELOX_ASSERT_USER_THROW(
      call(
          "above_then_all",
          {{.name = "threshold", .value = five}, {.value = input}}),
      "Positional argument must not follow a named one: above_then_all");
  VELOX_ASSERT_USER_THROW(
      call(
          "above_then_all",
          {{.value = input}, {.name = "input", .value = input}}),
      "Argument passed twice: above_then_all(input)");
  VELOX_ASSERT_USER_THROW(
      call(
          "above_then_all",
          {{.value = input}, {.value = five}, {.value = five}}),
      "Too many arguments: above_then_all");
  VELOX_ASSERT_USER_THROW(
      call("above_then_all", {{.value = five}}),
      "Argument must be a table: above_then_all(input)");
  VELOX_ASSERT_USER_THROW(
      call("above_then_all", {{.value = input}, {.value = input}}),
      "Argument must be a constant: above_then_all(threshold)");
  VELOX_ASSERT_USER_THROW(
      call(
          "above_then_all",
          {{.value = input},
           {.value = Lit(Variant::null(TypeKind::BIGINT), BIGINT())}}),
      "Argument must not be NULL: above_then_all(threshold)");

  // A constant argument must fold to a constant.
  const auto threshold = [&](const std::string& sql) {
    return call(
        "above_then_all", {{.value = input}, {.value = DuckSql::parse(sql)}});
  };
  VELOX_ASSERT_USER_THROW(
      threshold("k"), "Argument must not read a column: above_then_all(#2): k");
  VELOX_ASSERT_USER_THROW(
      threshold("cast(rand() * 10 as bigint)"),
      "Argument must fold to a constant: above_then_all(#2)");
  VELOX_ASSERT_USER_THROW(
      threshold("1 / 0"),
      "Argument must fold to a constant: above_then_all(#2): divide(1, 0)");
  context_.failFunction = "fail";
  VELOX_ASSERT_USER_THROW(
      threshold("1 / 0"),
      "Argument must fold to a constant: above_then_all(#2): CAST(fail(division by zero) AS BIGINT)");
  context_.failFunction.clear();
  VELOX_ASSERT_USER_THROW(
      call("above_then_all", {{.value = input}, {.value = Lit("high")}}),
      "Arguments do not match the signature: above_then_all(input table(k bigint)");
  VELOX_ASSERT_USER_THROW(
      call(
          "above_then_all",
          {{.value = planner("t", {"cast(b AS varchar) AS k"})}}),
      "Arguments do not match the signature: above_then_all(input table(k bigint)");
  VELOX_ASSERT_USER_THROW(
      call("above_then_all", {{.value = planner("t", {})}}),
      "Cannot resolve column: k");

  // The number of columns of a table of unnamed fields.
  VELOX_ASSERT_USER_THROW(
      call("row_sum", {{.value = planner("t", {"a"})}}),
      "Table argument must have exactly 2 columns: row_sum(input)");

  // An error planning a table argument is reported as is, also for a function
  // of several signatures.
  VELOX_ASSERT_USER_THROW(
      call("repeat", {{.value = planner("t", {"x"})}}),
      "Cannot resolve column: x");

  // A call that matches none of the signatures fails.
  VELOX_ASSERT_USER_THROW(
      call("sequence", {}),
      "Arguments match none of the signatures: sequence(stop bigint) -> "
      "table(sequential_number bigint); sequence(start bigint, stop bigint, step "
      "bigint = 1) -> table(sequential_number bigint)");

  // Without a coercer, types must match exactly.
  context_.coercer = nullptr;
  VELOX_ASSERT_USER_THROW(
      call(
          "above_then_all",
          {{.value = planner("s", {"a AS k"})}, {.value = Lit(int32_t{5})}}),
      "Arguments do not match the signature: above_then_all(input table(k bigint)");
  context_.coercer = &TypeCoercer::defaults();

  // A type variable keeps its constraint: an orderable one rejects a MAP.
  registerFunction(
      "ordered",
      TableFunctionSignature::Builder()
          .orderableTypeVariable("T")
          .table("input", "row(k T)")
          .outputType("row(k T)"),
      [](const TableFunctionArguments& arguments) {
        return arguments.table("input");
      });
  VELOX_ASSERT_USER_THROW(
      call(
          "ordered",
          {{.value = planner("t", {"map(array[a], array[b]) AS k"})}}),
      "Arguments do not match the signature: ordered(input table(k T))");

  // Arguments that match two signatures equally well are ambiguous.
  const auto signature = [](std::string parameter) {
    return TableFunctionSignature::Builder()
        .constant(std::move(parameter), "bigint")
        .outputType("row(x bigint)");
  };
  registerFunction(
      "twin",
      {signature("x"), signature("y")},
      [](const TableFunctionArguments& arguments) {
        return arguments.newPlan();
      });
  VELOX_ASSERT_USER_THROW(
      call("twin", {{.value = five}}),
      "Arguments match more than one signature: twin(x bigint)");
}

// The call plans a table argument once per read: binding's plan is the first.
TEST_F(TableFunctionTest, plannerCalls) {
  const auto numCalls = [&](std::string name) {
    int numPlans = 0;
    TableFunctionCall::Argument::TablePlanner input = [&] {
      ++numPlans;
      return planner("t", {"b AS k", "a"})();
    };
    call(std::move(name), {{.value = std::move(input)}});
    return numPlans;
  };
  EXPECT_EQ(numCalls("above_then_all"), 2);
  EXPECT_EQ(numCalls("row_sum"), 1);
}

// A constant argument, any expression that folds to a constant, reaches the
// function as a literal of the bound type. A default has its parameter's type,
// or its own when that type uses a variable.
TEST_F(TableFunctionTest, constantTypes) {
  const auto expand = [](const TableFunctionArguments& arguments) {
    return arguments.newPlan()
        .values(
            ROW("one", BIGINT()),
            std::vector<Variant>{Variant::row({int64_t{1}})})
        .project({arguments.constant("x").as("x")});
  };

  registerFunction(
      "scaled",
      TableFunctionSignature::Builder()
          .constant("x", "decimal(10, 2)", Variant(int64_t{150}))
          .outputType("row(x decimal(10, 2))"),
      expand);

  registerFunction(
      "echo",
      TableFunctionSignature::Builder()
          .typeVariable("T")
          .constant("x", "T", Variant(int64_t{7}))
          .outputType("row(x T)"),
      expand);

  const auto decimal = [](int64_t unscaled, const TypePtr& type) {
    return Lit(Variant(unscaled), type);
  };

  // Expects a call of 'name' with 'arguments' to project 'expected', in SQL.
  const auto expectConstant =
      [&](std::string name,
          std::vector<TableFunctionCall::Argument> arguments,
          const std::string& expected) {
        SCOPED_TRACE(expected);
        const auto plan = PlanBuilder(context_)
                              .tableFunction(
                                  {.name = std::move(name),
                                   .arguments = std::move(arguments)})
                              .planNode();
        AXIOM_ASSERT_LOGICAL_PLAN(
            plan,
            test::LogicalPlanMatcherBuilder()
                .values()
                .project({expected}, {.parseDecimalAsDouble = false})
                .build());
      };

  expectConstant("scaled", {}, "1.50");
  expectConstant("scaled", {{.value = decimal(125, DECIMAL(10, 2))}}, "1.25");
  expectConstant("scaled", {{.value = decimal(15, DECIMAL(4, 1))}}, "1.50");
  expectConstant("echo", {}, "7");
  expectConstant("echo", {{.value = DuckSql::parse("3 + 4")}}, "7");
}

TEST_F(TableFunctionTest, hints) {
  // The hints the last call's expander read: 'a', or 'none'; 'b', or 'unset';
  // and 'c' as a bool, or false.
  std::tuple<std::string, std::string, bool> read;
  const auto expand = [&](const TableFunctionArguments& arguments) {
    read = {
        arguments.hint("a").value_or("none"),
        arguments.hint("b", "unset"),
        arguments.boolHint("c", false)};
    return arguments.newPlan().emptyValues(ROW("a", VARCHAR()));
  };
  const auto output = "row(a varchar)";

  registerFunction(
      "known",
      TableFunctionSignature::Builder()
          .withHints({"a", "b", "c"})
          .outputType(output),
      expand);
  registerFunction(
      "open",
      TableFunctionSignature::Builder().withHints().outputType(output),
      expand);

  const auto hints = [](std::string_view map) {
    return TableFunctionCall::Argument{
        .name = std::string(TableFunctionSignature::kHints),
        .value = DuckSql::parse(std::string(map))};
  };

  // Expects a call of 'name' with 'arguments' to read 'a', 'b' and 'c'.
  const auto expectHints =
      [&](std::string name,
          std::vector<TableFunctionCall::Argument> arguments,
          const std::string& a,
          const std::string& b,
          bool c) {
        SCOPED_TRACE(fmt::format("{}: {}, {}, {}", name, a, b, c));
        read = {};
        call(std::move(name), std::move(arguments));
        EXPECT_EQ(read, std::make_tuple(a, b, c));
      };

  expectHints("known", {}, "none", "unset", false);
  expectHints("known", {hints("map(['a'], ['x'])")}, "x", "unset", false);
  expectHints("known", {hints("map(['a', 'b'], ['x', 'y'])")}, "x", "y", false);
  expectHints("known", {hints("map(['c'], ['true'])")}, "none", "unset", true);
  expectHints(
      "known", {hints("map(['c'], ['false'])")}, "none", "unset", false);
  expectHints(
      "open", {hints("map(['b', 'd'], ['y', 'z'])")}, "none", "y", false);

  VELOX_ASSERT_USER_THROW(
      call("known", {hints("map(['d'], ['z'])")}), "Unknown hint: known(d)");
  VELOX_ASSERT_USER_THROW(
      call("known", {hints("map(['a'], [cast(null as varchar)])")}),
      "Hint value must not be NULL: known(a)");
  VELOX_ASSERT_USER_THROW(
      call("known", {hints("cast(null as map(varchar, varchar))")}),
      "Argument must not be NULL: known(hints)");
  VELOX_ASSERT_USER_THROW(
      call("known", {hints("map(['c'], ['yes'])")}),
      "Hint must be 'true' or 'false': known(c): yes");

  // The function reads a hint its signature does not accept.
  registerFunction(
      "misread",
      TableFunctionSignature::Builder().withHints({"a"}).outputType(output),
      expand);
  VELOX_ASSERT_THROW(
      call("misread", {}), "Hint not accepted by the signature: misread(b)");

  // The function reads a hint, but its signature has none.
  registerFunction(
      "no-hints", TableFunctionSignature::Builder().outputType(output), expand);
  VELOX_ASSERT_THROW(call("no-hints", {}), "Signature has no hints parameter");
}

// A table argument whose columns need a coercion is cast to its bound types,
// also when the columns bind one type variable.
TEST_F(TableFunctionTest, tableCoercion) {
  VELOX_EXPECT_EQ_TYPES(
      call("above_then_all", {{.value = planner("s", {"a AS k"})}})
          ->outputType(),
      ROW("k", BIGINT()));

  registerFunction(
      "first",
      TableFunctionSignature::Builder()
          .typeVariable("T")
          .table("input", "row(x T, y T)")
          .outputType("row(x T)"),
      [](const TableFunctionArguments& arguments) {
        return arguments.table("input").project({"x"});
      });
  VELOX_EXPECT_EQ_TYPES(
      call(
          "first",
          {{.value = planner("t", {"cast(a AS integer) AS x", "b AS y"})}})
          ->outputType(),
      ROW("x", BIGINT()));
}

// A planner may return a plan that resolves columns by ID.
TEST_F(TableFunctionTest, plannerColumnsById) {
  const auto plan = call(
      "above_then_all",
      {{.value = [&] { return planner("t", {"b AS k"})().byColumnId(); }}});
  VELOX_EXPECT_EQ_TYPES(plan->outputType(), ROW("k", BIGINT()));
}

TEST_F(TableFunctionTest, invalidCall) {
  VELOX_ASSERT_USER_THROW(
      PlanBuilder(context_).tableScan("t").tableFunction({.name = "sequence"}),
      "Table function call must be the leaf node");

  context_.tableFunctions = nullptr;
  VELOX_ASSERT_USER_THROW(
      call("sequence", {}), "Table function calls are not supported: sequence");
}

// A function must return exactly its declared output columns.
TEST_F(TableFunctionTest, outputMismatch) {
  registerFunction(
      "renamed",
      TableFunctionSignature::Builder()
          .table("input", "row(k bigint)")
          .outputType("row(k bigint)"),
      [](const TableFunctionArguments& arguments) {
        return arguments.table("input").project({"k AS j"});
      });
  VELOX_ASSERT_THROW(
      call("renamed", {{.value = planner("t", {"b AS k"})}}),
      "Table function returned the wrong columns: renamed returned "
      "ROW<j:BIGINT>, expected ROW<k:BIGINT>");
}

TEST_F(TableFunctionTest, invalidSignature) {
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .constant("", "integer")
          .outputType("row(n integer)")
          .build(),
      "Parameter name is empty");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .constant("n", "integer")
          .constant("n", "bigint")
          .outputType("row(n integer)")
          .build(),
      "Duplicate parameter: n");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder().typeVariable("T").typeVariable("T"),
      "Variable T declared twice");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .typeVariable("T")
          .constant("n", "integer")
          .outputType("row(k T)")
          .build(),
      "Some type variables are not used in the inputs");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .table("input", "bigint")
          .outputType("row(a bigint)")
          .build(),
      "Table parameter must be a row whose fields are all named or all "
      "unnamed: input bigint");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .table("input", "row(a bigint, bigint)")
          .outputType("row(a bigint)")
          .build(),
      "Table parameter must be a row whose fields are all named or all "
      "unnamed: input row(a bigint,bigint)");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder().constant("n", "integer").build(),
      "Table function signature must have an output type");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .constant("n", "integer", Variant::null(TypeKind::INTEGER))
          .outputType("row(n integer)")
          .build(),
      "Default of a non-nullable parameter must not be NULL: n");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .constant("n", "integer", Variant("one"))
          .outputType("row(n integer)")
          .build(),
      "Default must be a value of the parameter's type: n INTEGER");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .constant("n", "integer")
          .outputType("integer")
          .build(),
      "Output type must be a row of named fields: integer");

  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .constant("hints", "integer", Variant(1))
          .outputType("row(a bigint)")
          .build(),
      "Hints parameter must be of type map(varchar,varchar): integer");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .nullableConstant("hints", "map(varchar, varchar)", Variant::map({}))
          .outputType("row(a bigint)")
          .build(),
      "Hints parameter must not be nullable");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .constant("hints", "map(varchar, varchar)")
          .outputType("row(a bigint)")
          .build(),
      "Hints parameter must have a default");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .constant(
              "hints",
              "map(varchar, varchar)",
              Variant::map({{Variant("a"), Variant("b")}}))
          .outputType("row(a bigint)")
          .build(),
      "Hints parameter's default must be an empty map");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .table("hints", "row(a bigint)")
          .outputType("row(a bigint)")
          .build(),
      "Hints parameter must be a constant");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .withHints({"a", "a"})
          .outputType("row(a bigint)")
          .build(),
      "Duplicate hint: a");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .withHints({""})
          .outputType("row(a bigint)")
          .build(),
      "Hint name is empty");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature::Builder()
          .withHints()
          .withHints()
          .outputType("row(a bigint)")
          .build(),
      "Duplicate parameter: hints");
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature(
          {},
          {},
          exec::parseTypeSignature("row(a bigint)"),
          std::vector<std::string>{"a"}),
      "Hint names require a hints parameter");

  // The builder cannot give a table a default, but the constructor checks.
  VELOX_ASSERT_USER_THROW(
      TableFunctionSignature(
          {},
          {{.name = "input",
            .kind = TableFunctionSignature::Parameter::Kind::kTable,
            .type = exec::parseTypeSignature("row(a bigint)"),
            .nullable = true,
            .defaultValue = std::nullopt}},
          exec::parseTypeSignature("row(a bigint)"),
          /*hintNames=*/std::nullopt),
      "Table parameter must not be nullable or have a default: input");
}

TEST_F(TableFunctionTest, registry) {
  const auto& function = *registry_->find("above_then_all");
  TableFunctionRegistry registry;
  EXPECT_TRUE(registry.registerFunction(
      std::vector<std::string>{"above", "above_then_all"}, function));
  EXPECT_NE(registry.find("above"), nullptr);
  EXPECT_EQ(registry.find("above"), registry.find("above_then_all"));
  EXPECT_EQ(registry.find("other"), nullptr);

  // A taken name registers none of the names.
  EXPECT_FALSE(registry.registerFunction(
      std::vector<std::string>{"other", "above"}, function));
  EXPECT_EQ(registry.find("other"), nullptr);

  auto unowned = function;
  unowned.metadata.owner.clear();
  VELOX_ASSERT_USER_THROW(
      registry.registerFunction("unowned", std::move(unowned)),
      "Table function must have an owner: unowned");
  auto noSignature = function;
  noSignature.signatures.clear();
  VELOX_ASSERT_USER_THROW(
      registry.registerFunction("none", std::move(noSignature)),
      "Table function must have a signature: none");
  auto noExpander = function;
  noExpander.expand = nullptr;
  VELOX_ASSERT_USER_THROW(
      registry.registerFunction("none", std::move(noExpander)),
      "Table function must have an expander: none");
  VELOX_ASSERT_USER_THROW(
      registry.registerFunction(std::vector<std::string>{}, function),
      "Table function must have a name");
  VELOX_ASSERT_USER_THROW(
      registry.registerFunction(
          std::vector<std::string>{"twice", "twice"}, function),
      "Duplicate alias of table function: twice");
}

} // namespace
} // namespace facebook::axiom::logical_plan
