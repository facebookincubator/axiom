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

#include "axiom/logical_plan/tests/TestTableFunctions.h"

#include "axiom/sql/table_functions/ConnectedComponents.h"

namespace facebook::axiom::logical_plan::test {
using namespace velox;

// static
void TestTableFunctions::registerFunction(
    TableFunctionRegistry& registry,
    std::string_view name,
    std::vector<TableFunctionSignature::Builder> signatures,
    TableFunction::Expander expand) {
  TableFunction function{
      .expand = std::move(expand),
      .metadata = {.owner = "test"},
  };
  for (auto& signature : signatures) {
    function.signatures.push_back(signature.build());
  }
  VELOX_CHECK(registry.registerFunction(name, std::move(function)));
}

// static
void TestTableFunctions::registerFunction(
    TableFunctionRegistry& registry,
    std::string_view name,
    TableFunctionSignature::Builder signature,
    TableFunction::Expander expand) {
  registerFunction(
      registry,
      name,
      std::vector<TableFunctionSignature::Builder>{std::move(signature)},
      std::move(expand));
}

namespace {

// The names of the scalar functions the expanders call, in one dialect. Keep
// alphabetically sorted.
struct FunctionNames {
  std::string equal;
  std::string greaterThan;
  std::string plus;
  std::string repeat;
};

const FunctionNames kPrestoNames{
    .equal = "eq",
    .greaterThan = "gt",
    .plus = "plus",
    .repeat = "repeat",
};

const FunctionNames kSparkNames{
    .equal = "equalto",
    .greaterThan = "greaterthan",
    .plus = "add",
    .repeat = "array_repeat",
};

// Registers the functions in 'registry', with expansions that call 'names'.
void registerAll(TableFunctionRegistry& registry, const FunctionNames& names) {
  TestTableFunctions::registerFunction(
      registry,
      "above_then_all",
      TableFunctionSignature::Builder()
          .table("input", "row(k bigint)")
          .constant("threshold", "bigint", Variant(int64_t{0}))
          .outputType("row(k bigint)"),
      [names](const TableFunctionArguments& arguments) {
        return arguments.table("input")
            .filter(Call(
                names.greaterThan, Col("k"), arguments.constant("threshold")))
            .unionAll(arguments.table("input"));
      });

  TestTableFunctions::registerFunction(
      registry,
      "row_sum",
      TableFunctionSignature::Builder()
          .table("input", "row(bigint, bigint)")
          .outputType("row(total bigint)"),
      [names](const TableFunctionArguments& arguments) {
        return arguments.table("input").project(
            {Call(names.plus, Col("c0"), Col("c1")).as("total")});
      });

  TestTableFunctions::registerFunction(
      registry,
      "repeat",
      {
          TableFunctionSignature::Builder()
              .typeVariable("T")
              .table("input", "row(k T)")
              .constant("count", "integer")
              .outputType("row(k array(T))"),
          TableFunctionSignature::Builder()
              .typeVariable("T")
              .table("input", "row(k T, count integer)")
              .outputType("row(k array(T))"),
      },
      [names](const TableFunctionArguments& arguments) {
        const auto count = arguments.constant("count", Col("count"));
        return arguments.table("input").project(
            {Call(names.repeat, Col("k"), count).as("k")});
      });

  TestTableFunctions::registerFunction(
      registry,
      "sequence",
      {
          TableFunctionSignature::Builder()
              .constant("stop", "bigint")
              .outputType("row(sequential_number bigint)"),
          TableFunctionSignature::Builder()
              .constant("start", "bigint")
              .constant("stop", "bigint")
              .constant("step", "bigint", Variant(int64_t{1}))
              .outputType("row(sequential_number bigint)"),
      },
      [](const TableFunctionArguments& arguments) {
        const auto start = arguments.constant("start", Lit(int64_t{1}));
        const auto step = arguments.constant("step", Lit(int64_t{1}));
        return arguments.newPlan()
            .values(
                ROW("one", BIGINT()),
                std::vector<Variant>{Variant::row({int64_t{1}})})
            .project({Call("sequence", start, arguments.constant("stop"), step)
                          .as("numbers")})
            .unnest({Col("numbers").unnestAs("sequential_number")})
            .project({Col("sequential_number")});
      });

  TestTableFunctions::registerFunction(
      registry,
      "reachable",
      TableFunctionSignature::Builder()
          .table("edges", "row(src bigint, dst bigint)")
          .constant("source", "bigint")
          .outputType("row(vertex bigint)"),
      [names](const TableFunctionArguments& arguments) {
        static constexpr auto kReached = "reached";
        auto anchor = arguments.newPlan()
                          .values(
                              ROW("one", BIGINT()),
                              std::vector<Variant>{Variant::row({int64_t{1}})})
                          .project({arguments.constant("source").as("vertex")});
        auto step =
            arguments.newPlan()
                .fixedPointState(kReached, anchor)
                .as("r")
                .innerJoin(
                    arguments.table("edges").as("e"),
                    Call(names.equal, QCol("r", "vertex"), QCol("e", "src")))
                .project({QCol("e", "dst").as("vertex")});
        anchor.recursiveCte(kReached, step).distinct();
        return anchor;
      });
}

} // namespace

// static
void TestTableFunctions::registerPrestoFunctions(
    TableFunctionRegistry& registry) {
  registerAll(registry, kPrestoNames);
  VELOX_CHECK(
      ::axiom::sql::ConnectedComponents::registerPresto(
          registry, ::axiom::sql::ConnectedComponents::kName));
}

// static
void TestTableFunctions::registerSparkFunctions(
    TableFunctionRegistry& registry) {
  registerAll(registry, kSparkNames);
  VELOX_CHECK(
      ::axiom::sql::ConnectedComponents::registerSpark(
          registry, ::axiom::sql::ConnectedComponents::kName));
}

// static
std::shared_ptr<TableFunctionRegistry>
TestTableFunctions::makePrestoRegistry() {
  auto registry = std::make_shared<TableFunctionRegistry>();
  registerPrestoFunctions(*registry);
  return registry;
}

// static
std::shared_ptr<TableFunctionRegistry> TestTableFunctions::makeSparkRegistry() {
  auto registry = std::make_shared<TableFunctionRegistry>();
  registerSparkFunctions(*registry);
  return registry;
}

} // namespace facebook::axiom::logical_plan::test
