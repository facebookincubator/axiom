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
#include "axiom/sql/table_functions/ConnectedComponents.h"

#include <functional>

#include "axiom/logical_plan/PlanBuilder.h"

namespace axiom::sql {
namespace {

using namespace facebook::axiom::logical_plan;

// The names of the scalar functions the expansion calls, in one dialect. Keep
// alphabetically sorted.
struct FunctionNames {
  std::string arrayConstructor;
  std::string countIf;
  std::string equal;
  std::string isNull;
  std::string least;
  std::string lessThan;
  std::string logicalNot;
  std::string min;
};

// Reads the labels, the state of the function's loop, under 'alias'.
using LabelReader = std::function<PlanBuilder(std::string_view alias)>;

// The edges with both endpoints set. A vertex is the loop's key, which must not
// be null, so an edge with a null endpoint is ignored.
PlanBuilder edges(
    const TableFunctionArguments& arguments,
    const FunctionNames& names) {
  const auto isNotNull = [&](std::string_view column) {
    return Call(names.logicalNot, Call(names.isNull, Col(column)));
  };
  return arguments.table("edges")
      .filter(isNotNull("src"))
      .filter(isNotNull("dst"));
}

// The smallest label each vertex receives: a changed vertex sends its label to
// each neighbor and to the neighbor's label, when the label is smaller.
PlanBuilder messages(
    const TableFunctionArguments& arguments,
    const FunctionNames& names,
    const LabelReader& labels) {
  return labels("n")
      .filter(QCol("n", "changed"))
      .innerJoin(
          // Each edge in both directions, once.
          edges(arguments, names)
              .unionAll(
                  edges(arguments, names)
                      .project({Col("dst").as("src"), Col("src").as("dst")}))
              .distinct()
              .as("e"),
          Call(names.equal, QCol("n", "vertex"), QCol("e", "src")))
      .filter(Call(names.lessThan, QCol("n", "label"), QCol("e", "dst")))
      // Only the smallest label sent to a neighbor can lower its label or its
      // label's label, so each neighbor gets one message.
      .aggregate(
          {QCol("e", "dst").as("dst")},
          {Call(names.min, QCol("n", "label")).as("label")})
      .as("s")
      .innerJoin(
          labels("d"), Call(names.equal, QCol("s", "dst"), QCol("d", "vertex")))
      .filter(Call(names.lessThan, QCol("s", "label"), QCol("d", "label")))
      .unnest(
          {Call(names.arrayConstructor, QCol("s", "dst"), QCol("d", "label"))
               .unnestAs("target")})
      .aggregate(
          {Col("target")}, {Call(names.min, QCol("s", "label")).as("label")})
      .as("m");
}

// The new labels: each vertex takes the smaller of the smallest label it
// receives (hooking) and the label of its label at the start of the iteration
// (pointer jumping). A label that is its own label, a root, jumps nowhere, so
// the jump reads only the other labels, and a vertex whose label is a root
// keeps its label. The labels converge to one per component, so after the
// first iterations a worker's vertices share few labels: shipping each of them
// once per worker moves few rows, and most of them are roots, which send
// nothing back. 'forceShipKeys' makes the jump ship its keys; otherwise the
// optimizer chooses, by cost.
PlanBuilder step(
    const FunctionNames& names,
    const LabelReader& labels,
    const PlanBuilder& messages,
    bool forceShipKeys) {
  std::vector<std::pair<std::string, std::string>> jumpHints;
  if (forceShipKeys) {
    jumpHints.emplace_back(
        std::string(JoinNode::kDistribution),
        std::string(JoinNode::kShipLeftKeys));
  }
  return labels("v")
      .leftJoin(
          messages, Call(names.equal, QCol("v", "vertex"), QCol("m", "target")))
      .leftJoin(
          labels("j").filter(
              Call(names.lessThan, QCol("j", "label"), QCol("j", "vertex"))),
          Call(names.equal, QCol("v", "label"), QCol("j", "vertex")),
          std::move(jumpHints))
      .project(
          {QCol("v", "vertex").as("vertex"),
           Call(
               names.least,
               Call("coalesce", QCol("j", "label"), QCol("v", "label")),
               Call("coalesce", QCol("m", "label"), QCol("v", "label")))
               .as("label"),
           QCol("v", "label").as("previous")})
      .project(
          {Col("vertex"),
           Col("label"),
           Call(names.lessThan, Col("label"), Col("previous")).as("changed")});
}

// The hint that says whether the jump join must ship its keys.
constexpr std::string_view kForceShipKeys{"force_ship_keys"};

// Expands the function: each vertex's label starts as the vertex, and
// each iteration hooks and jumps until no label changes.
PlanBuilder expand(
    const TableFunctionArguments& arguments,
    const FunctionNames& names) {
  auto anchor =
      edges(arguments, names)
          .project({Col("src").as("vertex")})
          .unionAll(edges(arguments, names).project({Col("dst").as("vertex")}))
          .distinct()
          .project(
              {Col("vertex"),
               Col("vertex").as("label"),
               Lit(true).as("changed")});

  static constexpr auto kLabels = "labels";
  const LabelReader labels = [&](std::string_view alias) {
    return arguments.newPlan().fixedPointState(kLabels, anchor).as(alias);
  };

  auto convergence =
      labels("c")
          .aggregate(
              {}, {Call(names.countIf, Col("changed")).as("num_changed")})
          .project({Call(names.equal, Col("num_changed"), Lit(int64_t{0}))});

  return anchor
      .iterateUntil(
          kLabels,
          step(
              names,
              labels,
              messages(arguments, names, labels),
              arguments.boolHint(kForceShipKeys, false)),
          convergence,
          /*maxIterations=*/100,
          /*failAtBound=*/true,
          /*keyColumns=*/{"vertex"})
      .project({Col("vertex"), Col("label")});
}

bool registerFunction(
    TableFunctionRegistry& registry,
    std::string_view name,
    FunctionNames names) {
  TableFunction function{
      .signatures = {TableFunctionSignature::Builder()
                         .table("edges", "row(src bigint, dst bigint)")
                         .withHints({std::string(kForceShipKeys)})
                         .outputType("row(vertex bigint, label bigint)")
                         .build()},
      .expand =
          [names = std::move(names)](const TableFunctionArguments& arguments) {
            return expand(arguments, names);
          },
      .metadata = {.owner = "axiom"},
  };
  return registry.registerFunction(name, std::move(function));
}

} // namespace

// static
bool ConnectedComponents::registerPresto(
    TableFunctionRegistry& registry,
    std::string_view name) {
  return registerFunction(
      registry,
      name,
      {
          .arrayConstructor = "array_constructor",
          .countIf = "count_if",
          .equal = "eq",
          .isNull = "is_null",
          .least = "least",
          .lessThan = "lt",
          .logicalNot = "not",
          .min = "min",
      });
}

// static
bool ConnectedComponents::registerSpark(
    TableFunctionRegistry& registry,
    std::string_view name) {
  return registerFunction(
      registry,
      name,
      {
          .arrayConstructor = "array",
          .countIf = "count_if",
          .equal = "equalto",
          .isNull = "isnull",
          .least = "least",
          .lessThan = "lessthan",
          .logicalNot = "not",
          .min = "min",
      });
}

} // namespace axiom::sql
