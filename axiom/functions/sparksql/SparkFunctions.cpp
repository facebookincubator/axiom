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

#include "axiom/functions/sparksql/SparkFunctions.h"

namespace facebook::axiom::functions::sparksql {

using optimizer::FunctionMetadata;
using optimizer::LambdaArg;
using optimizer::LambdaInfo;

namespace {

using DrawnFrom = FunctionMetadata::DrawnFrom;
using MapOperator = FunctionMetadata::MapOperator;

using DrawnFromFunction = FunctionMetadata::DrawnFromFunction;

// Returns a 'drawnFrom' that draws as 'draws' says for every call.
DrawnFromFunction drawnFromAlways(std::vector<DrawnFrom> draws) {
  return [draws = std::move(draws)](auto) { return draws; };
}

// The result is an element of the array that is the first argument.
DrawnFromFunction drawnFromArrayElement() {
  return drawnFromAlways({DrawnFrom::resultValue().drawnFromElement(0)});
}

// The result's elements are elements of the array that is the first argument.
DrawnFromFunction elementsDrawnFromArrayElements() {
  return drawnFromAlways({DrawnFrom::resultElement().drawnFromElement(0)});
}

// The result is one of the first argument's values.
DrawnFromFunction drawnFromFirstArgument() {
  return drawnFromAlways({DrawnFrom::resultValue().drawnFromValue(0)});
}

// The result's elements are the first argument's values.
DrawnFromFunction elementsDrawnFromFirstArgument() {
  return drawnFromAlways({DrawnFrom::resultElement().drawnFromValue(0)});
}

// Registers what the optimizer knows about each function, all of it in one
// place per function.
void registerFunctionMetadata(optimizer::FunctionRegistry& registry) {
  const auto add = [&](std::string_view name, FunctionMetadata metadata) {
    registry.registerFunction(
        name, std::make_unique<FunctionMetadata>(std::move(metadata)));
  };

  // Functions over arrays.
  add("transform",
      {
          .lambdas = {LambdaInfo{
              .ordinal = 1,
              .lambdaArg = {LambdaArg::kElement},
              .argOrdinal = {0},
          }},
          .subfieldArg = 0,
          .cost = 20,
      });
  add("zip_with",
      {
          .lambdas = {LambdaInfo{
              .ordinal = 2,
              .lambdaArg = {LambdaArg::kElement, LambdaArg::kElement},
              .argOrdinal = {0, 1},
          }},
          .cost = 20,
      });
  add("array_min", {.drawnFrom = drawnFromArrayElement()});
  add("array_max", {.drawnFrom = drawnFromArrayElement()});
  add("filter", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("array_sort", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("array_distinct", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("shuffle", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("array",
      {.drawnFrom = FunctionMetadata::drawnFromEachArgument(
           DrawnFrom::resultElement())});

  // Functions over maps.
  add("transform_values",
      {
          .lambdas = {LambdaInfo{
              .ordinal = 1,
              .lambdaArg = {LambdaArg::kKey, LambdaArg::kValue},
              .argOrdinal = {0, 0},
          }},
          .subfieldArg = 0,
          .cost = 40,
          .mapOperator = MapOperator::project(),
      });
  add("map_keys",
      {.drawnFrom =
           drawnFromAlways({DrawnFrom::resultElement().drawnFromMapKey(0)})});
  add("map_values",
      {.drawnFrom =
           drawnFromAlways({DrawnFrom::resultElement().drawnFromMapValue(0)})});
  add("map_filter", {.mapOperator = MapOperator::filter(1)});
  add("map_concat", {.mapOperator = MapOperator::unite()});
  add("map_zip_with", {.mapOperator = MapOperator::join()});

  // Functions over arrays or maps.
  add("element_at",
      {.drawnFrom = FunctionMetadata::drawnFromElementOrMapValue()});

  // These return one of their arguments' values.
  add("least",
      {.drawnFrom =
           FunctionMetadata::drawnFromEachArgument(DrawnFrom::resultValue())});
  add("greatest",
      {.drawnFrom =
           FunctionMetadata::drawnFromEachArgument(DrawnFrom::resultValue())});

  // Aggregates draw from their arguments across the group's rows.
  add("collect_list",
      {
          .partialAggregationReduces = false,
          .drawnFrom = elementsDrawnFromFirstArgument(),
      });
  add("collect_set", {.drawnFrom = elementsDrawnFromFirstArgument()});
  add("min", {.drawnFrom = drawnFromFirstArgument()});
  add("max", {.drawnFrom = drawnFromFirstArgument()});
  add("min_by", {.drawnFrom = drawnFromFirstArgument()});
  add("max_by", {.drawnFrom = drawnFromFirstArgument()});
  add("arbitrary", {.drawnFrom = drawnFromFirstArgument()});
}

} // namespace

// static
void SparkFunctions::registerAll(optimizer::FunctionRegistry& registry) {
  registerFunctionMetadata(registry);

  registry.registerEquality("equalto");
  registry.registerNegation("not");
  registry.registerElementAt("element_at");
  registry.registerArbitrary("arbitrary");
  registry.registerCount("count");
  registry.registerBoolOr("bool_or");
  registry.registerLessThan("lessthan");
  registry.registerLessThanOrEqual("lessthanorequal");
  registry.registerGreaterThan("greaterthan");
  registry.registerGreaterThanOrEqual("greaterthanorequal");
  registry.registerIsNull("isnull");
  registry.registerBetween("between");
  registry.registerLike("like");
  registry.registerRandom("rand");
  registry.registerFail("raise_error");
  registry.registerRowNumber("row_number");
  registry.registerRank("rank");
  registry.registerDenseRank("dense_rank");

  registry.registerStatsAggregates({
      .min = "min",
      .max = "max",
      .countIf = "count_if",
      .approxDistinct = "approx_distinct",
      .sumDataSize = "sum_data_size_for_stats",
      .vectorCount = "vector_count",
  });

  registry.registerAggregateEmptyResultResolver(
      {"count_if", "approx_distinct"},
      [](std::string_view /*name*/,
         std::span<const velox::Type* const> /*argTypes*/) {
        return velox::Variant::create<velox::TypeKind::BIGINT>(0);
      });

  registry.registerReversibleFunction("equalto");
  registry.registerReversibleFunction("lessthan", "greaterthan");
  registry.registerReversibleFunction("lessthanorequal", "greaterthanorequal");
  registry.registerReversibleFunction("add");
  registry.registerReversibleFunction("multiply");
}

// static
std::shared_ptr<optimizer::FunctionRegistry> SparkFunctions::makeRegistry() {
  auto registry = std::make_shared<optimizer::FunctionRegistry>();
  registerAll(*registry);
  return registry;
}

} // namespace facebook::axiom::functions::sparksql
