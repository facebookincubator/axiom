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

#include "axiom/functions/prestosql/PrestoFunctions.h"

#include <fmt/format.h>

#include "velox/common/vectorindex/FaissLocalVectorIndex.h"
#include "velox/core/QueryConfig.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/functions/prestosql/window/WindowFunctionsRegistration.h"

namespace facebook::axiom::functions::prestosql {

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

// Returns a 'drawnFrom' for an aggregate that returns one of its first
// argument's values when it takes 'numArgs' arguments, and an array of them
// when it takes one more.
DrawnFromFunction drawnFromValueOrArray(size_t numArgs) {
  return [numArgs](auto argTypes) {
    return std::vector<DrawnFrom>{
        argTypes.size() == numArgs
            ? DrawnFrom::resultValue().drawnFromValue(0)
            : DrawnFrom::resultElement().drawnFromValue(0)};
  };
}

// Registers what the optimizer knows about each function, all of it in one
// place per function.
void registerFunctionMetadata(
    optimizer::FunctionRegistry& registry,
    const auto& fullName) {
  const auto add = [&](std::string_view name, FunctionMetadata metadata) {
    registry.registerFunction(
        fullName(name),
        std::make_unique<FunctionMetadata>(std::move(metadata)));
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
  add("zip",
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
  add("array_min_by", {.drawnFrom = drawnFromArrayElement()});
  add("array_max_by", {.drawnFrom = drawnFromArrayElement()});
  add("filter", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("array_sort", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("array_distinct", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("slice", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("shuffle", {.drawnFrom = elementsDrawnFromArrayElements()});
  add("array_constructor",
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
  add("map_trim_values", {.mapOperator = MapOperator::project()});
  add("map_keys",
      {.drawnFrom =
           drawnFromAlways({DrawnFrom::resultElement().drawnFromMapKey(0)})});
  add("map_values",
      {.drawnFrom =
           drawnFromAlways({DrawnFrom::resultElement().drawnFromMapValue(0)})});
  add("map_filter", {.mapOperator = MapOperator::filter(1)});
  add("map_subset", {.mapOperator = MapOperator::filter(1)});
  add("map_intersect", {.mapOperator = MapOperator::filter(1)});
  add("map_key_exists", {.mapOperator = MapOperator::filter(1)});
  add("map_keys_overlap", {.mapOperator = MapOperator::filter(1)});
  add("map_except", {.mapOperator = MapOperator::filter()});
  add("map_subset_key_in_range", {.mapOperator = MapOperator::filter()});
  add("map_remove_null_values", {.mapOperator = MapOperator::filter()});
  add("map_values_in_range", {.mapOperator = MapOperator::filter()});
  add("map_concat", {.mapOperator = MapOperator::unite()});
  add("map_append", {.mapOperator = MapOperator::unite()});
  add("map_update", {.mapOperator = MapOperator::unite()});
  add("map_zip_with", {.mapOperator = MapOperator::join()});

  // Functions over arrays or maps.
  add("element_at",
      {.drawnFrom = FunctionMetadata::drawnFromElementOrMapValue()});
  add("subscript",
      {.drawnFrom = FunctionMetadata::drawnFromElementOrMapValue()});

  // These return one of their arguments' values.
  add("least",
      {.drawnFrom =
           FunctionMetadata::drawnFromEachArgument(DrawnFrom::resultValue())});
  add("greatest",
      {.drawnFrom =
           FunctionMetadata::drawnFromEachArgument(DrawnFrom::resultValue())});

  // Aggregates draw from their arguments across the group's rows.
  add("array_agg",
      {
          .partialAggregationReduces = false,
          .drawnFrom = elementsDrawnFromFirstArgument(),
      });
  add("set_agg", {.drawnFrom = elementsDrawnFromFirstArgument()});
  add("map_agg",
      {.drawnFrom = drawnFromAlways(
           {DrawnFrom::resultMapKey().drawnFromValue(0),
            DrawnFrom::resultMapValue().drawnFromValue(1)})});
  add("arbitrary", {.drawnFrom = drawnFromFirstArgument()});

  // min(x) returns one of x's values; min(x, n) returns an array of them.
  // min_by(x, y) and min_by(x, y, n) likewise.
  add("min", {.drawnFrom = drawnFromValueOrArray(1)});
  add("max", {.drawnFrom = drawnFromValueOrArray(1)});
  add("min_by", {.drawnFrom = drawnFromValueOrArray(2)});
  add("max_by", {.drawnFrom = drawnFromValueOrArray(2)});
  add("multimap_agg", {.partialAggregationReduces = false});
  add("vector_index_build", {.partialAggregationReduces = false});
  add("vector_index_pack", {.partialAggregationReduces = false});
  add("vector_index_train", {.partialAggregationReduces = false});
}

} // namespace

// static
void PrestoFunctions::registerAll(
    optimizer::FunctionRegistry& registry,
    std::string_view prefix) {
  auto fullName = [&](std::string_view name) {
    return prefix.empty() ? std::string(name)
                          : fmt::format("{}{}", prefix, name);
  };

  registry.registerEquality(fullName("eq"));
  registry.registerNegation(fullName("not"));
  registry.registerElementAt(fullName("element_at"));
  registry.registerSubscript(fullName("subscript"));
  registry.registerCardinality(fullName("cardinality"));
  registry.registerArbitrary(fullName("arbitrary"));
  registry.registerCount(fullName("count"));
  registry.registerBoolOr(fullName("bool_or"));
  registry.registerLessThan(fullName("lt"));
  registry.registerLessThanOrEqual(fullName("lte"));
  registry.registerGreaterThan(fullName("gt"));
  registry.registerGreaterThanOrEqual(fullName("gte"));
  registry.registerIsNull(fullName("is_null"));
  registry.registerDistinctFrom(fullName("distinct_from"));
  registry.registerBetween(fullName("between"));
  registry.registerLike(fullName("like"));
  registry.registerRandom(fullName("rand"));
  registry.registerFail(fullName("fail"));
  registry.registerRowNumber(fullName("row_number"));
  registry.registerRank(fullName("rank"));
  registry.registerDenseRank(fullName("dense_rank"));

  registry.registerStatsAggregates({
      .min = fullName("min"),
      .max = fullName("max"),
      .countIf = fullName("count_if"),
      .approxDistinct = fullName("approx_distinct"),
      .sumDataSize = fullName("sum_data_size_for_stats"),
      .vectorCount = fullName("vector_count"),
  });

  registry.registerAggregateEmptyResultResolver(
      {fullName("count_if"), fullName("approx_distinct")},
      [](std::string_view /*name*/,
         std::span<const velox::Type* const> /*argTypes*/) {
        return velox::Variant::create<velox::TypeKind::BIGINT>(0);
      });

  registry.registerAggregateEmptyResultResolver(
      {fullName("entropy")},
      [](std::string_view /*name*/,
         std::span<const velox::Type* const> /*argTypes*/) {
        return velox::Variant::create<velox::TypeKind::DOUBLE>(0.0);
      });

  registry.registerAggregateEmptyResultResolver(
      {fullName("classification_fall_out"),
       fullName("classification_miss_rate"),
       fullName("classification_precision"),
       fullName("classification_recall"),
       fullName("classification_thresholds")},
      [](std::string_view /*name*/,
         std::span<const velox::Type* const> /*argTypes*/) {
        return velox::Variant::array({});
      });

  registerFunctionMetadata(registry, fullName);

  registry.registerReversibleFunction(fullName("eq"));
  registry.registerReversibleFunction(fullName("lt"), fullName("gt"));
  registry.registerReversibleFunction(fullName("lte"), fullName("gte"));
  registry.registerReversibleFunction(fullName("plus"));
  registry.registerReversibleFunction(fullName("multiply"));
}

// static
std::shared_ptr<optimizer::FunctionRegistry> PrestoFunctions::makeRegistry() {
  auto registry = std::make_shared<optimizer::FunctionRegistry>();
  registerAll(*registry);
  return registry;
}

// static
std::shared_ptr<velox::common::vectorindex::LocalVectorIndexFormats>
PrestoFunctions::makeVectorIndexFormats() {
  using velox::common::vectorindex::FaissLocalVectorIndex;
  auto formats =
      std::make_shared<velox::common::vectorindex::LocalVectorIndexFormats>();
  formats->insert(
      std::string(FaissLocalVectorIndex::kFormat),
      FaissLocalVectorIndex::format());
  return formats;
}

// static
void PrestoFunctions::registerVeloxFunctions(std::string_view prefix) {
  const std::string prefixString(prefix);
  velox::functions::prestosql::registerAllScalarFunctions(
      prefixString, /*defaultOwner=*/"", /*ignoreTimeZoneLabel=*/true);
  velox::aggregate::prestosql::registerAllAggregateFunctions(
      prefixString,
      /*withCompanionFunctions=*/true,
      /*onlyPrestoSignatures=*/true);
  velox::window::prestosql::registerAllWindowFunctions(prefixString);
}

// static
const std::unordered_map<std::string, std::string>&
PrestoFunctions::veloxQueryConfig() {
  static const std::unordered_map<std::string, std::string> kConfig{
      {velox::core::QueryConfig::kIgnoreTimeZoneLabel, "true"}};
  return kConfig;
}

} // namespace facebook::axiom::functions::prestosql
