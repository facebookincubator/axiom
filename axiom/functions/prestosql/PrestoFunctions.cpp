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
#include <folly/container/F14Set.h>
#include <unordered_set>

#include "axiom/functions/prestosql/ApproxPercentileCombiner.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/QueryGraph.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/config/OverridingConfigProvider.h"
#include "velox/common/vectorindex/FaissLocalVectorIndex.h"
#include "velox/functions/prestosql/PrestoConfigProvider.h"
#include "velox/functions/prestosql/PrestoQueryConfig.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/functions/prestosql/window/WindowFunctionsRegistration.h"

namespace facebook::axiom::functions::prestosql {

using optimizer::FunctionMetadata;

namespace {

// Names of the functions this file registers or refers to.
constexpr std::string_view kApproxDistinct{"approx_distinct"};
constexpr std::string_view kApproxPercentile{"approx_percentile"};
constexpr std::string_view kArbitrary{"arbitrary"};
constexpr std::string_view kArrayAgg{"array_agg"};
constexpr std::string_view kArrayConstructor{"array_constructor"};
constexpr std::string_view kArrayDistinct{"array_distinct"};
constexpr std::string_view kArrayMax{"array_max"};
constexpr std::string_view kArrayMaxBy{"array_max_by"};
constexpr std::string_view kArrayMin{"array_min"};
constexpr std::string_view kArrayMinBy{"array_min_by"};
constexpr std::string_view kArraySort{"array_sort"};
constexpr std::string_view kBetween{"between"};
constexpr std::string_view kBoolOr{"bool_or"};
constexpr std::string_view kCardinality{"cardinality"};
constexpr std::string_view kClassificationFallOut{"classification_fall_out"};
constexpr std::string_view kClassificationMissRate{"classification_miss_rate"};
constexpr std::string_view kClassificationPrecision{"classification_precision"};
constexpr std::string_view kClassificationRecall{"classification_recall"};
constexpr std::string_view kClassificationThresholds{
    "classification_thresholds"};
constexpr std::string_view kCount{"count"};
constexpr std::string_view kCountIf{"count_if"};
constexpr std::string_view kDenseRank{"dense_rank"};
constexpr std::string_view kDistinctFrom{"distinct_from"};
constexpr std::string_view kElementAt{"element_at"};
constexpr std::string_view kEntropy{"entropy"};
constexpr std::string_view kEq{"eq"};
constexpr std::string_view kFail{"fail"};
constexpr std::string_view kFilter{"filter"};
constexpr std::string_view kGreatest{"greatest"};
constexpr std::string_view kGt{"gt"};
constexpr std::string_view kGte{"gte"};
constexpr std::string_view kIsNull{"is_null"};
constexpr std::string_view kLeast{"least"};
constexpr std::string_view kLike{"like"};
constexpr std::string_view kLt{"lt"};
constexpr std::string_view kLte{"lte"};
constexpr std::string_view kMap{"map"};
constexpr std::string_view kMapAgg{"map_agg"};
constexpr std::string_view kMapAppend{"map_append"};
constexpr std::string_view kMapConcat{"map_concat"};
constexpr std::string_view kMapExcept{"map_except"};
constexpr std::string_view kMapFilter{"map_filter"};
constexpr std::string_view kMapIntersect{"map_intersect"};
constexpr std::string_view kMapKeyExists{"map_key_exists"};
constexpr std::string_view kMapKeys{"map_keys"};
constexpr std::string_view kMapKeysOverlap{"map_keys_overlap"};
constexpr std::string_view kMapRemoveNullValues{"map_remove_null_values"};
constexpr std::string_view kMapSubset{"map_subset"};
constexpr std::string_view kMapSubsetKeyInRange{"map_subset_key_in_range"};
constexpr std::string_view kMapTrimValues{"map_trim_values"};
constexpr std::string_view kMapUpdate{"map_update"};
constexpr std::string_view kMapValues{"map_values"};
constexpr std::string_view kMapValuesInRange{"map_values_in_range"};
constexpr std::string_view kMapZipWith{"map_zip_with"};
constexpr std::string_view kMax{"max"};
constexpr std::string_view kMaxBy{"max_by"};
constexpr std::string_view kMin{"min"};
constexpr std::string_view kMinBy{"min_by"};
constexpr std::string_view kMultimapAgg{"multimap_agg"};
constexpr std::string_view kMultiply{"multiply"};
constexpr std::string_view kNot{"not"};
constexpr std::string_view kPlus{"plus"};
constexpr std::string_view kRand{"rand"};
constexpr std::string_view kRank{"rank"};
constexpr std::string_view kRowNumber{"row_number"};
constexpr std::string_view kSetAgg{"set_agg"};
constexpr std::string_view kShuffle{"shuffle"};
constexpr std::string_view kSlice{"slice"};
constexpr std::string_view kSubscript{"subscript"};
constexpr std::string_view kSumDataSizeForStats{"sum_data_size_for_stats"};
constexpr std::string_view kTransform{"transform"};
constexpr std::string_view kTransformValues{"transform_values"};
constexpr std::string_view kVectorCount{"vector_count"};
constexpr std::string_view kVectorIndexBuild{"vector_index_build"};
constexpr std::string_view kVectorIndexPack{"vector_index_pack"};
constexpr std::string_view kVectorIndexTrain{"vector_index_train"};
constexpr std::string_view kZip{"zip"};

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
  add(kTransform,
      {
          .cost = 20,
      });
  add(kZip,
      {
          .cost = 20,
      });
  add(kArrayMin, {.drawnFrom = drawnFromArrayElement()});
  add(kArrayMax, {.drawnFrom = drawnFromArrayElement()});
  add(kArrayMinBy, {.drawnFrom = drawnFromArrayElement()});
  add(kArrayMaxBy, {.drawnFrom = drawnFromArrayElement()});
  add(kFilter, {.drawnFrom = elementsDrawnFromArrayElements()});
  add(kArraySort, {.drawnFrom = elementsDrawnFromArrayElements()});
  add(kArrayDistinct, {.drawnFrom = elementsDrawnFromArrayElements()});
  add(kSlice, {.drawnFrom = elementsDrawnFromArrayElements()});
  add(kShuffle, {.drawnFrom = elementsDrawnFromArrayElements()});
  add(kArrayConstructor,
      {.drawnFrom = FunctionMetadata::drawnFromEachArgument(
           DrawnFrom::resultElement())});

  // Functions over maps.
  add(kTransformValues,
      {
          .cost = 40,
          .mapOperator = MapOperator::project(),
      });
  add(kMapTrimValues, {.mapOperator = MapOperator::project()});
  add(kMapKeys,
      {.drawnFrom =
           drawnFromAlways({DrawnFrom::resultElement().drawnFromMapKey(0)})});
  add(kMapValues,
      {.drawnFrom =
           drawnFromAlways({DrawnFrom::resultElement().drawnFromMapValue(0)})});
  add(kMapFilter, {.mapOperator = MapOperator::filter(1)});
  add(kMapSubset, {.mapOperator = MapOperator::filter(1)});
  add(kMapIntersect, {.mapOperator = MapOperator::filter(1)});
  add(kMapKeyExists, {.mapOperator = MapOperator::filter(1)});
  add(kMapKeysOverlap, {.mapOperator = MapOperator::filter(1)});
  add(kMapExcept, {.mapOperator = MapOperator::filter()});
  add(kMapSubsetKeyInRange, {.mapOperator = MapOperator::filter()});
  add(kMapRemoveNullValues, {.mapOperator = MapOperator::filter()});
  add(kMapValuesInRange, {.mapOperator = MapOperator::filter()});
  add(kMapConcat, {.mapOperator = MapOperator::unite()});
  add(kMapAppend, {.mapOperator = MapOperator::unite()});
  add(kMapUpdate, {.mapOperator = MapOperator::unite()});
  add(kMapZipWith, {.mapOperator = MapOperator::join()});

  // Functions over arrays or maps.
  add(kElementAt,
      {.drawnFrom = FunctionMetadata::drawnFromElementOrMapValue()});
  add(kSubscript,
      {.drawnFrom = FunctionMetadata::drawnFromElementOrMapValue()});

  // These return one of their arguments' values.
  add(kLeast,
      {.drawnFrom =
           FunctionMetadata::drawnFromEachArgument(DrawnFrom::resultValue())});
  add(kGreatest,
      {.drawnFrom =
           FunctionMetadata::drawnFromEachArgument(DrawnFrom::resultValue())});

  // Aggregates draw from their arguments across the group's rows.
  add(kArrayAgg,
      {
          .partialAggregationReduces = false,
          .drawnFrom = elementsDrawnFromFirstArgument(),
      });
  add(kSetAgg, {.drawnFrom = elementsDrawnFromFirstArgument()});
  add(kMapAgg,
      {.drawnFrom = drawnFromAlways(
           {DrawnFrom::resultMapKey().drawnFromValue(0),
            DrawnFrom::resultMapValue().drawnFromValue(1)})});
  add(kArbitrary, {.drawnFrom = drawnFromFirstArgument()});

  // min(x) returns one of x's values; min(x, n) returns an array of them.
  // min_by(x, y) and min_by(x, y, n) likewise.
  add(kMin, {.drawnFrom = drawnFromValueOrArray(1)});
  add(kMax, {.drawnFrom = drawnFromValueOrArray(1)});
  add(kMinBy, {.drawnFrom = drawnFromValueOrArray(2)});
  add(kMaxBy, {.drawnFrom = drawnFromValueOrArray(2)});
  add(kMultimapAgg, {.partialAggregationReduces = false});
  add(kVectorIndexBuild, {.partialAggregationReduces = false});
  add(kVectorIndexPack, {.partialAggregationReduces = false});
  add(kVectorIndexTrain, {.partialAggregationReduces = false});
}

// Returns 'expr' if it calls function 'name', or nullptr.
const optimizer::Call* asCall(optimizer::ExprCP expr, std::string_view name) {
  if (!expr->is(optimizer::PlanType::kCallExpr)) {
    return nullptr;
  }
  const auto* call = expr->as<optimizer::Call>();
  return call->name() == name ? call : nullptr;
}

// Hashes the keys of a map literal.
struct VariantHasher {
  size_t operator()(const velox::Variant& value) const {
    return value.hash();
  }
};

// Returns the error map() raises for 'keys', which are of 'keyType', and
// 'numValues' values, or std::nullopt if map() accepts them.
std::optional<std::string> mapConstructorError(
    const std::vector<velox::Variant>& keys,
    size_t numValues,
    const velox::TypePtr& keyType) {
  if (keys.size() != numValues) {
    return "Key and value arrays must be the same length";
  }

  folly::F14FastSet<velox::Variant, VariantHasher> seen;
  for (const auto& key : keys) {
    if (key.isNull()) {
      return "map key cannot be null";
    }
    if (!seen.insert(key).second) {
      return fmt::format(
          "Duplicate map keys ({}) are not allowed",
          key.toStringAsVector(keyType));
    }
  }
  return std::nullopt;
}

// Registers rewrites of a lookup into a map, m[k] or element_at(m, k). A key
// the map does not have reads as NULL.
void registerMapLookupRewrites(
    optimizer::FunctionRegistry& registry,
    const auto& fullName) {
  using optimizer::Call;
  using optimizer::ExprFactory;
  using ScalarRewriteResult = optimizer::FunctionRegistry::ScalarRewriteResult;

  for (std::string_view lookup : {kSubscript, kElementAt}) {
    // map_remove_null_values(m)[k] -> m[k]. A removed entry's key reads as
    // NULL, as its NULL value did.
    registry.registerRewrite(
        fullName(lookup),
        [removeNullValues = fullName(kMapRemoveNullValues)](
            const Call& call, ExprFactory& factory) -> ScalarRewriteResult {
          const auto* map = asCall(call.argAt(0), removeNullValues);
          if (map == nullptr) {
            return {};
          }
          optimizer::ExprVector args = call.args();
          args[0] = map->argAt(0);
          return {.expr = factory.rebuildCall(&call, std::move(args))};
        });

    // map(keys, ARRAY[v1, ..., vn])[k] with literal 'keys' and 'k' -> the
    // value at the position of 'k' in 'keys', or NULL if 'keys' lacks it.
    // Keys map() rejects fail as map() does.
    registry.registerRewrite(
        fullName(lookup),
        [mapName = fullName(kMap),
         arrayConstructor = fullName(kArrayConstructor)](
            const Call& call, ExprFactory& factory) -> ScalarRewriteResult {
          const auto* map = asCall(call.argAt(0), mapName);
          if (map == nullptr || !map->argAt(0)->isLiteral() ||
              !call.argAt(1)->isLiteral()) {
            return {};
          }
          const auto* values = asCall(map->argAt(1), arrayConstructor);
          const velox::Variant& keys = map->literalAt(0);
          const velox::Variant& key = call.literalAt(1);
          if (values == nullptr || key.isNull()) {
            return {};
          }

          const auto& keyValues = keys.array();
          if (auto error = mapConstructorError(
                  keyValues,
                  values->args().size(),
                  map->argAt(0)->value().type->childAt(0))) {
            return {.error = std::move(error)};
          }
          const auto it = std::ranges::find(keyValues, key);
          if (it == keyValues.end()) {
            return {.expr = factory.makeNull(call.value().type)};
          }
          return {.expr = values->argAt(it - keyValues.begin())};
        });
  }
}

// Registers combining approx_percentile calls that differ only in a
// percentile literal into one call over an ARRAY of the percentiles.
void registerApproxPercentileCombiner(
    optimizer::FunctionRegistry& registry,
    const auto& fullName) {
  registry.registerAggregateCombiner(
      fullName(kApproxPercentile),
      [elementAtName = fullName(kElementAt)](
          std::span<const optimizer::AggregateCP> aggregates,
          optimizer::ExprFactory& factory) {
        return ApproxPercentileCombiner::combine(
            aggregates, elementAtName, factory);
      });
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

  registry.registerEquality(fullName(kEq));
  registry.registerNegation(fullName(kNot));
  registry.registerElementAt(fullName(kElementAt));
  registry.registerSubscript(fullName(kSubscript));
  registry.registerCardinality(fullName(kCardinality));
  registry.registerArbitrary(fullName(kArbitrary));
  registry.registerCount(fullName(kCount));
  registry.registerBoolOr(fullName(kBoolOr));
  registry.registerLessThan(fullName(kLt));
  registry.registerLessThanOrEqual(fullName(kLte));
  registry.registerGreaterThan(fullName(kGt));
  registry.registerGreaterThanOrEqual(fullName(kGte));
  registry.registerIsNull(fullName(kIsNull));
  registry.registerDistinctFrom(fullName(kDistinctFrom));
  registry.registerBetween(fullName(kBetween));
  registry.registerLike(fullName(kLike));
  registry.registerRandom(fullName(kRand));
  registry.registerFail(fullName(kFail));
  registry.registerRowNumber(fullName(kRowNumber));
  registry.registerRank(fullName(kRank));
  registry.registerDenseRank(fullName(kDenseRank));

  registry.registerStatsAggregates({
      .min = fullName(kMin),
      .max = fullName(kMax),
      .countIf = fullName(kCountIf),
      .approxDistinct = fullName(kApproxDistinct),
      .sumDataSize = fullName(kSumDataSizeForStats),
      .vectorCount = fullName(kVectorCount),
  });

  registry.registerAggregateEmptyResultResolver(
      {fullName(kCountIf), fullName(kApproxDistinct)},
      [](std::string_view /*name*/,
         std::span<const velox::Type* const> /*argTypes*/) {
        return velox::Variant::create<velox::TypeKind::BIGINT>(0);
      });

  registry.registerAggregateEmptyResultResolver(
      {fullName(kEntropy)},
      [](std::string_view /*name*/,
         std::span<const velox::Type* const> /*argTypes*/) {
        return velox::Variant::create<velox::TypeKind::DOUBLE>(0.0);
      });

  registry.registerAggregateEmptyResultResolver(
      {fullName(kClassificationFallOut),
       fullName(kClassificationMissRate),
       fullName(kClassificationPrecision),
       fullName(kClassificationRecall),
       fullName(kClassificationThresholds)},
      [](std::string_view /*name*/,
         std::span<const velox::Type* const> /*argTypes*/) {
        return velox::Variant::array({});
      });

  registerFunctionMetadata(registry, fullName);
  registerMapLookupRewrites(registry, fullName);
  registerApproxPercentileCombiner(registry, fullName);

  registry.registerReversibleFunction(fullName(kEq));
  registry.registerReversibleFunction(fullName(kLt), fullName(kGt));
  registry.registerReversibleFunction(fullName(kLte), fullName(kGte));
  registry.registerReversibleFunction(fullName(kPlus));
  registry.registerReversibleFunction(fullName(kMultiply));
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

namespace {

// Presto function properties that registerVeloxFunctions() requires, by
// unqualified property name.
std::unordered_map<std::string, std::string> requiredPrestoProperties() {
  return {
      {velox::functions::prestosql::PrestoQueryConfig::kIgnoreTimeZoneLabel,
       "true"}};
}

} // namespace

// static
const std::unordered_map<std::string, std::string>&
PrestoFunctions::veloxQueryConfig() {
  static const auto kConfig = [] {
    std::unordered_map<std::string, std::string> config;
    for (const auto& [name, value] : requiredPrestoProperties()) {
      config.emplace(
          velox::functions::prestosql::PrestoQueryConfig::qualify(name), value);
    }
    return config;
  }();
  return kConfig;
}

// static
std::shared_ptr<velox::config::ConfigProvider>
PrestoFunctions::makeConfigProvider(
    std::unordered_map<std::string, std::string> defaults) {
  std::unordered_set<std::string> fixedProperties;
  for (const auto& [name, value] : requiredPrestoProperties()) {
    VELOX_CHECK(
        defaults.emplace(name, value).second,
        "Presto function property is fixed: {}",
        name);
    fixedProperties.insert(name);
  }
  return std::make_shared<velox::config::OverridingConfigProvider>(
      std::make_shared<velox::functions::prestosql::PrestoConfigProvider>(),
      defaults,
      /*source=*/"Presto function defaults",
      fixedProperties);
}

} // namespace facebook::axiom::functions::prestosql
