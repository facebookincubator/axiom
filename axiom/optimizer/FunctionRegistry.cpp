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

#include "axiom/optimizer/FunctionRegistry.h"

#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/FunctionRegistry.h"

namespace facebook::axiom::optimizer {

namespace lp = facebook::axiom::logical_plan;

FunctionMetadataCP FunctionRegistry::metadata(std::string_view name) const {
  auto it = metadata_.find(name);
  if (it == metadata_.end()) {
    return nullptr;
  }
  return it->second.get();
}

namespace {
const auto& mapOperatorKindNames() {
  using Kind = FunctionMetadata::MapOperator::Kind;
  static const folly::F14FastMap<Kind, std::string_view> kNames = {
      {Kind::kFilter, "FILTER"},
      {Kind::kProject, "PROJECT"},
      {Kind::kUnion, "UNION"},
      {Kind::kJoin, "JOIN"},
  };
  return kNames;
}

} // namespace

AXIOM_DEFINE_EMBEDDED_ENUM_NAME(
    FunctionMetadata::MapOperator,
    Kind,
    mapOperatorKindNames);

std::vector<int32_t> FunctionMetadata::MapOperator::mapArgs(
    std::string_view functionName,
    std::span<const TypeCP> argTypes) const {
  std::vector<int32_t> maps;
  for (int32_t i = 0; i < static_cast<int32_t>(argTypes.size()); ++i) {
    if (argTypes[i]->isMap() && filterArg != i) {
      maps.push_back(i);
    }
  }
  switch (kind) {
    case Kind::kFilter:
    case Kind::kProject:
      VELOX_CHECK_EQ(
          maps.size(),
          1,
          "MapOperator must take one map: {} ({})",
          functionName,
          kind);
      break;
    case Kind::kUnion:
      VELOX_CHECK_GE(
          maps.size(),
          1,
          "MapOperator must take one or more maps: {} ({})",
          functionName,
          kind);
      break;
    case Kind::kJoin:
      VELOX_CHECK_GE(
          maps.size(),
          2,
          "MapOperator must take two or more maps: {} ({})",
          functionName,
          kind);
      break;
  }
  return maps;
}

std::vector<FunctionMetadata::DrawnFrom>
FunctionMetadata::DrawnFrom::fromEachArgument(size_t numArgs) const {
  std::vector<DrawnFrom> result;
  result.reserve(numArgs);
  for (uint32_t i = 0; i < numArgs; ++i) {
    result.push_back(drawnFromValue(i));
  }
  return result;
}

// static
FunctionMetadata::DrawnFromFunction FunctionMetadata::drawnFromEachArgument(
    DrawnFrom result) {
  return [result](std::span<const TypeCP> argTypes) {
    return result.fromEachArgument(argTypes.size());
  };
}

// static
FunctionMetadata::DrawnFromFunction
FunctionMetadata::drawnFromElementOrMapValue() {
  return [](std::span<const TypeCP> argTypes) {
    return std::vector<DrawnFrom>{
        argTypes[0]->isArray() ? DrawnFrom::resultValue().drawnFromElement(0)
                               : DrawnFrom::resultValue().drawnFromMapValue(0)};
  };
}

bool FunctionRegistry::registerFunction(
    std::string_view name,
    std::unique_ptr<FunctionMetadata> metadata) {
  VELOX_USER_CHECK(!name.empty());
  if (const auto& mapOperator = metadata->mapOperator;
      mapOperator.has_value() && mapOperator->filterArg.has_value()) {
    VELOX_CHECK_EQ(
        mapOperator->kind,
        FunctionMetadata::MapOperator::Kind::kFilter,
        "MapOperator filterArg must be set only for a kFilter: {}",
        name);
  }
  return metadata_.emplace(name, std::move(metadata)).second;
}

void FunctionRegistry::registerEquality(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  equality_ = name;
}

void FunctionRegistry::registerNegation(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  negation_ = name;
}

bool FunctionRegistry::registerElementAt(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (elementAt_.has_value() && elementAt_.value() != name) {
    return false;
  }
  elementAt_ = name;
  return true;
}

bool FunctionRegistry::registerSubscript(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (subscript_.has_value() && subscript_.value() != name) {
    return false;
  }
  subscript_ = name;
  return true;
}

bool FunctionRegistry::registerCardinality(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (cardinality_.has_value() && cardinality_.value() != name) {
    return false;
  }
  cardinality_ = name;
  return true;
}

bool FunctionRegistry::registerArbitrary(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (arbitrary_.has_value() && arbitrary_.value() != name) {
    return false;
  }
  arbitrary_ = name;
  return true;
}

bool FunctionRegistry::registerCount(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (count_.has_value() && count_.value() != name) {
    return false;
  }
  count_ = name;
  return true;
}

bool FunctionRegistry::registerBoolOr(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (boolOr_.has_value() && boolOr_.value() != name) {
    return false;
  }
  boolOr_ = name;
  return true;
}

bool FunctionRegistry::registerStatsAggregates(StatsAggregates aggregates) {
  VELOX_USER_CHECK(!aggregates.min.empty());
  VELOX_USER_CHECK(!aggregates.max.empty());
  VELOX_USER_CHECK(!aggregates.countIf.empty());
  VELOX_USER_CHECK(!aggregates.approxDistinct.empty());
  VELOX_USER_CHECK(!aggregates.sumDataSize.empty());
  VELOX_USER_CHECK(!aggregates.vectorCount.empty());
  if (statsAggregates_.has_value()) {
    return statsAggregates_->min == aggregates.min &&
        statsAggregates_->max == aggregates.max &&
        statsAggregates_->countIf == aggregates.countIf &&
        statsAggregates_->approxDistinct == aggregates.approxDistinct &&
        statsAggregates_->sumDataSize == aggregates.sumDataSize &&
        statsAggregates_->vectorCount == aggregates.vectorCount;
  }
  statsAggregates_ = std::move(aggregates);
  return true;
}

bool FunctionRegistry::registerInternalPrefix(std::string_view prefix) {
  if (internalPrefix_.has_value() && internalPrefix_.value() != prefix) {
    return false;
  }
  internalPrefix_ = prefix;
  return true;
}

bool FunctionRegistry::registerLessThan(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (lessThan_.has_value() && lessThan_.value() != name) {
    return false;
  }
  lessThan_ = name;
  return true;
}

bool FunctionRegistry::registerLessThanOrEqual(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (lessThanOrEqual_.has_value() && lessThanOrEqual_.value() != name) {
    return false;
  }
  lessThanOrEqual_ = name;
  return true;
}

bool FunctionRegistry::registerGreaterThan(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (greaterThan_.has_value() && greaterThan_.value() != name) {
    return false;
  }
  greaterThan_ = name;
  return true;
}

bool FunctionRegistry::registerGreaterThanOrEqual(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (greaterThanOrEqual_.has_value() && greaterThanOrEqual_.value() != name) {
    return false;
  }
  greaterThanOrEqual_ = name;
  return true;
}

bool FunctionRegistry::registerIsNull(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (isNull_.has_value() && isNull_.value() != name) {
    return false;
  }
  isNull_ = name;
  return true;
}

bool FunctionRegistry::registerDistinctFrom(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (distinctFrom_.has_value() && distinctFrom_.value() != name) {
    return false;
  }
  distinctFrom_ = name;
  return true;
}

bool FunctionRegistry::registerBetween(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (between_.has_value() && between_.value() != name) {
    return false;
  }
  between_ = name;
  return true;
}

bool FunctionRegistry::registerLike(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (like_.has_value() && like_.value() != name) {
    return false;
  }
  like_ = name;
  return true;
}

bool FunctionRegistry::registerRandom(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (random_.has_value() && random_.value() != name) {
    return false;
  }
  random_ = name;
  return true;
}

bool FunctionRegistry::registerFail(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (fail_.has_value() && fail_.value() != name) {
    return false;
  }
  fail_ = name;
  return true;
}

void FunctionRegistry::registerRewrite(
    std::string_view name,
    ScalarRewrite rewrite) {
  VELOX_USER_CHECK(!name.empty());
  rewrites_[std::string(name)].push_back(std::move(rewrite));
}

std::span<const FunctionRegistry::ScalarRewrite> FunctionRegistry::rewrites(
    std::string_view name) const {
  const auto it = rewrites_.find(name);
  if (it == rewrites_.end()) {
    return {};
  }
  return it->second;
}

void FunctionRegistry::registerAggregateCombiner(
    std::string_view name,
    AggregateCombiner combiner) {
  VELOX_USER_CHECK(!name.empty());
  const bool inserted =
      aggregateCombiners_.emplace(std::string(name), std::move(combiner))
          .second;
  VELOX_USER_CHECK(
      inserted, "Aggregate combiner is already registered: {}", name);
}

const FunctionRegistry::AggregateCombiner* FunctionRegistry::aggregateCombiner(
    std::string_view name) const {
  const auto it = aggregateCombiners_.find(name);
  return it == aggregateCombiners_.end() ? nullptr : &it->second;
}

bool FunctionRegistry::registerRowNumber(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (rowNumber_.has_value() && rowNumber_.value() != name) {
    return false;
  }
  rowNumber_ = name;
  return true;
}

bool FunctionRegistry::registerRank(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (rank_.has_value() && rank_.value() != name) {
    return false;
  }
  rank_ = name;
  return true;
}

bool FunctionRegistry::registerDenseRank(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  if (denseRank_.has_value() && denseRank_.value() != name) {
    return false;
  }
  denseRank_ = name;
  return true;
}

bool FunctionRegistry::registerReversibleFunction(
    std::string_view name,
    std::string_view reverseName) {
  VELOX_USER_CHECK(!name.empty());
  VELOX_USER_CHECK(!reverseName.empty());
  return reversibleFunctions_.emplace(name, reverseName).second;
}

bool FunctionRegistry::registerReversibleFunction(std::string_view name) {
  VELOX_USER_CHECK(!name.empty());
  return reversibleFunctions_.emplace(name, name).second;
}

bool FunctionRegistry::registerAggregateEmptyResultResolver(
    const std::vector<std::string>& names,
    AggregateEmptyResultResolver resolver) {
  folly::F14FastSet<std::string_view> seen;
  for (const auto& name : names) {
    VELOX_USER_CHECK(!name.empty(), "Function name cannot be empty");
    VELOX_USER_CHECK(
        seen.insert(name).second, "Duplicate function name: {}", name);
    if (aggregateEmptyResultResolvers_.contains(name)) {
      return false;
    }
  }
  for (const auto& name : names) {
    aggregateEmptyResultResolvers_.emplace(name, resolver);
  }
  return true;
}

velox::Variant FunctionRegistry::aggregateResultForEmptyInput(
    std::string_view name,
    std::span<const TypeCP> argTypes) const {
  if (count_.has_value() && count_.value() == name) {
    return velox::Variant::create<velox::TypeKind::BIGINT>(0);
  }

  auto it = aggregateEmptyResultResolvers_.find(name);
  if (it != aggregateEmptyResultResolvers_.end()) {
    return it->second(name, argTypes);
  }

  return velox::Variant();
}

// static
const std::shared_ptr<FunctionRegistry>& FunctionRegistry::deprecatedGlobal() {
  static const auto kRegistry = std::make_shared<FunctionRegistry>();
  return kRegistry;
}

FunctionMetadataCP functionMetadata(std::string_view name) {
  return queryCtx()->functionRegistry().metadata(name);
}

bool isInferenceFunction(Name name) {
  return velox::exec::rpc::AsyncRPCFunctionRegistry::find(name).has_value();
}

FunctionSet functionBits(Name name, bool specialForm) {
  FunctionSet bits;

  if (!specialForm && !queryCtx()->functionRegistry().rewrites(name).empty()) {
    bits = bits | FunctionSet::kRewrite;
  }

  if (specialForm) {
    bits = bits | FunctionSet::kNonDefaultNullBehavior;
  } else if (
      const auto inference =
          velox::exec::rpc::AsyncRPCFunctionRegistry::find(name)) {
    bits = bits | FunctionSet::kInference;
    if (!inference->metadata.deterministic) {
      bits = bits | FunctionSet::kNonDeterministic;
    }
    if (!inference->metadata.defaultNullBehavior) {
      bits = bits | FunctionSet::kNonDefaultNullBehavior;
    }
  } else {
    const auto deterministic = velox::isDeterministic(name);
    if (!deterministic.has_value()) {
      // A function known only by its metadata, such as one that translation
      // rewrites into other expressions.
      VELOX_CHECK_NOT_NULL(
          functionMetadata(name), "Function not found: {}", name);
      return bits;
    }
    if (!deterministic.value()) {
      bits = bits | FunctionSet::kNonDeterministic;
    }

    const auto defaultNullBehavior = velox::isDefaultNullBehavior(name);
    VELOX_CHECK(
        defaultNullBehavior.has_value(), "Function not found: {}", name);
    if (!defaultNullBehavior.value()) {
      bits = bits | FunctionSet::kNonDefaultNullBehavior;
    }
  }

  return bits;
}

} // namespace facebook::axiom::optimizer
