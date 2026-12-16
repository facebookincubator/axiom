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

#include "axiom/functions/prestosql/ApproxPercentileCombiner.h"

#include <algorithm>

#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::functions::prestosql {
namespace {

// Returns the position of the percentile argument of an approx_percentile
// call: (x, percentile), (x, weight, percentile), (x, percentile, accuracy) or
// (x, weight, percentile, accuracy). The weight is BIGINT; the percentile and
// the accuracy are DOUBLE.
size_t percentileIndex(const optimizer::Aggregate& aggregate) {
  const bool hasWeight = aggregate.args().size() >= 3 &&
      aggregate.argAt(1)->value().type->isBigint();
  return hasWeight ? 2 : 1;
}

// Returns true if 'aggregate' takes a single non-NULL percentile literal.
bool hasPercentileLiteral(const optimizer::Aggregate& aggregate) {
  const size_t index = percentileIndex(aggregate);
  const auto* percentile = aggregate.argAt(index);
  return percentile->isLiteral() && percentile->value().type->isDouble() &&
      !aggregate.literalAt(index).isNull();
}

// Returns true if 'lhs' and 'rhs' differ at most in their percentile.
bool sameExceptPercentile(
    const optimizer::Aggregate& lhs,
    const optimizer::Aggregate& rhs) {
  const size_t index = percentileIndex(lhs);
  if (lhs.args().size() != rhs.args().size() || index != percentileIndex(rhs) ||
      lhs.isDistinct() != rhs.isDistinct() ||
      lhs.condition() != rhs.condition() ||
      lhs.orderKeys() != rhs.orderKeys() ||
      lhs.orderTypes() != rhs.orderTypes()) {
    return false;
  }
  for (size_t i = 0; i < lhs.args().size(); ++i) {
    if (i != index && lhs.argAt(i) != rhs.argAt(i)) {
      return false;
    }
  }
  return true;
}

// Combines the approx_percentile calls at 'members' of 'aggregates', which
// differ only in their percentile, into one call over an ARRAY of their
// distinct percentiles. The result for each call is its percentile's element.
optimizer::FunctionRegistry::CombinedAggregate combinePercentiles(
    std::span<const optimizer::AggregateCP> aggregates,
    std::span<const size_t> members,
    std::string_view elementAtName,
    optimizer::ExprFactory& factory) {
  const optimizer::Aggregate& first = *aggregates[members.front()];
  const size_t index = percentileIndex(first);

  std::vector<velox::Variant> percentiles;
  std::vector<size_t> elementIndices;
  elementIndices.reserve(members.size());
  for (size_t member : members) {
    const velox::Variant& percentile = aggregates[member]->literalAt(index);
    auto it = std::ranges::find(percentiles, percentile);
    if (it == percentiles.end()) {
      percentiles.push_back(percentile);
      it = percentiles.end() - 1;
    }
    elementIndices.push_back(it - percentiles.begin());
  }

  optimizer::ExprVector args = first.args();
  args[index] = factory.makeLiteral(
      velox::Variant::array(std::move(percentiles)),
      optimizer::toType(velox::ARRAY(velox::DOUBLE())));
  const auto* aggregate = factory.rebuildAggregate(&first, std::move(args));
  return {
      .aggregate = aggregate,
      .replaced = std::vector<size_t>(members.begin(), members.end()),
      .results = [factory,
                  elementAtName = optimizer::toName(elementAtName),
                  value = first.value(),
                  elementIndices =
                      std::move(elementIndices)](optimizer::ColumnCP column) {
        optimizer::ExprVector results;
        results.reserve(elementIndices.size());
        for (size_t elementIndex : elementIndices) {
          results.push_back(factory.makeCall(
              elementAtName,
              value,
              {column,
               factory.makeLiteral(
                   velox::Variant(static_cast<int64_t>(elementIndex + 1)),
                   optimizer::toType(velox::BIGINT()))},
              /*specialForm=*/false));
        }
        return results;
      }};
}

// Returns the groups of two or more 'aggregates', by position, that have a
// percentile literal and differ only in it.
std::vector<std::vector<size_t>> groupByPercentile(
    std::span<const optimizer::AggregateCP> aggregates) {
  std::vector<std::vector<size_t>> groups;
  std::vector<bool> grouped(aggregates.size(), false);
  for (size_t i = 0; i < aggregates.size(); ++i) {
    if (grouped[i] || !hasPercentileLiteral(*aggregates[i])) {
      continue;
    }
    std::vector<size_t> group{i};
    for (size_t j = i + 1; j < aggregates.size(); ++j) {
      if (!grouped[j] && hasPercentileLiteral(*aggregates[j]) &&
          sameExceptPercentile(*aggregates[i], *aggregates[j])) {
        group.push_back(j);
        grouped[j] = true;
      }
    }
    if (group.size() >= 2) {
      groups.push_back(std::move(group));
    }
  }
  return groups;
}

} // namespace

// static
std::vector<optimizer::FunctionRegistry::CombinedAggregate>
ApproxPercentileCombiner::combine(
    std::span<const optimizer::AggregateCP> aggregates,
    std::string_view elementAtName,
    optimizer::ExprFactory& factory) {
  std::vector<optimizer::FunctionRegistry::CombinedAggregate> combined;
  for (const auto& group : groupByPercentile(aggregates)) {
    combined.push_back(
        combinePercentiles(aggregates, group, elementAtName, factory));
  }
  return combined;
}

} // namespace facebook::axiom::functions::prestosql
