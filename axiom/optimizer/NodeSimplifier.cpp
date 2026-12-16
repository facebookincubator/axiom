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

#include "axiom/optimizer/NodeSimplifier.h"

#include <folly/container/F14Set.h>

#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/NonNullOutput.h"
#include "axiom/optimizer/PlanUtils.h"
#include "axiom/optimizer/PrecomputeProjections.h"
#include "axiom/optimizer/RedundantKeys.h"

namespace facebook::axiom::optimizer {
namespace {

using SimplifiedNode = NodeSimplifier::SimplifiedNode;

// Returns an empty result whose original layout is 'columns'.
SimplifiedNode emptyResult(ColumnVector columns) {
  return {nullptr, {}, std::move(columns)};
}

// Returns the empty result of a node that passes 'input' through. Its layout is
// the input's columns before any renames: 'input.originalColumns' when set,
// otherwise the columns of the key's input node.
SimplifiedNode emptyPassThroughResult(
    NodeCP keyInput,
    const SimplifiedNode& input) {
  return emptyResult(
      input.originalColumns.empty() ? keyInput->outputColumns()
                                    : input.originalColumns);
}

// Replaces each key in 'keyLists' that is not a column with a column computed
// by a Project over 'input', records the computed columns in 'substitutions',
// and returns the node the keys read.
NodeCP keysToColumns(
    NodeCP input,
    std::initializer_list<ExprVector*> keyLists,
    PlanSubstitutions& substitutions,
    Builder& builder,
    ExprSimplifier& simplifier) {
  PrecomputeProjections precompute{input, builder, simplifier};
  for (ExprVector* keys : keyLists) {
    *keys = precompute.toColumns(*keys, /*allowConstant=*/false);
  }
  substitutions.merge(precompute.computedColumns());
  return std::move(precompute).node();
}

} // namespace

ExprVector NodeSimplifier::simplifyExpressions(
    const PlanSubstitutions& substitutions,
    const ExprVector& expressions) {
  ExprVector simplified = substitutions.apply(expressions, exprs_);
  for (ExprCP& expression : simplified) {
    expression = simplifier_.simplify(expression);
  }
  return simplified;
}

void NodeSimplifier::simplifyPartitionKeys(
    const PlanSubstitutions& substitutions,
    ExprVector& keys) {
  keys = simplifyExpressions(substitutions, keys);
  RedundantKeys::dropFromPartitionKeys(keys);
}

void NodeSimplifier::simplifyOrderKeys(
    const PlanSubstitutions& substitutions,
    const ExprVector& partitionKeys,
    ExprVector& keys,
    OrderTypeVector& types) {
  keys = simplifyExpressions(substitutions, keys);
  RedundantKeys::dropFromSortKeys(partitionKeys, keys, types);
}

PlanSubstitutions NodeSimplifier::visibleSubstitutions(
    PlanSubstitutions substitutions,
    NodeCP output) {
  substitutions.retainVisible(output->outputColumns(), exprs_);
  return substitutions;
}

ExprVector NodeSimplifier::restoreColumnPositions(
    NodeCP& input,
    const ExprVector& positions,
    const ExprVector& replacements) {
  VELOX_CHECK_EQ(positions.size(), replacements.size());
  ExprVector restoredExpressions(
      input->outputColumns().begin(), input->outputColumns().end());
  ColumnVector restoredOutputs = input->outputColumns();
  PlanObjectSet restoredSet = PlanObjectSet::fromObjects(restoredOutputs);
  ExprVector result;
  result.reserve(positions.size());
  for (size_t i = 0; i < positions.size(); ++i) {
    ExprCP position = positions[i];
    ExprCP replacement = replacements[i];
    if (replacement->isColumn()) {
      result.push_back(replacement);
      continue;
    }
    // A key may already be an expression (including a literal) before input
    // substitutions are applied. Emission precomputes such expression keys;
    // only a replaced column needs its original identity restored here.
    if (!position->isColumn()) {
      result.push_back(replacement);
      continue;
    }
    ColumnCP column = position->as<Column>();
    if (!restoredSet.contains(column)) {
      restoredExpressions.push_back(replacement);
      restoredOutputs.push_back(column);
      restoredSet.add(column);
    }
    result.push_back(column);
  }
  if (restoredOutputs.size() != input->outputColumns().size()) {
    input = PrecomputeProjections::makeProject(
        input,
        std::move(restoredExpressions),
        std::move(restoredOutputs),
        builder_,
        simplifier_);
  }
  return result;
}

ColumnVector NodeSimplifier::restoreColumnPositions(
    NodeCP& input,
    const ColumnVector& positions,
    const PlanSubstitutions& substitutions) {
  ExprVector expressions = toExprs(positions);
  ExprVector replacements = substitutions.apply(expressions, exprs_);
  ExprVector restored =
      restoreColumnPositions(input, expressions, replacements);
  return toColumns(restored);
}

NodeCP NodeSimplifier::restoreExactLayout(
    NodeCP input,
    const ColumnVector& outputColumns,
    const PlanSubstitutions& substitutions) {
  return substitutions.restore(
      input, outputColumns, exprs_, builder_, simplifier_);
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(Values::Key key) {
  const Values* values = builder_.make<Values>(std::move(key));
  if (values->cardinality() == 0) {
    return emptyResult(values->outputColumns());
  }
  if (values->cardinality() != 1 || values->rows() == nullptr) {
    return {values, {}};
  }

  PlanSubstitutions substitutions;
  const ColumnVector outputColumns = values->outputColumns();
  for (size_t i = 0; i < outputColumns.size(); ++i) {
    substitutions.add(
        outputColumns[i],
        builder_.makeLiteral(
            velox::Variant(values->valueAt(0, i)),
            outputColumns[i]->value().type));
  }
  NodeCP output =
      builder_.make<Values>({values->source(), values->rows(), {}, {}});
  return {output, std::move(substitutions)};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(Scan::Key key) {
  return {builder_.make<Scan>(std::move(key)), {}};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(WorkingTable::Key key) {
  return {builder_.make<WorkingTable>(std::move(key)), {}};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Filter::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return input;
  }

  ExprVector predicates = input.substitutions.apply(key.predicates, exprs_);
  NonNullOutput nonNullOutput{simplifier_};
  const PlanObjectSet& nonNullColumns = nonNullOutput.get(input.node);
  for (ExprCP& predicate : predicates) {
    predicate = simplifier_.simplify(predicate, nonNullColumns);
  }
  ExprVector kept;
  if (simplifier_.simplifyFilter(predicates, kept)) {
    return emptyPassThroughResult(key.input, input);
  }

  NodeCP output = input.node;
  if (!kept.empty()) {
    output = builder_.make<Filter>({input.node, std::move(kept)});
  }
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Project::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }

  key.input = input.node;
  key.exprs = simplifyExpressions(input.substitutions, key.exprs);
  VELOX_CHECK_EQ(key.exprs.size(), key.outputColumns.size());

  ExprVector keptExpressions;
  ColumnVector keptOutputs;
  // Project expressions already include input substitutions, so their output
  // mappings supersede input mappings for reused column identities.
  PlanSubstitutions outputSubstitutions{std::move(input.substitutions)};
  keptExpressions.reserve(key.exprs.size());
  keptOutputs.reserve(key.outputColumns.size());
  for (size_t i = 0; i < key.exprs.size(); ++i) {
    ExprCP expression = key.exprs[i];
    ColumnCP output = key.outputColumns[i];
    if (expression->isLiteral()) {
      outputSubstitutions.set(output, expression);
      continue;
    }
    keptExpressions.push_back(expression);
    keptOutputs.push_back(output);
    if (!expression->isColumn()) {
      outputSubstitutions.erase(output);
      outputSubstitutions.addIfAbsent(expression, output);
    }
  }

  bool isCompleteRename = !keptOutputs.empty() &&
      keptOutputs.size() == input.node->outputColumns().size();
  PlanObjectSet renamedInputs;
  for (size_t i = 0; isCompleteRename && i < keptOutputs.size(); ++i) {
    ExprCP expression = keptExpressions[i];
    isCompleteRename = expression->isColumn();
    if (isCompleteRename) {
      renamedInputs.add(expression->as<Column>());
      if (keptOutputs[i] != expression) {
        outputSubstitutions.set(keptOutputs[i], expression);
      }
    }
  }
  isCompleteRename = isCompleteRename &&
      renamedInputs.containsAll(input.node->outputColumns());

  NodeCP output = input.node;
  if (!isCompleteRename) {
    output = PrecomputeProjections::makeProject(
        input.node,
        std::move(keptExpressions),
        std::move(keptOutputs),
        builder_,
        simplifier_);
  }
  outputSubstitutions.retainVisible(output->outputColumns(), exprs_);
  return {output, std::move(outputSubstitutions)};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Sort::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return input;
  }
  key.input = input.node;
  simplifyOrderKeys(
      input.substitutions, /*partitionKeys=*/{}, key.orderKeys, key.orderTypes);
  NodeCP output = input.node;
  if (!key.orderKeys.empty()) {
    key.input = keysToColumns(
        input.node,
        {&key.orderKeys},
        input.substitutions,
        builder_,
        simplifier_);
    output = builder_.make<Sort>(std::move(key));
  }
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Limit::Key key,
    SimplifiedNode input) {
  if (input.empty() || key.count == 0) {
    return emptyPassThroughResult(key.input, input);
  }
  if (Limit::keepsAllRows(input.node, key.offset, key.count)) {
    return input;
  }
  key.input = input.node;
  NodeCP output = builder_.make<Limit>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    TopN::Key key,
    SimplifiedNode input) {
  if (input.empty() || key.count == 0) {
    return emptyPassThroughResult(key.input, input);
  }
  key.input = input.node;
  simplifyOrderKeys(
      input.substitutions, /*partitionKeys=*/{}, key.orderKeys, key.orderTypes);
  NodeCP output = nullptr;
  if (key.orderKeys.empty()) {
    output = builder_.make<Limit>({input.node, key.offset, key.count});
  } else {
    key.input = keysToColumns(
        input.node,
        {&key.orderKeys},
        input.substitutions,
        builder_,
        simplifier_);
    output = builder_.make<TopN>(std::move(key));
  }
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

namespace {

// Positions of the aggregates that one registered combiner receives.
struct CombinerGroup {
  const FunctionRegistry::AggregateCombiner* combiner;
  std::vector<size_t> positions;
};

// Groups the positions of 'aggregates' by their registered combiner, in order
// of first appearance. Skips aggregates with no combiner.
std::vector<CombinerGroup> groupByCombiner(
    const AggregateCallVector& aggregates) {
  const auto& registry = queryCtx()->functionRegistry();
  std::vector<CombinerGroup> groups;
  for (size_t i = 0; i < aggregates.size(); ++i) {
    const auto* combiner = registry.aggregateCombiner(aggregates[i]->name());
    if (combiner == nullptr) {
      continue;
    }
    auto it = std::ranges::find(groups, combiner, &CombinerGroup::combiner);
    if (it == groups.end()) {
      groups.push_back({combiner, {i}});
    } else {
      it->positions.push_back(i);
    }
  }
  return groups;
}

// Puts the aggregate of 'combined' at the first position it replaces,
// marks its other positions 'removed', and maps the output of each replaced
// aggregate to its result. 'members' are the aggregates the combiner received
// and 'positions' their positions in 'aggregates' and 'outputs'.
void applyCombinedAggregate(
    const FunctionRegistry::CombinedAggregate& combined,
    std::span<const AggregateCP> members,
    const std::vector<size_t>& positions,
    AggregateCallVector& aggregates,
    ColumnVector& outputs,
    std::vector<bool>& removed,
    PlanSubstitutions& substitutions) {
  VELOX_CHECK_GE(
      combined.replaced.size(),
      2,
      "A combined aggregate must replace two or more aggregates");
  const ColumnCP column =
      Column::create("combined", combined.aggregate->value());
  const ExprVector results = combined.results(column);
  VELOX_CHECK_EQ(
      results.size(),
      combined.replaced.size(),
      "A combined aggregate must have one result per replaced aggregate");

  const size_t first = positions[std::ranges::min(combined.replaced)];
  for (size_t i = 0; i < results.size(); ++i) {
    AggregateCP aggregate = members[combined.replaced[i]];
    const size_t position = positions[combined.replaced[i]];
    VELOX_CHECK(
        !removed[position] && aggregates[position] == aggregate,
        "An aggregate must be replaced by at most one combined aggregate: {}",
        aggregate->toString());
    VELOX_CHECK(
        results[i]->value().type == aggregate->value().type,
        "A combined result must keep the aggregate's type: {} -> {}",
        aggregate->toString(),
        results[i]->toString());
    substitutions.add(outputs[position], results[i]);
    removed[position] = position != first;
  }
  aggregates[first] = combined.aggregate;
  outputs[first] = column;
}

// Replaces the aggregates each registered combiner combines with the
// combined aggregate and maps the output of each replaced aggregate to
// its result. 'outputs' holds the output column of each aggregate.
void combineAggregates(
    AggregateCallVector& aggregates,
    ColumnVector& outputs,
    PlanSubstitutions& substitutions,
    ExprFactory& exprs) {
  std::vector<bool> removed(aggregates.size(), false);
  for (const CombinerGroup& group : groupByCombiner(aggregates)) {
    if (group.positions.size() < 2) {
      continue;
    }
    std::vector<AggregateCP> members;
    for (size_t position : group.positions) {
      members.push_back(aggregates[position]);
    }
    for (const auto& combined : (*group.combiner)(members, exprs)) {
      applyCombinedAggregate(
          combined,
          members,
          group.positions,
          aggregates,
          outputs,
          removed,
          substitutions);
    }
  }

  size_t numKept{0};
  for (size_t i = 0; i < aggregates.size(); ++i) {
    if (!removed[i]) {
      aggregates[numKept] = aggregates[i];
      outputs[numKept] = outputs[i];
      ++numKept;
    }
  }
  aggregates.resize(numKept);
  outputs.resize(numKept);
}

} // namespace

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Aggregation::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    if (!key.groupingKeys.empty() && key.globalGroupingSets.empty()) {
      return emptyResult(std::move(key.outputColumns));
    }

    // A global aggregate, including an aggregate with a global grouping set,
    // manufactures its default row(s) over empty input. Keep an explicitly
    // empty input under the Aggregate so Velox produces those rows.
    key.input = builder_.makeEmptyValues(input.outputColumns());
    return {builder_.make<Aggregation>(std::move(key)), {}};
  }

  VELOX_CHECK_EQ(key.step, AggregateStep::kSingle);
  key.input = input.node;
  key.groupingKeys = simplifyExpressions(input.substitutions, key.groupingKeys);
  key.aggregates = input.substitutions.apply(key.aggregates, exprs_, builder_);

  const size_t originalNumKeys = key.groupingKeys.size();
  VELOX_CHECK_GE(key.outputColumns.size(), originalNumKeys);

  PlanSubstitutions outputSubstitutions;
  ExprVector keptKeys;
  ColumnVector keptKeyOutputs;
  folly::F14FastMap<ExprCP, ColumnCP> firstOutputForKey;
  for (size_t i = 0; i < originalNumKeys; ++i) {
    ExprCP groupingKey = key.groupingKeys[i];
    ColumnCP output = key.outputColumns[i];
    if (!keepsGroupingKey(key.groupingKeys, i)) {
      outputSubstitutions.add(output, groupingKey);
      continue;
    }

    const auto [it, inserted] = firstOutputForKey.emplace(groupingKey, output);
    if (!inserted) {
      if (output != it->second) {
        outputSubstitutions.add(output, it->second);
      }
      continue;
    }
    keptKeys.push_back(groupingKey);
    keptKeyOutputs.push_back(output);
  }

  AggregateCallVector keptAggregates;
  ColumnVector keptAggregateOutputs;
  for (size_t i = 0; i < key.aggregates.size(); ++i) {
    const auto* aggregate = key.aggregates[i];

    ExprCP condition = aggregate->condition();
    if (condition != nullptr) {
      condition = simplifier_.simplify(condition);
      if (isConstantNull(condition) || isConstantFalse(condition)) {
        outputSubstitutions.add(
            key.outputColumns[originalNumKeys + i],
            builder_.makeLiteral(
                aggregate->emptyInputResult(), aggregate->value().type));
        continue;
      }

      if (isConstantTrue(condition)) {
        condition = nullptr;
      }

      aggregate = builder_.replaceCondition(aggregate, condition);
    }

    keptAggregates.push_back(aggregate);
    keptAggregateOutputs.push_back(key.outputColumns[originalNumKeys + i]);
  }
  combineAggregates(
      keptAggregates, keptAggregateOutputs, outputSubstitutions, exprs_);
  keptKeyOutputs.insert(
      keptKeyOutputs.end(),
      keptAggregateOutputs.begin(),
      keptAggregateOutputs.end());
  key.groupingKeys = std::move(keptKeys);
  key.aggregates = std::move(keptAggregates);
  key.outputColumns = std::move(keptKeyOutputs);

  NodeCP output = key.groupingKeys.empty() && key.aggregates.empty() &&
          key.globalGroupingSets.empty()
      ? builder_.makeSingleRowValues({}, ColumnVector{})
      : static_cast<NodeCP>(builder_.make<Aggregation>(std::move(key)));
  input.substitutions.retainVisible(output->outputColumns(), exprs_);
  outputSubstitutions.merge(input.substitutions);
  outputSubstitutions.retainVisible(output->outputColumns(), exprs_);
  return {output, std::move(outputSubstitutions)};
}

// static
bool NodeSimplifier::keepsGroupingKey(
    const ExprVector& groupingKeys,
    size_t index) {
  const auto isLiteral = [](ExprCP key) { return key->isLiteral(); };
  return !isLiteral(groupingKeys[index]) ||
      (index == 0 && std::ranges::all_of(groupingKeys, isLiteral));
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    GroupId::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }

  key.input = input.node;
  const size_t originalNumKeys = key.groupingKeys.size();
  VELOX_CHECK_EQ(originalNumKeys, key.groupingKeyColumns.size());
  ExprVector rewrittenKeys =
      simplifyExpressions(input.substitutions, key.groupingKeys);

  PlanSubstitutions outputSubstitutions;
  ExprVector keptKeys;
  ColumnVector keptKeyColumns;
  std::vector<int32_t> oldToNew(originalNumKeys, -1);
  std::vector<bool> nonNullLiteral(originalNumKeys, false);
  for (size_t i = 0; i < originalNumKeys; ++i) {
    ExprCP rewritten = rewrittenKeys[i];
    if (isConstantNull(rewritten)) {
      outputSubstitutions.add(key.groupingKeyColumns[i], rewritten);
      continue;
    }

    oldToNew[i] = keptKeys.size();
    if (rewritten->isLiteral()) {
      VELOX_CHECK(key.groupingKeys[i]->isColumn());
      nonNullLiteral[i] = true;
      keptKeys.push_back(key.groupingKeys[i]);
    } else {
      keptKeys.push_back(rewritten);
    }
    keptKeyColumns.push_back(key.groupingKeyColumns[i]);
  }

  QGVector<QGVector<int32_t>> groupingSets;
  groupingSets.reserve(key.groupingSets.size());
  std::vector<bool> presentInEverySet(originalNumKeys, true);
  for (const auto& groupingSet : key.groupingSets) {
    std::vector<bool> present(originalNumKeys, false);
    QGVector<int32_t> keptSet;
    for (int32_t index : groupingSet) {
      VELOX_CHECK_GE(index, 0);
      VELOX_CHECK_LT(index, originalNumKeys);
      present[index] = true;
      if (oldToNew[index] >= 0) {
        keptSet.push_back(oldToNew[index]);
      }
    }
    for (size_t i = 0; i < originalNumKeys; ++i) {
      presentInEverySet[i] = presentInEverySet[i] && present[i];
    }
    groupingSets.push_back(std::move(keptSet));
  }

  // Non-NULL constants must remain columns because a set that omits one emits
  // NULL. Restore them immediately below GroupId. They are reportable only
  // when every set contains the key.
  ExprVector keptOriginals;
  ExprVector keptReplacements;
  keptOriginals.reserve(keptKeys.size());
  keptReplacements.reserve(keptKeys.size());
  for (size_t i = 0; i < originalNumKeys; ++i) {
    if (oldToNew[i] >= 0) {
      keptOriginals.push_back(key.groupingKeys[i]);
      keptReplacements.push_back(rewrittenKeys[i]);
    }
    if (nonNullLiteral[i] && presentInEverySet[i]) {
      outputSubstitutions.add(key.groupingKeyColumns[i], rewrittenKeys[i]);
    }
  }
  keptKeys = restoreColumnPositions(key.input, keptOriginals, keptReplacements);

  ExprVector aggregationInputs =
      simplifyExpressions(input.substitutions, key.aggregationInputs);
  ExprVector keptAggregationInputs;
  ColumnVector keptAggregationOutputs;
  keptAggregationInputs.reserve(aggregationInputs.size());
  keptAggregationOutputs.reserve(aggregationInputs.size());
  PrecomputeProjections precompute{key.input, builder_, simplifier_};
  for (size_t i = 0; i < aggregationInputs.size(); ++i) {
    ExprCP rewritten = aggregationInputs[i];
    ColumnCP originalOutput = key.outputColumns[originalNumKeys + i];
    if (rewritten->isLiteral()) {
      outputSubstitutions.add(originalOutput, rewritten);
      continue;
    }
    ColumnCP rewrittenColumn = precompute.toColumn(rewritten)->as<Column>();
    keptAggregationInputs.push_back(rewrittenColumn);
    keptAggregationOutputs.push_back(rewrittenColumn);
    if (originalOutput != rewrittenColumn) {
      outputSubstitutions.add(originalOutput, rewrittenColumn);
    }
  }
  key.input = std::move(precompute).node();

  key.aggregationInputs = std::move(keptAggregationInputs);
  key.groupingKeys = std::move(keptKeys);
  key.groupingKeyColumns = std::move(keptKeyColumns);
  key.groupingSets = std::move(groupingSets);

  ColumnVector outputColumns = key.groupingKeyColumns;
  appendAll(outputColumns, keptAggregationOutputs);
  outputColumns.push_back(key.groupId);
  key.outputColumns = std::move(outputColumns);

  NodeCP output = builder_.make<GroupId>(std::move(key));
  outputSubstitutions.retainVisible(output->outputColumns(), exprs_);
  return {output, std::move(outputSubstitutions)};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Window::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }
  if (key.functions.empty()) {
    return input;
  }

  key.input = input.node;
  simplifyPartitionKeys(input.substitutions, key.partitionKeys);

  key.orderKeys = simplifyExpressions(input.substitutions, key.orderKeys);
  for (auto& function : key.functions) {
    function.call = input.substitutions.apply(function.call, exprs_);
    const auto simplifyBound = [&](ExprCP& value) {
      if (value == nullptr) {
        return;
      }
      ExprCP replacement =
          simplifier_.simplify(input.substitutions.apply(value, exprs_));
      if (function.frame.type == logical_plan::WindowExpr::WindowType::kRange) {
        value = restoreColumnPositions(
            key.input, ExprVector{value}, ExprVector{replacement})[0];
      } else {
        value = replacement;
      }
    };
    simplifyBound(function.frame.startValue);
    simplifyBound(function.frame.endValue);
  }

  const bool hasKRangeFrame =
      std::ranges::any_of(key.functions, [](const Window::Function& function) {
        return function.frame.isKRangeFrame();
      });
  const bool hasConstantOrderKey =
      key.orderKeys.size() == 1 && key.orderKeys.front()->isLiteral();
  // Every row is a peer when the sole RANGE key is constant. Offset frames
  // retain their key so Velox validates the offset value.
  if (hasConstantOrderKey && !hasKRangeFrame) {
    for (auto& function : key.functions) {
      if (function.frame.type == logical_plan::WindowExpr::WindowType::kRange) {
        function.frame = Frame::wholePartition();
      }
    }
  }
  if (!hasKRangeFrame) {
    RedundantKeys::dropFromSortKeys(
        key.partitionKeys, key.orderKeys, key.orderTypes);
  }

  if (key.orderKeys.empty()) {
    for (auto& function : key.functions) {
      if (function.frame.type != logical_plan::WindowExpr::WindowType::kRange) {
        continue;
      }
      if (function.frame.startType ==
          logical_plan::WindowExpr::BoundType::kCurrentRow) {
        function.frame.startType =
            logical_plan::WindowExpr::BoundType::kUnboundedPreceding;
      }
      if (function.frame.endType ==
          logical_plan::WindowExpr::BoundType::kCurrentRow) {
        function.frame.endType =
            logical_plan::WindowExpr::BoundType::kUnboundedFollowing;
      }
    }
  }

  // The sole key of a RANGE frame that measures a bound on it stays when it
  // equals a partition key. Velox needs the key lists disjoint, so it gets a
  // column of its own.
  const bool orderKeyRepeatsPartitionKey = key.orderKeys.size() == 1 &&
      std::ranges::find(key.partitionKeys, key.orderKeys.front()) !=
          key.partitionKeys.end();
  PrecomputeProjections precompute{key.input, builder_, simplifier_};
  key.partitionKeys =
      precompute.toColumns(key.partitionKeys, /*allowConstant=*/false);
  for (ExprCP& orderKey : key.orderKeys) {
    orderKey = precompute.toColumn(
        orderKey,
        orderKeyRepeatsPartitionKey ? Column::create("__p", orderKey->value())
                                    : nullptr);
  }
  for (auto& function : key.functions) {
    const auto* call = function.call->as<Call>();
    function.call = exprs_.rebuildCall(
        call, precompute.toColumns(call->args(), /*allowConstant=*/true));
  }
  input.substitutions.merge(precompute.computedColumns());
  VELOX_CHECK_GE(key.outputColumns.size(), key.functions.size());
  ColumnVector functionOutputs(
      key.outputColumns.end() - key.functions.size(), key.outputColumns.end());
  key.input = std::move(precompute).node();
  key.outputColumns = key.input->outputColumns();
  appendAll(key.outputColumns, functionOutputs);

  NodeCP output = builder_.make<Window>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Inference::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }
  key.input = input.node;
  key.call = input.substitutions.apply(key.call, exprs_);
  key.outputColumns = input.node->outputColumns();
  key.outputColumns.push_back(key.result);
  NodeCP output = builder_.make<Inference>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    PythonCall::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }
  // The output keeps the input columns it had, as the input's substitutions
  // replace them, and the results it had.
  PlanObjectSet outputs;
  for (ColumnCP column : key.outputColumns) {
    ExprCP replacement = input.substitutions.apply(column, exprs_);
    if (replacement->isColumn()) {
      outputs.add(replacement);
    }
  }
  key.input = input.node;
  for (auto& call : key.calls) {
    call.args = input.substitutions.apply(call.args, exprs_);
  }
  key.outputColumns =
      PythonCall::outputColumnsIn(input.node, key.calls, outputs);
  NodeCP output = builder_.make<PythonCall>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    RowNumber::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }

  simplifyPartitionKeys(input.substitutions, key.partitionKeys);

  NodeCP output = input.node;
  if (key.rankColumn != nullptr || key.limit.has_value()) {
    key.input = keysToColumns(
        input.node,
        {&key.partitionKeys},
        input.substitutions,
        builder_,
        simplifier_);
    key.outputColumns = key.input->outputColumns();
    if (key.rankColumn != nullptr) {
      key.outputColumns.push_back(key.rankColumn);
    }
    output = builder_.make<RowNumber>(std::move(key));
  }
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    TopNRowNumber::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }

  simplifyPartitionKeys(input.substitutions, key.partitionKeys);
  simplifyOrderKeys(
      input.substitutions, key.partitionKeys, key.orderKeys, key.orderTypes);

  if (key.orderKeys.empty()) {
    if (key.rankFunction == TopNRowNumber::RankFunction::kRowNumber) {
      NodeCP inputNode = input.node;
      return make(
          RowNumber::Key{
              inputNode,
              std::move(key.partitionKeys),
              key.limit,
              key.rankColumn,
              std::move(key.outputColumns),
          },
          std::move(input));
    }
    if (key.rankColumn != nullptr) {
      input.substitutions.add(
          key.rankColumn,
          builder_.makeLiteral(
              velox::Variant(int64_t{1}), key.rankColumn->value().type));
    }
    input.substitutions =
        visibleSubstitutions(std::move(input.substitutions), input.node);
    return input;
  }

  key.input = keysToColumns(
      input.node,
      {&key.partitionKeys, &key.orderKeys},
      input.substitutions,
      builder_,
      simplifier_);
  key.outputColumns = key.input->outputColumns();
  if (key.rankColumn != nullptr) {
    key.outputColumns.push_back(key.rankColumn);
  }
  NodeCP output = builder_.make<TopNRowNumber>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Unnest::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }
  key.input = input.node;
  key.unnestExpressions =
      simplifyExpressions(input.substitutions, key.unnestExpressions);

  PlanSubstitutions outputSubstitutions{input.substitutions};
  folly::F14FastMap<ColumnCP, ExprCP> rewrittenReplicated;
  ColumnVector replicatedColumns;
  PlanObjectSet addedReplicated;
  replicatedColumns.reserve(key.replicatedColumns.size());
  PrecomputeProjections precompute{key.input, builder_, simplifier_};
  for (ColumnCP column : key.replicatedColumns) {
    ExprCP replacement = input.substitutions.apply(column, exprs_);
    if (replacement->isLiteral()) {
      rewrittenReplicated.emplace(column, replacement);
      outputSubstitutions.add(column, replacement);
      continue;
    }
    ColumnCP replacementColumn = precompute.toColumn(replacement)->as<Column>();
    rewrittenReplicated.emplace(column, replacementColumn);
    if (!addedReplicated.contains(replacementColumn)) {
      replicatedColumns.push_back(replacementColumn);
      addedReplicated.add(replacementColumn);
    }
    if (replacement->isColumn() && replacementColumn != column) {
      outputSubstitutions.add(column, replacementColumn);
    }
  }
  key.replicatedColumns = std::move(replicatedColumns);

  ColumnVector outputColumns;
  PlanObjectSet addedOutputs;
  outputColumns.reserve(key.outputColumns.size());
  for (ColumnCP column : key.outputColumns) {
    const auto it = rewrittenReplicated.find(column);
    if (it == rewrittenReplicated.end()) {
      if (!addedOutputs.contains(column)) {
        outputColumns.push_back(column);
        addedOutputs.add(column);
      }
    } else if (it->second->isColumn()) {
      ColumnCP replacement = it->second->as<Column>();
      if (!addedOutputs.contains(replacement)) {
        outputColumns.push_back(replacement);
        addedOutputs.add(replacement);
      }
    }
  }
  key.outputColumns = std::move(outputColumns);

  NodeCP cardinalitySource = input.node;
  while (cardinalitySource->is(NodeType::kProject)) {
    cardinalitySource = cardinalitySource->as<Project>()->input();
  }
  if (Values::isSingleRowNoColumns(cardinalitySource)) {
    bool singletonArrays = true;
    PlanSubstitutions singletonSubstitutions;
    for (size_t i = 0; i < key.unnestExpressions.size(); ++i) {
      ExprCP expression = key.unnestExpressions[i];
      if (!expression->isLiteral() ||
          expression->value().type->kind() != velox::TypeKind::ARRAY ||
          expression->as<Literal>()->literal().isNull() ||
          expression->as<Literal>()->literal().array().size() != 1 ||
          key.unnestColumns[i].size() != 1) {
        singletonArrays = false;
        break;
      }
      ColumnCP output = key.unnestColumns[i].front();
      singletonSubstitutions.add(
          output,
          builder_.makeLiteral(
              velox::Variant(
                  expression->as<Literal>()->literal().array().front()),
              output->value().type));
    }
    if (singletonArrays) {
      if (key.ordinalityColumn != nullptr) {
        singletonSubstitutions.add(
            key.ordinalityColumn,
            builder_.makeLiteral(
                velox::Variant(int64_t{1}),
                key.ordinalityColumn->value().type));
      }
      if (key.markerColumn != nullptr) {
        singletonSubstitutions.add(
            key.markerColumn, builder_.makeBoolean(true));
      }
      outputSubstitutions.merge(singletonSubstitutions);
      outputSubstitutions.retainVisible(input.node->outputColumns(), exprs_);
      return {input.node, std::move(outputSubstitutions)};
    }
  }

  outputSubstitutions.merge(precompute.computedColumns());
  key.input = std::move(precompute).node();

  NodeCP output = builder_.make<Unnest>(std::move(key));
  outputSubstitutions.retainVisible(output->outputColumns(), exprs_);
  return {output, std::move(outputSubstitutions)};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Observe::Key key,
    SimplifiedNode input) {
  // Keeps the output columns whose substitution is a column. Other
  // substitutions stay visible above.
  PlanObjectSet outputs;
  for (ColumnCP column : key.outputColumns) {
    ExprCP replacement = input.substitutions.apply(column, exprs_);
    if (replacement->isColumn()) {
      outputs.add(replacement);
    }
  }
  key.input = materialize(input);
  key.aggregates = input.substitutions.apply(key.aggregates, exprs_, builder_);
  key.outputColumns.clear();
  for (ColumnCP column : key.input->outputColumns()) {
    if (outputs.contains(column)) {
      key.outputColumns.push_back(column);
    }
  }
  NodeCP output = builder_.make<Observe>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    EnforceDistinct::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return input;
  }

  key.input = input.node;
  ExprVector rewrittenKeys =
      simplifyExpressions(input.substitutions, key.distinctKeys);

  ExprVector keptOriginals;
  ExprVector keptKeys;
  folly::F14FastSet<ExprCP> seen;
  for (size_t i = 0; i < rewrittenKeys.size(); ++i) {
    ExprCP rewritten = rewrittenKeys[i];
    if (!rewritten->isLiteral() && seen.insert(rewritten).second) {
      keptOriginals.push_back(key.distinctKeys[i]);
      keptKeys.push_back(rewritten);
    }
  }

  // The node needs one key to express the assertion that the whole input has
  // at most one row.
  if (keptKeys.empty()) {
    VELOX_CHECK(!key.distinctKeys.empty());
    keptOriginals.push_back(key.distinctKeys.front());
    keptKeys.push_back(rewrittenKeys.front());
  }
  key.distinctKeys = restoreColumnPositions(key.input, keptOriginals, keptKeys);

  NodeCP output = builder_.make<EnforceDistinct>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    MarkDistinct::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }

  key.input = input.node;
  const ExprVector rewrittenKeys =
      simplifyExpressions(input.substitutions, key.distinctKeys);
  ExprVector originalKeys;
  ExprVector keptKeys;
  folly::F14FastSet<ExprCP> seen;
  for (size_t i = 0; i < rewrittenKeys.size(); ++i) {
    ExprCP rewritten = rewrittenKeys[i];
    if (rewritten->isLiteral() || !seen.insert(rewritten).second) {
      continue;
    }
    originalKeys.push_back(key.distinctKeys[i]);
    keptKeys.push_back(rewritten);
  }

  if (keptKeys.empty()) {
    VELOX_CHECK(!rewrittenKeys.empty());
    ExprCP rewritten = rewrittenKeys.front();
    ExprCP original = key.distinctKeys.front();
    if (original->isColumn()) {
      key.distinctKeys =
          restoreColumnPositions(key.input, {original}, {rewritten});
    } else {
      PrecomputeProjections precompute{
          key.input, builder_, simplifier_, /*projectAllInputs=*/true};
      key.distinctKeys = {precompute.toColumn(rewritten)};
      key.input = std::move(precompute).node();
    }
  } else {
    key.distinctKeys =
        restoreColumnPositions(key.input, originalKeys, keptKeys);
  }
  key.masks = restoreColumnPositions(key.input, key.masks, input.substitutions);
  key.outputColumns = key.input->outputColumns();
  appendAll(key.outputColumns, key.markers);

  NodeCP output = builder_.make<MarkDistinct>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    AssignUniqueId::Key key,
    SimplifiedNode input) {
  if (input.empty()) {
    ColumnVector columns = input.outputColumns();
    columns.push_back(key.idColumn);
    return emptyResult(std::move(columns));
  }
  key.input = input.node;
  NodeCP output = builder_.make<AssignUniqueId>(std::move(key));
  input.substitutions =
      visibleSubstitutions(std::move(input.substitutions), output);
  input.node = output;
  return input;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    EnforceSingleRow::Key key,
    SimplifiedNode input) {
  const ColumnVector sourceColumns = input.originalColumns.empty()
      ? key.input->outputColumns()
      : std::move(input.originalColumns);
  VELOX_CHECK_EQ(sourceColumns.size(), key.outputColumns.size());
  PlanSubstitutions outputSubstitutions;
  if (input.empty()) {
    for (ColumnCP output : key.outputColumns) {
      outputSubstitutions.add(
          output,
          builder_.makeLiteral(
              velox::Variant::null(output->value().type->kind()),
              output->value().type));
    }
    return {
        builder_.makeSingleRowValues({}, {}), std::move(outputSubstitutions)};
  }

  ExprVector keptReplacements;
  ColumnVector keptSources;
  ColumnVector keptOutputs;
  for (size_t i = 0; i < sourceColumns.size(); ++i) {
    ExprCP replacement = input.substitutions.apply(sourceColumns[i], exprs_);
    if (isConstantNull(replacement)) {
      outputSubstitutions.add(key.outputColumns[i], replacement);
      continue;
    }
    keptSources.push_back(sourceColumns[i]);
    keptReplacements.push_back(replacement);
    keptOutputs.push_back(key.outputColumns[i]);
  }

  key.input = input.node;
  ExprVector sourceExpressions =
      restoreColumnPositions(key.input, toExprs(keptSources), keptReplacements);
  ColumnVector restoredSources = toColumns(sourceExpressions);
  if (!std::ranges::equal(restoredSources, key.input->outputColumns())) {
    key.input = PrecomputeProjections::makeProject(
        key.input,
        std::move(sourceExpressions),
        restoredSources,
        builder_,
        simplifier_);
  }

  for (size_t i = 0; i < restoredSources.size(); ++i) {
    if (restoredSources[i] != keptSources[i]) {
      ColumnCP output = Column::createForNullExtendedValue(restoredSources[i]);
      outputSubstitutions.add(keptOutputs[i], output);
      keptOutputs[i] = output;
    }
  }
  key.outputColumns = std::move(keptOutputs);
  NodeCP output = builder_.make<EnforceSingleRow>(std::move(key));
  outputSubstitutions.retainVisible(output->outputColumns(), exprs_);
  return {output, std::move(outputSubstitutions)};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    TableWrite::Key key,
    SimplifiedNode input,
    const ColumnVector& originalOutputs) {
  if (input.empty()) {
    // A delete's input carries the row identity columns its write reads.
    key.input = builder_.makeEmptyValues(
        key.kind == connector::WriteKind::kDelete ? key.rowIdColumns
                                                  : toColumns(key.columnExprs));
  } else {
    key.input = input.node;
    if (key.kind != connector::WriteKind::kDelete) {
      const ColumnVector writtenColumns = toColumns(key.columnExprs);
      key.input =
          restoreExactLayout(key.input, writtenColumns, input.substitutions);
    }
  }

  SimplifiedNode result{builder_.make<TableWrite>(std::move(key)), {}};
  if (!originalOutputs.empty()) {
    VELOX_CHECK_EQ(originalOutputs.size(), result.node->outputColumns().size());
    for (size_t i = 0; i < originalOutputs.size(); ++i) {
      result.substitutions.add(
          originalOutputs[i], result.node->outputColumns()[i]);
    }
  }
  return result;
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    FixedPoint::Key key,
    SimplifiedNode anchor,
    SimplifiedNode step,
    SimplifiedNode convergence) {
  // The loop runs its step at least once, and a step can produce rows from an
  // empty state, so an empty anchor does not make the result empty.
  const ColumnVector stepColumns =
      step.empty() ? step.originalColumns : key.step->outputColumns();
  key.anchor = anchor.node == nullptr
      ? materialize(anchor)
      : restoreExactLayout(
            anchor.node, key.sourceColumns, anchor.substitutions);
  VELOX_USER_CHECK(
      step.empty() || step.node->requiredStates().contains(key.name),
      "FixedPoint step does not depend on the loop's state");
  if (step.empty()) {
    if (key.mode == FixedPointMode::kReplace) {
      return emptyResult(std::move(key.outputColumns));
    }
    VELOX_CHECK_EQ(key.outputColumns.size(), key.sourceColumns.size());
    PlanSubstitutions outputSubstitutions;
    for (size_t i = 0; i < key.outputColumns.size(); ++i) {
      outputSubstitutions.add(key.outputColumns[i], key.sourceColumns[i]);
    }
    return {key.anchor, std::move(outputSubstitutions)};
  }
  key.step = restoreExactLayout(step.node, stepColumns, step.substitutions);
  if (key.convergence != nullptr) {
    VELOX_USER_CHECK(
        !convergence.empty() &&
            convergence.node->requiredStates().contains(key.name),
        "FixedPoint convergence does not depend on the loop's state");
    key.convergence = restoreExactLayout(
        convergence.node,
        key.convergence->outputColumns(),
        convergence.substitutions);
  }
  return {builder_.make<FixedPoint>(key), {}};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Repeat::Key key,
    SimplifiedNode start,
    SimplifiedNode hop,
    std::optional<SimplifiedNode> end) {
  if (start.empty() || (end.has_value() && end->empty()) ||
      (hop.empty() && key.minHops > 0)) {
    return emptyResult(std::move(key.outputColumns));
  }
  // Without hops, only the walks of zero hops remain.
  if (hop.empty()) {
    key.maxHops = 0;
    hop = {builder_.makeEmptyValues(key.hop->outputColumns()), {}};
  }

  key.startKeys = start.substitutions.apply(key.startKeys, exprs_);
  key.hopSourceKeys = hop.substitutions.apply(key.hopSourceKeys, exprs_);
  key.hopDestinationKeys =
      hop.substitutions.apply(key.hopDestinationKeys, exprs_);
  const ExprVector noElements;
  if (key.distinct.has_value()) {
    key.distinct->hopElements =
        hop.substitutions.apply(key.distinct->hopElements, exprs_);
    key.distinct->excluded =
        start.substitutions.apply(key.distinct->excluded, exprs_);
  }
  const ExprVector& hopElements =
      key.distinct.has_value() ? key.distinct->hopElements : noElements;
  const ExprVector& excluded =
      key.distinct.has_value() ? key.distinct->excluded : noElements;
  key.endKeys = (end.has_value() ? end->substitutions : start.substitutions)
                    .apply(key.endKeys, exprs_);

  // An input outputs the columns the Repeat passes on from it and the columns
  // its keys read, restored to their identities where they are missing.
  const auto sideLayout = [&](NodeCP original,
                              const SimplifiedNode& side,
                              std::initializer_list<const ExprVector*> keys) {
    ColumnVector layout = original->outputsAmong(key.effectiveSourceColumns());
    PlanObjectSet keyColumns;
    for (const ExprVector* sideKeys : keys) {
      keyColumns.unionColumns(*sideKeys);
    }
    keyColumns.eraseAll(layout);
    keyColumns.forEach<Column>(
        [&](ColumnCP column) { layout.push_back(column); });
    const auto available =
        PlanObjectSet::fromObjects(side.node->outputColumns());
    const bool complete =
        std::all_of(layout.begin(), layout.end(), [&](ColumnCP column) {
          return available.contains(column);
        });
    return complete ? side.node
                    : restoreExactLayout(side.node, layout, side.substitutions);
  };
  if (end.has_value()) {
    key.start = sideLayout(key.start, start, {&key.startKeys, &excluded});
    key.end = sideLayout(key.end, *end, {&key.endKeys});
  } else {
    key.start =
        sideLayout(key.start, start, {&key.startKeys, &key.endKeys, &excluded});
  }
  key.hop = sideLayout(
      key.hop,
      hop,
      {&key.hopSourceKeys, &key.hopDestinationKeys, &hopElements});
  return {builder_.make<Repeat>(key), {}};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    UnionAll::Key key,
    std::vector<SimplifiedNode> inputs) {
  VELOX_CHECK_EQ(key.inputs.size(), inputs.size());
  VELOX_CHECK_EQ(key.legColumns.size(), inputs.size());

  NodeVector survivingInputs;
  QGVector<ColumnVector> survivingLegColumns;
  std::vector<SimplifiedNode> survivingResults;
  survivingInputs.reserve(inputs.size());
  survivingLegColumns.reserve(inputs.size());
  survivingResults.reserve(inputs.size());
  for (size_t i = 0; i < inputs.size(); ++i) {
    // PushdownAndPrune still materializes some known-empty branches as
    // zero-row Values. The nullptr form is NodeSimplifier's final empty
    // representation; accept Values during the caller migration.
    const bool empty = inputs[i].empty() ||
        (inputs[i].node->is(NodeType::kValues) &&
         inputs[i].node->as<Values>()->cardinality() == 0);
    if (empty) {
      continue;
    }
    survivingInputs.push_back(inputs[i].node);
    survivingLegColumns.push_back(std::move(key.legColumns[i]));
    survivingResults.push_back(std::move(inputs[i]));
  }

  if (survivingInputs.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }

  PlanSubstitutions outputSubstitutions;
  std::vector<bool> commonLiteralPositions(key.outputColumns.size(), false);
  for (size_t position = 0; position < key.outputColumns.size(); ++position) {
    ExprCP commonLiteral{nullptr};
    bool allSameLiteral = true;
    for (size_t leg = 0; leg < survivingResults.size(); ++leg) {
      ExprCP replacement = survivingResults[leg].substitutions.apply(
          survivingLegColumns[leg][position], exprs_);
      if (!replacement->isLiteral() ||
          (commonLiteral != nullptr && replacement != commonLiteral)) {
        allSameLiteral = false;
        break;
      }
      commonLiteral = replacement;
    }
    if (allSameLiteral && commonLiteral != nullptr) {
      outputSubstitutions.add(key.outputColumns[position], commonLiteral);
      commonLiteralPositions[position] = true;
    }
  }

  if (survivingInputs.size() == 1) {
    for (size_t position = 0; position < key.outputColumns.size(); ++position) {
      ExprCP replacement = survivingResults.front().substitutions.apply(
          survivingLegColumns.front()[position], exprs_);
      outputSubstitutions.addIfAbsent(key.outputColumns[position], replacement);
    }
    outputSubstitutions.retainVisible(
        survivingInputs.front()->outputColumns(), exprs_);
    return {survivingInputs.front(), std::move(outputSubstitutions)};
  }

  ColumnVector keptOutputs;
  QGVector<ColumnVector> keptLegColumns(survivingLegColumns.size());
  keptOutputs.reserve(key.outputColumns.size());
  for (size_t position = 0; position < key.outputColumns.size(); ++position) {
    if (commonLiteralPositions[position]) {
      continue;
    }
    keptOutputs.push_back(key.outputColumns[position]);
    for (size_t leg = 0; leg < survivingLegColumns.size(); ++leg) {
      keptLegColumns[leg].push_back(survivingLegColumns[leg][position]);
    }
  }
  key.outputColumns = std::move(keptOutputs);
  survivingLegColumns = std::move(keptLegColumns);

  for (size_t leg = 0; leg < survivingInputs.size(); ++leg) {
    NodeCP input = survivingInputs[leg];
    survivingLegColumns[leg] = restoreColumnPositions(
        input, survivingLegColumns[leg], survivingResults[leg].substitutions);
    survivingInputs[leg] = input;
  }

  NodeCP output = builder_.make<UnionAll>(
      {std::move(survivingInputs),
       std::move(survivingLegColumns),
       std::move(key.outputColumns)});
  outputSubstitutions.retainVisible(output->outputColumns(), exprs_);
  return {output, std::move(outputSubstitutions)};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    IndexLookupJoin::Key key,
    SimplifiedNode probe) {
  if (probe.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }
  key.probe = restoreExactLayout(
      probe.node, key.probe->outputColumns(), probe.substitutions);
  return {builder_.make<IndexLookupJoin>(std::move(key)), {}};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    VectorSearch::Key key,
    SimplifiedNode probe,
    SimplifiedNode build) {
  if (probe.empty() ||
      (build.empty() && key.joinType == velox::core::JoinType::kInner)) {
    return emptyResult(std::move(key.outputColumns));
  }
  const ColumnVector& probeLayout = probe.originalColumns.empty()
      ? key.left->outputColumns()
      : probe.originalColumns;
  const ColumnVector& buildLayout = build.originalColumns.empty()
      ? key.right->outputColumns()
      : build.originalColumns;
  key.left = restoreExactLayout(probe.node, probeLayout, probe.substitutions);
  key.right = build.empty()
      ? builder_.makeEmptyValues(buildLayout)
      : restoreExactLayout(build.node, buildLayout, build.substitutions);
  return {builder_.make<VectorSearch>(std::move(key)), {}};
}

NodeSimplifier::SimplifiedNode NodeSimplifier::make(
    Apply::Key key,
    SimplifiedNode input,
    SimplifiedNode body) {
  VELOX_CHECK(
      key.kind == velox::core::JoinType::kInner ||
      key.kind == velox::core::JoinType::kLeft ||
      key.kind == velox::core::JoinType::kLeftSemiProject);
  if (input.empty()) {
    return emptyResult(std::move(key.outputColumns));
  }

  const ColumnVector inputColumns = key.input->outputColumns();
  const ColumnVector bodyColumns =
      body.empty() ? body.originalColumns : key.body->outputColumns();
  const auto inputSet = PlanObjectSet::fromObjects(inputColumns);
  const auto bodySet = PlanObjectSet::fromObjects(bodyColumns);
  const ColumnVector sourceColumns = key.effectiveSourceColumns();
  VELOX_CHECK_EQ(sourceColumns.size(), key.outputColumns.size());

  const auto withoutBody = [&]() -> SimplifiedNode {
    if (key.kind == velox::core::JoinType::kInner) {
      return emptyResult(key.outputColumns);
    }
    PlanSubstitutions substitutions;
    for (size_t i = 0; i < sourceColumns.size(); ++i) {
      ExprCP replacement;
      if (inputSet.contains(sourceColumns[i])) {
        replacement = input.substitutions.apply(sourceColumns[i], exprs_);
      } else {
        const bool isMark =
            key.kind == velox::core::JoinType::kLeftSemiProject &&
            sourceColumns[i] == key.markColumn;
        replacement = isMark
            ? static_cast<ExprCP>(builder_.makeBoolean(false))
            : exprs_.makeNull(key.outputColumns[i]->value().type);
      }
      if (key.outputColumns[i] != replacement) {
        substitutions.add(key.outputColumns[i], replacement);
      }
    }
    substitutions.retainVisible(input.node->outputColumns(), exprs_);
    return {input.node, std::move(substitutions)};
  };
  if (body.empty()) {
    return withoutBody();
  }

  PlanSubstitutions allSubstitutions{input.substitutions};
  allSubstitutions.merge(body.substitutions);
  ExprVector filter;
  if (simplifier_.simplifyFilter(
          allSubstitutions.apply(key.filter, exprs_), filter)) {
    return withoutBody();
  }
  key.filter = std::move(filter);

  key.input = input.node;
  if (!key.correlationColumns.empty()) {
    key.correlationColumns = restoreColumnPositions(
        key.input, key.correlationColumns, input.substitutions);
  }
  if (key.inLhs != nullptr) {
    key.inLhs =
        simplifier_.simplify(input.substitutions.apply(key.inLhs, exprs_));
  }

  key.body = body.node;
  if (key.inBodyKey != nullptr) {
    key.inBodyKey = restoreColumnPositions(
        key.body,
        ExprVector{key.inBodyKey},
        simplifyExpressions(body.substitutions, {key.inBodyKey}))[0];
  }
  key.body = restoreExactLayout(key.body, bodyColumns, body.substitutions);

  PlanSubstitutions outputSubstitutions;
  for (size_t i = 0; i < sourceColumns.size(); ++i) {
    ExprCP replacement{nullptr};
    if (inputSet.contains(sourceColumns[i])) {
      replacement = input.substitutions.apply(sourceColumns[i], exprs_);
    } else if (bodySet.contains(sourceColumns[i])) {
      replacement = body.substitutions.apply(sourceColumns[i], exprs_);
      if (key.kind == velox::core::JoinType::kLeft &&
          !isConstantNull(replacement)) {
        continue;
      }
    }
    if (replacement != nullptr && key.outputColumns[i] != replacement) {
      outputSubstitutions.add(key.outputColumns[i], replacement);
    }
  }

  NodeCP output = builder_.make<Apply>(std::move(key));
  outputSubstitutions.retainVisible(output->outputColumns(), exprs_);
  return {output, std::move(outputSubstitutions)};
}

void NodeSimplifier::addJoinKeySubstitutions(
    velox::core::JoinType joinType,
    const ExprVector& leftKeys,
    const ExprVector& rightKeys,
    PlanSubstitutions& substitutions) {
  VELOX_CHECK_EQ(leftKeys.size(), rightKeys.size());
  const auto addRewrite = [&](ExprCP source, ExprCP target) {
    if (source != target) {
      substitutions.add(source, target);
    }
  };

  if (joinType == velox::core::JoinType::kFull) {
    for (size_t i = 0; i < leftKeys.size(); ++i) {
      ExprCP leftKey = leftKeys[i];
      ExprCP rightKey = rightKeys[i];
      if (leftKey->containsNonDefaultNullBehavior() ||
          rightKey->containsNonDefaultNullBehavior()) {
        continue;
      }
      ExprCP canonical = builder_.canonicalizeCoalesce(leftKey, rightKey);
      addRewrite(exprs_.makeCoalesce(leftKey, rightKey), canonical);
      addRewrite(exprs_.makeCoalesce(rightKey, leftKey), canonical);
    }
    return;
  }

  if (joinType != velox::core::JoinType::kInner &&
      joinType != velox::core::JoinType::kLeft &&
      joinType != velox::core::JoinType::kRight) {
    return;
  }
  const bool selectLeft = joinType != velox::core::JoinType::kRight;
  for (size_t i = 0; i < leftKeys.size(); ++i) {
    ExprCP leftKey = leftKeys[i];
    ExprCP rightKey = rightKeys[i];
    if (joinType == velox::core::JoinType::kInner && leftKey->isColumn() &&
        rightKey->isColumn()) {
      substitutions.addIfAbsent(rightKey, leftKey);
      rightKey = substitutions.apply(rightKey, exprs_);
    }
    ExprCP discarded = selectLeft ? rightKey : leftKey;
    if (joinType != velox::core::JoinType::kInner &&
        discarded->containsNonDefaultNullBehavior()) {
      continue;
    }

    ExprCP selected = selectLeft ? leftKey : rightKey;
    addRewrite(exprs_.makeCoalesce(leftKey, rightKey), selected);
    addRewrite(exprs_.makeCoalesce(rightKey, leftKey), selected);
  }
}

void NodeSimplifier::restoreOutputLayout(
    NodeCP& node,
    ColumnVector& outputColumns,
    const PlanSubstitutions& substitutions) {
  ColumnVector rewritten;
  rewritten.reserve(outputColumns.size());
  for (ColumnCP output : outputColumns) {
    ExprCP replacement = substitutions.apply(output, exprs_);
    if (!replacement->isColumn()) {
      node = restoreExactLayout(node, outputColumns, substitutions);
      return;
    }
    rewritten.push_back(replacement->as<Column>());
  }
  outputColumns = std::move(rewritten);
}

} // namespace facebook::axiom::optimizer
