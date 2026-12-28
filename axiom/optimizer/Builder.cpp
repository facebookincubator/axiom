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

#include "axiom/optimizer/Builder.h"
#include "axiom/common/Zip.h"

#include <algorithm>

#include "axiom/optimizer/EquivalenceClasses.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/FunctionRegistry.h"

namespace facebook::axiom::optimizer {

Builder::Builder()
    : functionNames_{queryCtx()->functionNames()},
      internalFunctionNames_{queryCtx()->internalFunctionNames()} {
  const auto& reversibles =
      queryCtx()->functionRegistry().reversibleFunctions();
  reversibleFunctions_.reserve(reversibles.size() * 2);
  for (const auto& [name, reverseName] : reversibles) {
    reversibleFunctions_.emplace(toName(name), toName(reverseName));
    reversibleFunctions_.emplace(toName(reverseName), toName(name));
  }
}

const InternalFunctionNames& Builder::internalFunctionNames() const {
  VELOX_USER_CHECK(
      internalFunctionNames_.has_value(),
      "Plan requires the internal function prefix: "
      "FunctionRegistry::registerInternalPrefix");
  return *internalFunctionNames_;
}

const connector::DeleteLayout* Builder::takeDeleteLayout(
    connector::DeleteLayout layout) {
  return &deleteLayouts_.emplace_back(std::move(layout));
}

const Values* Builder::makeSingleRowValues(
    std::vector<velox::Variant> row,
    ColumnVector outputColumns) {
  std::vector<velox::Variant> rows;
  rows.push_back(velox::Variant::row(std::move(row)));
  return makeValues(std::move(rows), std::move(outputColumns));
}

const Values* Builder::makeValues(
    std::vector<velox::Variant> rows,
    ColumnVector outputColumns) {
  return makeValues(
      /*source=*/nullptr,
      queryCtx()->registerVariant(
          std::make_unique<velox::Variant>(
              velox::Variant::array(std::move(rows)))),
      std::move(outputColumns));
}

ExprVector Builder::paddedExpressions(
    const ColumnVector& inputColumns,
    const ColumnVector& outputColumns,
    bool falsePadding) {
  const auto inputSet = PlanObjectSet::fromObjects(inputColumns);
  ExprVector expressions;
  expressions.reserve(outputColumns.size());
  for (ColumnCP column : outputColumns) {
    if (inputSet.contains(column)) {
      expressions.push_back(column);
    } else if (falsePadding) {
      expressions.push_back(makeBoolean(false));
    } else {
      expressions.push_back(makeLiteral(
          velox::Variant::null(column->value().type->kind()),
          column->value().type));
    }
  }
  return expressions;
}

namespace {

// Returns true if `args` should be swapped to put a literal on the
// right, or — when neither side is a literal — to put the lower-id
// expression on the left.
bool shouldInvert(ExprCP left, ExprCP right) {
  // Only reorder operands of the same type.
  if (left->value().type != right->value().type) {
    return false;
  }
  const bool leftIsLiteral = left->isLiteral();
  const bool rightIsLiteral = right->isLiteral();
  if (leftIsLiteral && !rightIsLiteral) {
    return true;
  }
  if (!leftIsLiteral && !rightIsLiteral && left->id() > right->id()) {
    return true;
  }
  return false;
}

} // namespace

void Builder::canonicalizeCall(Name& name, ExprVector& args) const {
  if (args.size() != 2) {
    return;
  }
  auto it = reversibleFunctions_.find(name);
  if (it == reversibleFunctions_.end()) {
    return;
  }
  if (!shouldInvert(args[0], args[1])) {
    return;
  }
  std::swap(args[0], args[1]);
  name = it->second;
}

const Literal*
Builder::makeLiteral(velox::Variant&& variant, TypeCP type, float cardinality) {
  const Value value(type, cardinality);
  // Look up by the caller's Variant first, so a cache hit registers nothing.
  Literal::KeyView view{type, &variant};
  if (auto it = literals_.find(view); it != literals_.end()) {
    return *it;
  }
  auto* registered = queryCtx()->registerVariant(
      std::make_unique<velox::Variant>(std::move(variant)));
  auto* literal = optimizer::make<Literal>(value, registered);
  literals_.insert(literal);
  return literal;
}

const Literal* Builder::makeLiteral(
    const Value& value,
    const velox::Variant* variant) {
  Literal::KeyView view{value.type, variant};
  if (auto it = literals_.find(view); it != literals_.end()) {
    return *it;
  }
  auto* literal = optimizer::make<Literal>(value, variant);
  literals_.insert(literal);
  return literal;
}

const Call* Builder::makeCall(
    Name name,
    const Value& value,
    ExprVector args,
    FunctionSet functions) {
  if (functions.contains(FunctionSet::kNonDeterministic)) {
    // Skip dedup: each evaluation of a non-deterministic call produces an
    // independent value, so identical calls must stay distinct objects.
    return optimizer::make<Call>(name, value, std::move(args), functions);
  }
  canonicalizeCall(name, args);
  Call::KeyView view{name, value.type, args};
  if (auto it = calls_.find(view); it != calls_.end()) {
    return *it;
  }
  auto* call = optimizer::make<Call>(name, value, std::move(args), functions);
  calls_.insert(call);
  return call;
}

ExprCP Builder::canonicalizeCoalesce(ExprCP a, ExprCP b) {
  if (shouldInvert(a, b)) {
    std::swap(a, b);
  }
  return ExprFactory(*this).makeCoalesce(a, b);
}

AggregateCP Builder::makeAggregate(
    Name name,
    const Value& value,
    ExprVector args,
    FunctionSet functions,
    bool isDistinct,
    ExprCP condition,
    TypeCP intermediateType,
    ExprVector orderKeys,
    OrderTypeVector orderTypes,
    std::optional<logical_plan::SpecialAggregateKind> specialKind,
    bool allowFallback) {
  optimizer::Aggregate::KeyView view{
      name, args, isDistinct, condition, orderKeys, orderTypes};
  if (auto it = aggregateCalls_.find(view); it != aggregateCalls_.end()) {
    return *it;
  }
  auto* aggregate = optimizer::make<optimizer::Aggregate>(
      name,
      value,
      std::move(args),
      functions,
      isDistinct,
      condition,
      intermediateType,
      std::move(orderKeys),
      std::move(orderTypes),
      specialKind,
      allowFallback);
  aggregateCalls_.insert(aggregate);
  return aggregate;
}

AggregateCP Builder::rebuildAggregate(
    AggregateCP aggregate,
    ExprVector args,
    bool isDistinct,
    ExprCP condition,
    ExprVector orderKeys) {
  return makeAggregate(
      aggregate->name(),
      aggregate->value(),
      std::move(args),
      aggregate->ownFunctions(),
      isDistinct,
      condition,
      aggregate->intermediateType(),
      std::move(orderKeys),
      aggregate->orderTypes(),
      aggregate->specialKind(),
      aggregate->allowFallback());
}

AggregateCP Builder::replaceCondition(AggregateCP aggregate, ExprCP condition) {
  if (condition == aggregate->condition()) {
    return aggregate;
  }
  return rebuildAggregate(
      aggregate,
      aggregate->args(),
      aggregate->isDistinct(),
      condition,
      aggregate->orderKeys());
}

namespace {

// Drops key pairs equal to an earlier pair. `a = b AND a = b` is one equality.
void dropRepeatedKeyPairs(Join::Key& key) {
  const size_t numKeys = key.leftKeys.size();

  // Interned expressions compare by pointer. A pair repeating one that was
  // itself dropped also repeats the pair that one was dropped for, so
  // comparing against all earlier positions needs no separate kept set.
  const auto repeatsEarlier = [&](size_t index) {
    for (size_t earlier = 0; earlier < index; ++earlier) {
      if (key.leftKeys[earlier] == key.leftKeys[index] &&
          key.rightKeys[earlier] == key.rightKeys[index]) {
        return true;
      }
    }
    return false;
  };

  size_t firstRepeat = 0;
  while (firstRepeat < numKeys && !repeatsEarlier(firstRepeat)) {
    ++firstRepeat;
  }
  if (firstRepeat == numKeys) {
    return;
  }

  ExprVector leftKeys{key.leftKeys.begin(), key.leftKeys.begin() + firstRepeat};
  ExprVector rightKeys{
      key.rightKeys.begin(), key.rightKeys.begin() + firstRepeat};
  for (size_t i = firstRepeat + 1; i < numKeys; ++i) {
    if (!repeatsEarlier(i)) {
      leftKeys.push_back(key.leftKeys[i]);
      rightKeys.push_back(key.rightKeys[i]);
    }
  }

  key.leftKeys = std::move(leftKeys);
  key.rightKeys = std::move(rightKeys);
}

// Drops predicates equal to an earlier one. A predicate stated twice selects
// the same rows as one stated once, unless evaluating it twice can give two
// answers, so a non-deterministic one is kept.
void dropRepeatedPredicates(Filter::Key& key) {
  PlanObjectSet seen;
  ExprVector predicates;
  predicates.reserve(key.predicates.size());
  for (ExprCP predicate : key.predicates) {
    if (predicate->containsNonDeterministic()) {
      predicates.push_back(predicate);
      continue;
    }
    if (!seen.contains(predicate)) {
      seen.add(predicate);
      predicates.push_back(predicate);
    }
  }
  if (predicates.size() < key.predicates.size()) {
    key.predicates = std::move(predicates);
  }
}

// Columns a filter has made equal, each mapped to the one they were equated
// to. Two columns with the same anchor hold one value.
using ColumnAnchors = folly::F14FastMap<ColumnCP, ColumnCP>;

// Whether `anchors` records `left` and `right` as filter-enforced equal.
bool isEnforcedEqual(const ColumnAnchors& anchors, ExprCP left, ExprCP right) {
  if (left == right) {
    return true;
  }
  if (!left->isColumn() || !right->isColumn()) {
    return false;
  }
  const auto leftAnchor = anchors.find(left->as<Column>());
  const auto rightAnchor = anchors.find(right->as<Column>());
  return leftAnchor != anchors.end() && rightAnchor != anchors.end() &&
      leftAnchor->second == rightAnchor->second;
}

// Drops key pairs that repeat an earlier pair modulo equalities the derived
// filters enforce: two columns with the same anchor hold one value.
void dropEnforcedKeyPairs(
    Join::Key& key,
    const ColumnAnchors& leftEnforced,
    const ColumnAnchors& rightEnforced) {
  if (leftEnforced.empty() && rightEnforced.empty()) {
    // Only pairs equal to an earlier one could be redundant, and
    // `dropRepeatedKeyPairs` has already removed those.
    return;
  }

  ExprVector leftKeys;
  ExprVector rightKeys;
  for (auto [leftKey, rightKey] : zip(key.leftKeys, key.rightKeys)) {
    bool redundant = false;
    for (size_t kept = 0; kept < leftKeys.size(); ++kept) {
      if (isEnforcedEqual(leftEnforced, leftKeys[kept], leftKey) &&
          isEnforcedEqual(rightEnforced, rightKeys[kept], rightKey)) {
        redundant = true;
        break;
      }
    }
    if (!redundant) {
      leftKeys.push_back(leftKey);
      rightKeys.push_back(rightKey);
    }
  }
  key.leftKeys = std::move(leftKeys);
  key.rightKeys = std::move(rightKeys);
}

// Returns `input` filtered by those of `conjuncts` that the chain of Filters
// topping `input` does not already apply, or `input` itself when it applies
// them all.
NodeCP withNewConjuncts(Builder& builder, NodeCP input, ExprVector conjuncts) {
  // Exprs are interned, so a conjunct this input already applies is the same
  // pointer. Skipping it keeps a second join deriving the same equality from
  // stacking a duplicate Filter.
  PlanObjectSet applied;
  for (ExprCP predicate : Filter::stackedPredicates(input)) {
    applied.add(predicate);
  }

  ExprVector fresh;
  for (ExprCP conjunct : conjuncts) {
    if (!applied.contains(conjunct)) {
      fresh.push_back(conjunct);
    }
  }
  if (fresh.empty()) {
    return input;
  }
  return builder.make<Filter>({input, std::move(fresh)});
}

// The classes of equal columns an inner join's column key pairs form, taken
// transitively: keys a = c and b = c put a, b and c in one class.
struct KeyClasses {
  explicit KeyClasses(const Join::Key& key) {
    for (size_t i = 0; i < key.leftKeys.size(); ++i) {
      if (key.leftKeys[i]->isColumn() && key.rightKeys[i]->isColumn()) {
        const ColumnCP left = key.leftKeys[i]->as<Column>();
        const ColumnCP right = key.rightKeys[i]->as<Column>();
        columns.add(left);
        columns.add(right);
        classes.merge(left, right);
      }
    }
  }

  // The key columns in 'classes'.
  PlanObjectSet columns;
  EquivalenceClasses<ColumnCP> classes;
};

// Returns `input` with a filter enforcing the equalities the join's keys imply
// within it: two of its columns in one class of `keyClasses` are equal on every
// row the join outputs. Making that explicit keeps it enforced when a later
// step treats the two as interchangeable, and lets pushdown carry it to the
// source. Records the columns it made equal in `enforced`.
NodeCP withImpliedEqualities(
    Builder& builder,
    NodeCP input,
    KeyClasses& keyClasses,
    ColumnAnchors& enforced) {
  // Insertion-ordered: the conjuncts below are part of the Filter's identity,
  // so their order must not depend on pointer values.
  std::vector<std::pair<ColumnCP, ColumnVector>> byClass;
  for (ColumnCP column : input->outputColumns()) {
    if (!keyClasses.columns.contains(column)) {
      continue;
    }
    ColumnCP representative = keyClasses.classes.find(column);
    auto it = std::ranges::find_if(byClass, [&](const auto& entry) {
      return entry.first == representative;
    });
    if (it == byClass.end()) {
      byClass.emplace_back(representative, ColumnVector{});
      it = byClass.end() - 1;
    }
    it->second.push_back(column);
  }

  // Equates the first column of each class with every other, recording each
  // against that first one in `enforced`.
  ExprVector conjuncts;
  ExprFactory factory{builder};
  for (const auto& [representative, columns] : byClass) {
    for (size_t i = 1; i < columns.size(); ++i) {
      conjuncts.push_back(factory.makeEq(columns[0], columns[i]));
      enforced[columns[0]] = columns[0];
      enforced[columns[i]] = columns[0];
    }
  }
  return withNewConjuncts(builder, input, std::move(conjuncts));
}

} // namespace

void Builder::setStoragePartitionType(
    const TableAccessHandle* handle,
    std::shared_ptr<const connector::PartitionType> partitionType) {
  VELOX_CHECK_NOT_NULL(handle);
  for (auto& owned : tableAccessHandles_) {
    if (&owned == handle) {
      owned.storagePartitionType = std::move(partitionType);
      return;
    }
  }
  VELOX_FAIL("TableAccessHandle is not owned by this Builder");
}

void Builder::checkGlobalPartition([[maybe_unused]] NodeCP node) {
#ifndef NDEBUG
  if (!node->placed()) {
    return;
  }
  VELOX_CHECK(
      node->globalPartition(Node::globalPartitions(node->inputs()), *this) ==
          node->physicalProperties().globalPartition,
      "Partitioning rule disagrees with the constructed partitioning: {}",
      node->nodeTypeName());
#endif
}

void Builder::normalizeKey(Filter::Key& key) {
  dropRepeatedPredicates(key);
}

void Builder::normalizeKey(Join::Key& key) {
  dropRepeatedKeyPairs(key);

  // Only an inner join's keys hold equal values in its output.
  if (key.joinType != velox::core::JoinType::kInner) {
    return;
  }

  if (Join::nullKeysMatch(key.nullAware, key.nullAsValue)) {
    return;
  }

  KeyClasses keyClasses{key};
  ColumnAnchors leftEnforced;
  ColumnAnchors rightEnforced;
  key.left = withImpliedEqualities(*this, key.left, keyClasses, leftEnforced);
  key.right =
      withImpliedEqualities(*this, key.right, keyClasses, rightEnforced);
  dropEnforcedKeyPairs(key, leftEnforced, rightEnforced);
}

} // namespace facebook::axiom::optimizer
