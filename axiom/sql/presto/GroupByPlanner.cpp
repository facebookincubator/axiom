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

#include "axiom/sql/presto/GroupByPlanner.h"

#include <set>
#include "axiom/logical_plan/IExprRewriter.h"
#include "axiom/sql/presto/ColumnExprs.h"
#include "axiom/sql/presto/ColumnsExpansion.h"
#include "axiom/sql/presto/PrestoSqlError.h"
#include "axiom/sql/presto/SelectProjection.h"
#include "axiom/sql/presto/SortProjection.h"
#include "axiom/sql/presto/SpecialAggregates.h"
#include "axiom/sql/presto/ast/DefaultTraversalVisitor.h"
#include "folly/container/F14Set.h"
#include "velox/common/base/BitUtil.h"
#include "velox/common/base/CheckedArithmetic.h"
#include "velox/exec/Aggregate.h"

namespace axiom::sql::presto {

using namespace facebook::velox;

namespace lp = facebook::axiom::logical_plan;

namespace {

// Analyzes the expression to find out whether there are any aggregate function
// calls and to verify that aggregate calls are not nested, e.g. sum(count(x))
// is not allowed.
class ExprAnalyzer : public DefaultTraversalVisitor {
 public:
  bool hasAggregate() const {
    return numAggregates_ > 0;
  }

  // Returns true if 'node' contains an aggregate call.
  static bool containsAggregate(Node& node) {
    ExprAnalyzer analyzer;
    node.accept(&analyzer);
    return analyzer.hasAggregate();
  }

 protected:
  void visitExistsPredicate(ExistsPredicate* node) override {
    // Aggregate function calls within a subquery do not count.
  }

  void visitFunctionCall(FunctionCall* node) override {
    const auto& name = node->name()->suffix();
    const bool isAggregate = (exec::getAggregateFunctionEntry(name) ||
                              specialAggregateKind(name).has_value()) &&
        node->window() == nullptr;
    if (isAggregate) {
      AXIOM_PRESTO_SEMANTIC_CHECK(
          !aggregateName_.has_value(),
          node->location(),
          name,
          "Cannot nest aggregations inside aggregation: {}",
          aggregateName_.value());

      aggregateName_ = name;
      ++numAggregates_;
    }

    DefaultTraversalVisitor::visitFunctionCall(node);

    if (isAggregate) {
      aggregateName_.reset();
    }
  }

  void visitSubqueryExpression(SubqueryExpression* node) override {
    // Outer-scope aggregates in scalar subqueries are lifted to this
    // block; count them so the block becomes an aggregation.
    const auto& query = node->query();
    if (query != nullptr && query->is(NodeType::kQuery) &&
        isOuterScopeAggregateLiftCandidate(query->as<Query>())) {
      ++numAggregates_;
    }
  }

 private:
  size_t numAggregates_{0};

  // Name of the aggregate whose arguments, FILTER or ORDER BY are being
  // visited.
  std::optional<std::string> aggregateName_;
};

// ROLLUP(a,b,c) -> {(a,b,c), (a,b), (a), ()}
std::vector<std::vector<lp::ExprApi>> expandRollup(
    const std::vector<lp::ExprApi>& expressions) {
  std::vector<std::vector<lp::ExprApi>> groupingSets;
  groupingSets.reserve(expressions.size() + 1);

  for (size_t i = expressions.size(); i > 0; --i) {
    std::vector<lp::ExprApi> groupingSet(
        expressions.begin(), expressions.begin() + i);
    groupingSets.push_back(std::move(groupingSet));
  }
  groupingSets.emplace_back();
  return groupingSets;
}

// CUBE(a,b) -> {(a,b), (a), (b), ()}
std::vector<std::vector<lp::ExprApi>> expandCube(
    const std::vector<lp::ExprApi>& expressions) {
  const size_t n = expressions.size();
  const size_t numGroupingSets = 1ULL << n;
  std::vector<std::vector<lp::ExprApi>> groupingSets;
  groupingSets.reserve(numGroupingSets);

  for (size_t mask = numGroupingSets; mask > 0; --mask) {
    size_t bits = mask - 1;
    std::vector<lp::ExprApi> groupingSet;
    for (size_t i = 0; i < n; ++i) {
      if (bits & (1ULL << (n - 1 - i))) {
        groupingSet.push_back(expressions[i]);
      }
    }
    groupingSets.push_back(std::move(groupingSet));
  }
  return groupingSets;
}

// Maximum number of grouping sets one GROUP BY expands to. Every set is built
// before planning, so the count is checked first.
constexpr uint64_t kMaxGroupingSets = 65'535;

// Returns the number of grouping sets 'element' expands to, or nullopt past the
// range of uint64_t.
std::optional<uint64_t> countGroupingSets(const GroupingElement& element) {
  switch (element.type()) {
    case NodeType::kSimpleGroupBy:
      return 1;
    case NodeType::kRollup:
      return element.as<Rollup>()->expressions().size() + 1;
    case NodeType::kCube: {
      const auto numColumns = element.as<Cube>()->expressions().size();
      if (numColumns >= 64) {
        return std::nullopt;
      }
      return uint64_t{1} << numColumns;
    }
    case NodeType::kGroupingSets:
      return element.as<GroupingSets>()->sets().size();
    default:
      VELOX_UNREACHABLE(
          "Grouping element type not supported: {}",
          NodeTypeName::toName(element.type()));
  }
}

// Fails if 'groupingElements' expand to more than kMaxGroupingSets grouping
// sets. The number of sets is the product of each element's count.
void checkNumGroupingSets(
    const std::vector<GroupingElementPtr>& groupingElements) {
  const auto& location = groupingElements.front()->location();
  uint64_t numGroupingSets{1};
  for (const auto& element : groupingElements) {
    const auto numElementSets = countGroupingSets(*element);
    uint64_t product{0};
    const bool fits = numElementSets.has_value() &&
        !mulWithOverflow(numGroupingSets, *numElementSets, &product);
    AXIOM_PRESTO_SEMANTIC_CHECK(
        fits,
        location,
        std::nullopt,
        "GROUP BY exceeds the maximum number of grouping sets: at least 2^64 vs {}",
        kMaxGroupingSets);
    numGroupingSets = product;
  }
  AXIOM_PRESTO_SEMANTIC_CHECK_LE(
      numGroupingSets,
      kMaxGroupingSets,
      location,
      std::nullopt,
      "GROUP BY exceeds the maximum number of grouping sets");
}

// Computes Cartesian product of accumulatedSets and newSets.
std::vector<std::vector<lp::ExprApi>> crossProductGroupingSets(
    const std::vector<std::vector<lp::ExprApi>>& accumulatedSets,
    std::vector<std::vector<lp::ExprApi>> newSets) {
  if (accumulatedSets.empty()) {
    return newSets;
  }
  if (newSets.empty()) {
    return accumulatedSets;
  }
  std::vector<std::vector<lp::ExprApi>> combined;
  combined.reserve(accumulatedSets.size() * newSets.size());
  for (const auto& base : accumulatedSets) {
    for (const auto& addition : newSets) {
      std::vector<lp::ExprApi> merged = base;
      merged.insert(merged.end(), addition.begin(), addition.end());
      combined.push_back(std::move(merged));
    }
  }
  return combined;
}

constexpr std::string_view kGroupingSetIdColumn = "$grouping_set_id";

// Markers this call site has already planned, keyed by marker. Holds the
// planned ExprApi, not just its expression, because lp::Subquery names the
// expression after the subquery's output column and that name is the one a
// whole-expression marker takes.
using PlannedMarkers = core::ExprMap<lp::ExprApi>;

// Plans 'expr' if it is a marker, reusing the plan if this call site already
// made one. Returns nullopt if it is not a marker.
std::optional<lp::ExprApi> planMarker(
    const core::ExprPtr& expr,
    ExpressionPlanner& exprPlanner,
    PlannedMarkers& planned) {
  // Only a marker can be in 'planned', and hashing an expression walks all of
  // its inputs, so look no further than the leaves that could match.
  if (!expr->is(core::IExpr::Kind::kSubquery)) {
    return std::nullopt;
  }

  if (auto it = planned.find(expr); it != planned.end()) {
    return it->second;
  }

  auto subquery = exprPlanner.planIfMarker(expr);
  if (subquery.has_value()) {
    planned.emplace(expr, *subquery);
  }
  return subquery;
}

// Plans and substitutes every marker under 'expr'. A
// marker's correlated references bind to the enclosing block's plan as it
// stands when this runs, so the call site decides that scope: before the
// AggregateNode is built for its grouping keys, after it for the clauses that
// read its output.
//
// Call sites planning in different scopes must pass different 'planned' maps:
// one marker can stand for occurrences on both sides of the aggregate, and
// each side needs its own plan.
core::ExprPtr planMarkers(
    const core::ExprPtr& expr,
    ExpressionPlanner& exprPlanner,
    PlannedMarkers& planned) {
  if (auto subquery = planMarker(expr, exprPlanner, planned)) {
    return subquery->expr();
  }

  return lp::IExprRewriter::rewriteInputs(
      expr, [&](const core::ExprPtr& input) {
        return planMarkers(input, exprPlanner, planned);
      });
}

// As above, and a marker that is the whole expression also keeps the planned
// subquery's name unless 'item' has one of its own.
lp::ExprApi planMarkers(
    const lp::ExprApi& item,
    ExpressionPlanner& exprPlanner,
    PlannedMarkers& planned) {
  if (auto subquery = planMarker(item.expr(), exprPlanner, planned)) {
    return item.name().has_value() ? lp::ExprApi(subquery->expr(), item.name())
                                   : *subquery;
  }

  return lp::ExprApi(
      planMarkers(item.expr(), exprPlanner, planned), item.name());
}

const core::CallExpr* FOLLY_NULLABLE asGroupingCall(const core::ExprPtr& expr) {
  if (expr->is(core::IExpr::Kind::kCall)) {
    auto* call = expr->as<core::CallExpr>();
    if (call->name() == GroupByPlanner::kGroupingFunctionName) {
      return call;
    }
  }
  return nullptr;
}

// Rejects GROUPING() inside aggregate function arguments.
void rejectGroupingInAggregates(const core::ExprPtr& expr) {
  if (asGroupingCall(expr)) {
    throw PrestoSqlError(
        "GROUPING() is not allowed in this context",
        0,
        0,
        std::nullopt,
        PrestoSqlErrorKind::kSemantic);
  }
  for (const auto& input : expr->inputs()) {
    rejectGroupingInAggregates(input);
  }
}

// Removes duplicate grouping sets from 'groupingSetsIndices'. Two sets are
// duplicates if they contain the same key indices (order-insensitive).
void deduplicateGroupingSets(
    std::vector<std::vector<int32_t>>& groupingSetsIndices) {
  std::set<std::vector<int32_t>> seen;
  size_t next = 0;
  for (size_t i = 0; i < groupingSetsIndices.size(); ++i) {
    std::sort(groupingSetsIndices[i].begin(), groupingSetsIndices[i].end());
    if (seen.insert(groupingSetsIndices[i]).second) {
      if (next != i) {
        groupingSetsIndices[next] = std::move(groupingSetsIndices[i]);
      }
      ++next;
    }
  }
  groupingSetsIndices.resize(next);
}

} // namespace

void GroupByPlanner::plan(
    const std::vector<GroupingElementPtr>& groupingElements,
    bool distinct,
    const std::vector<lp::ExprApi>& selectExprs,
    const ExpressionPtr& having,
    const OrderByPtr& orderBy,
    std::vector<lp::ExprApi> windowDefinitionExprs) && {
  // Expand ROLLUP, CUBE, GROUPING SETS into a list of grouping sets, then
  // extract deduplicated grouping keys and per-set index vectors.
  // Populates: groupingSets_, groupingKeys_, groupingSetsIndices_,
  //   groupingKeyToIndex_.
  groupingSets_ = expandGroupingSets(groupingElements, selectExprs);

  // Walk SELECT, HAVING, and ORDER BY expressions to collect aggregate
  // function calls and expressions evaluated above the aggregate.
  collectAggregates(selectExprs, having, orderBy, windowDefinitionExprs);

  lowerBelowAggregate();

  deduplicateGroupingKeys();
  // GROUP BY DISTINCT removes duplicate grouping sets after expansion
  // (order-insensitive comparison).
  if (distinct) {
    deduplicateGroupingSets(groupingSetsIndices_);
  }

  buildAggregationPlan(selectExprs, orderBy, std::move(windowDefinitionExprs));
}

void GroupByPlanner::buildAggregationPlan(
    const std::vector<lp::ExprApi>& selectExprs,
    const OrderByPtr& orderBy,
    std::vector<lp::ExprApi> windowDefinitionExprs) {
  for (const auto& agg : aggregates_.calls()) {
    rejectGroupingInAggregates(agg.expr());
  }

  resolveGroupingCalls(projections_);
  resolveGroupingCalls(windowDefinitionExprs);
  if (filter_.has_value()) {
    filter_ =
        lp::ExprApi(rewriteGroupingMarker(filter_->expr()), filter_->alias());
  }
  resolveGroupingCalls(sortingKeyExprs_);

  addAggregate(groupingSetsIndices_.size() > 1);

  // Rewrite filter_, projections_, and sortingKeyExprs_ to reference the
  // aggregate output columns instead of the original input expressions.
  // Populates: flatInputs_.
  // Mutates: filter_, projections_, sortingKeyExprs_.
  rewritePostAggregateExprs(windowDefinitionExprs);

  // Nested window functions and items read through an alias are computed
  // below the final projection, over the aggregate's output.
  selectProjection_.lower(*builder_, projections_, sortingKeyExprs_);

  // Resolve sorting key ordinals before projecting: ORDER BY expressions
  // that are not in the SELECT list are appended to projections_ so they
  // are included in the project node. Must happen before builder_->project().
  auto sortingKeyOrdinals = resolveSortOrdinals();

  if (isIdentityProjection()) {
    // The SELECT list excludes the hidden grouping-set id.
    builder_->dropHiddenColumns();
  } else {
    builder_->project(projections_);
  }

  // Sort and drop any extra projections added for ORDER BY.
  if (orderBy != nullptr && !sortingKeyOrdinals.empty()) {
    SortProjection::sortAndTrim(
        *builder_,
        orderBy->sortItems(),
        sortingKeyOrdinals,
        selectExprs.size());
  }
}

bool GroupByPlanner::tryPlanGlobalAgg(
    const std::vector<lp::ExprApi>& selectExprs,
    const ExpressionPtr& having,
    const OrderByPtr& orderBy,
    const std::vector<lp::ExprApi>& windowDefinitionExprs) && {
  collectAggregates(selectExprs, having, orderBy, windowDefinitionExprs);
  if (aggregates_.calls().empty()) {
    return false;
  }

  lowerBelowAggregate();
  buildAggregationPlan(selectExprs, orderBy, windowDefinitionExprs);
  return true;
}

void GroupByPlanner::lowerBelowAggregate() {
  // A key in several grouping sets is one grouping key, evaluated once.
  core::ExprMap<size_t> keyIndex;
  std::vector<lp::ExprApi> readers;
  for (const auto& groupingSet : groupingSets_) {
    for (const auto& key : groupingSet) {
      if (keyIndex.emplace(key.expr(), readers.size()).second) {
        readers.push_back(key);
      }
    }
  }
  const auto numKeys = readers.size();
  readers.insert(
      readers.end(), aggregates_.calls().begin(), aggregates_.calls().end());

  // An item computed below the aggregate evaluates its subqueries there.
  PlannedMarkers planned;
  itemValues_ = selectProjection_.lowerBelowAggregate(
      *builder_, projections_, readers, [&](const core::ExprPtr& expr) {
        return planMarkers(expr, exprPlanner_, planned);
      });

  for (auto& groupingSet : groupingSets_) {
    for (auto& key : groupingSet) {
      key = readers.at(keyIndex.at(key.expr()));
    }
  }
  loweredAggregates_.assign(readers.begin() + numKeys, readers.end());
}

bool GroupByPlanner::containsAggregate(
    const std::vector<SelectItemPtr>& selectItems,
    const ExpressionPtr& having,
    const OrderByPtr& orderBy,
    const std::vector<WindowDefinitionPtr>& windowDefinitions) {
  // Validate nesting while detecting whether aggregation is needed.
  bool hasAggregate{false};

  for (const auto& item : selectItems) {
    hasAggregate |= ExprAnalyzer::containsAggregate(*item);
  }

  if (having != nullptr) {
    hasAggregate |= ExprAnalyzer::containsAggregate(*having);
  }

  if (orderBy != nullptr) {
    for (const auto& sortItem : orderBy->sortItems()) {
      hasAggregate |= ExprAnalyzer::containsAggregate(*sortItem->sortKey());
    }
  }

  for (const auto& definition : windowDefinitions) {
    hasAggregate |= ExprAnalyzer::containsAggregate(*definition->window());
  }

  return hasAggregate;
}

std::vector<std::vector<lp::ExprApi>> GroupByPlanner::expandGroupingSets(
    const std::vector<GroupingElementPtr>& groupingElements,
    const std::vector<lp::ExprApi>& selectExprs) {
  checkNumGroupingSets(groupingElements);
  std::vector<std::vector<lp::ExprApi>> groupingSets;
  for (const auto& element : groupingElements) {
    switch (element->type()) {
      case NodeType::kSimpleGroupBy: {
        const auto* simple = element->as<SimpleGroupBy>();
        auto exprs = resolveWithCache(simple->expressions(), selectExprs);
        groupingSets =
            crossProductGroupingSets(groupingSets, {std::move(exprs)});
        break;
      }

      case NodeType::kRollup: {
        const auto* rollup = element->as<Rollup>();
        auto rollupSets =
            expandRollup(resolveWithCache(rollup->expressions(), selectExprs));
        groupingSets =
            crossProductGroupingSets(groupingSets, std::move(rollupSets));
        break;
      }

      case NodeType::kCube: {
        const auto* cube = element->as<Cube>();
        auto cubeSets =
            expandCube(resolveWithCache(cube->expressions(), selectExprs));
        groupingSets =
            crossProductGroupingSets(groupingSets, std::move(cubeSets));
        break;
      }

      case NodeType::kGroupingSets: {
        const auto* groupingSetsNode = element->as<GroupingSets>();
        std::vector<std::vector<lp::ExprApi>> explicitSets;
        explicitSets.reserve(groupingSetsNode->sets().size());
        for (const auto& set : groupingSetsNode->sets()) {
          explicitSets.push_back(resolveWithCache(set, selectExprs));
        }
        groupingSets =
            crossProductGroupingSets(groupingSets, std::move(explicitSets));
        break;
      }

      default:
        AXIOM_PRESTO_SYNTAX_FAIL(
            element->location(),
            std::nullopt,
            "Grouping element type not supported: {}",
            NodeTypeName::toName(element->type()));
    }
  }
  return groupingSets;
}

void GroupByPlanner::deduplicateGroupingKeys() {
  for (const auto& groupingSet : groupingSets_) {
    std::vector<int32_t> indices;
    indices.reserve(groupingSet.size());
    for (const auto& expr : groupingSet) {
      int32_t idx = static_cast<int32_t>(groupingKeys_.size());
      auto [it, inserted] = groupingKeyToIndex_.try_emplace(expr.expr(), idx);
      if (inserted) {
        groupingKeys_.push_back(expr);
      }
      // Deduplicate keys within a single grouping set: GROUP BY (a, a)
      // collapses to (a).
      if (std::find(indices.begin(), indices.end(), it->second) ==
          indices.end()) {
        indices.push_back(it->second);
      }
    }
    groupingSetsIndices_.push_back(std::move(indices));
  }
}

namespace {

// True if 'expr' is or holds an aggregate or a window function.
bool containsAggregateOrWindow(const core::ExprPtr& expr) {
  if (expr->is(core::IExpr::Kind::kAggregate) ||
      expr->is(core::IExpr::Kind::kWindow)) {
    return true;
  }
  // A simple aggregate such as sum(x) is a plain call.
  if (expr->is(core::IExpr::Kind::kCall) &&
      exec::getAggregateFunctionEntry(expr->as<core::CallExpr>()->name())) {
    return true;
  }
  bool found{false};
  lp::IExprRewriter::rewriteInputs(expr, [&](const core::ExprPtr& input) {
    found = found || containsAggregateOrWindow(input);
    return input;
  });
  return found;
}

} // namespace

void GroupByPlanner::collectAggregates(
    const std::vector<lp::ExprApi>& selectExprs,
    const ExpressionPtr& having,
    const OrderByPtr& orderBy,
    const std::vector<lp::ExprApi>& windowDefinitionExprs) {
  // Go over SELECT expressions and figure out for each: whether a grouping
  // key, a function of one or more grouping keys, a constant, an aggregate
  // or a function over one or more aggregates and possibly grouping keys.
  //
  // Collect all individual aggregates. A single select item 'sum(x) /
  // sum(y)' will produce 2 aggregates: sum(x), sum(y).

  for (const auto& selectExpr : selectExprs) {
    aggregates_.collect(selectExpr);
    projections_.emplace_back(selectExpr);
  }

  // An aggregate can read another item through a lateral column alias. That
  // item must not compute an aggregate or a window function itself.
  for (const auto& aggregate : aggregates_.calls()) {
    if (!selectProjection_.readsItem(aggregate.expr())) {
      continue;
    }
    const auto inlined =
        selectProjection_.inlineReferences(aggregate.expr(), selectExprs);
    lp::IExprRewriter::rewriteInputs(inlined, [&](const core::ExprPtr& input) {
      VELOX_USER_CHECK(
          !containsAggregateOrWindow(input),
          "Cannot nest an aggregate or a window function inside aggregation: {}",
          aggregate.expr()->as<core::CallExpr>()->name());
      return input;
    });
  }

  for (const auto& expr : windowDefinitionExprs) {
    aggregates_.collect(lp::ExprApi(expr.expr()));
  }

  if (having != nullptr) {
    lp::ExprApi expr = exprPlanner_.toExpr(
        having, {.allowGrouping = true, .deferSubqueries = true});
    aggregates_.collect(lp::ExprApi(expr.expr()));
    filter_ = expr;
  }

  if (orderBy != nullptr) {
    ExpressionPlanner::OutputAliasScope aliasScope{
        exprPlanner_, projections_, selectProjection_};

    const auto& sortItems = orderBy->sortItems();
    for (const auto& item : sortItems) {
      const auto& sortKey = item->sortKey();
      auto resolved =
          selectProjection_.resolveSortKey(*sortKey, projections_, [&]() {
            return exprPlanner_.toExpr(
                sortKey, {.allowGrouping = true, .deferSubqueries = true});
          });
      sortKeyItems_.push_back(resolved.item);
      if (resolved.item != 0) {
        sortingKeyExprs_.emplace_back(projections_.at(resolved.item - 1));
        continue;
      }

      const auto& expr = resolved.expr.value();
      lp::AggregateCalls keyAggregates;
      keyAggregates.collect(lp::ExprApi(expr.expr()));
      for (const auto& aggregate : keyAggregates.calls()) {
        AXIOM_PRESTO_SEMANTIC_CHECK(
            !selectProjection_.readsItem(aggregate.expr()),
            sortKey->location(),
            std::nullopt,
            "Invalid reference to output projection attribute from ORDER BY aggregation");
      }
      aggregates_.collect(lp::ExprApi(expr.expr()));
      sortingKeyExprs_.push_back(expr);
    }
  }
}

namespace {

// Returns the unqualified output names that 'projections' would install in
// a mapping: explicit aliases, or input column names for identity
// projections of root columns. Computed projections without an alias have
// no predictable output name and are omitted.
folly::F14FastSet<std::string> outputNamesOf(
    const std::vector<lp::ExprApi>& projections) {
  folly::F14FastSet<std::string> names;
  for (const auto& projection : projections) {
    if (projection.name().has_value()) {
      names.insert(projection.name().value());
    } else if (
        const auto* field =
            core::FieldAccessExpr::tryAsRootColumn(projection.expr())) {
      names.insert(field->name());
    }
  }
  return names;
}

} // namespace

void GroupByPlanner::addAggregate(bool useGroupingSets) {
  // The AggregateNode evaluates its grouping keys, so their subqueries are
  // planned against the scope below it. Only these copies carry the plans:
  // 'groupingKeys_' keeps the markers, because they key the post-aggregate
  // rewrite, which has to match a clause above the aggregate holding the
  // same marker.
  PlannedMarkers planned;

  std::vector<lp::ExprApi> groupingKeyExprs;
  groupingKeyExprs.reserve(groupingKeys_.size());
  for (const auto& key : groupingKeys_) {
    groupingKeyExprs.push_back(planMarkers(key, exprPlanner_, planned));
  }

  // Taken from the planned keys: a key that is a subquery is named only once
  // planned, and that name is what a SELECT alias can shadow.
  const auto groupingKeyNames = outputNamesOf(groupingKeyExprs);

  // SQL lets an aggregate's SELECT alias shadow a grouping-key name with
  // the same text. PlanBuilder rejects this collision when binding the
  // aggregate, so strip the colliding alias here; the subsequent project
  // step reapplies the alias on top of the aggregate, realizing the shadow.
  std::vector<lp::ExprApi> aggregateExprs;
  aggregateExprs.reserve(loweredAggregates_.size());
  for (const auto& agg : loweredAggregates_) {
    if (agg.name().has_value() &&
        groupingKeyNames.contains(agg.name().value())) {
      aggregateExprs.emplace_back(agg.expr());
    } else {
      aggregateExprs.push_back(agg);
    }
  }

  if (useGroupingSets) {
    builder_->aggregate(
        groupingKeyExprs,
        groupingSetsIndices_,
        aggregateExprs,
        std::string(kGroupingSetIdColumn));
  } else {
    builder_->aggregate(groupingKeyExprs, aggregateExprs);
  }

  outputColumns_ = builder_->findOrAssignOutputNames();
}

void GroupByPlanner::rewritePostAggregateExprs(
    const std::vector<lp::ExprApi>& windowDefinitionExprs) {
  // Grouping keys and aggregates, each mapped to the column it is read from
  // above the aggregate.
  core::ExprMap<core::ExprPtr> inputs;

  size_t index = 0;
  for (const auto& key : groupingKeys_) {
    flatInputs_.emplace_back(outputColumns_.at(index).toCol());
    inputs.emplace(key.expr(), flatInputs_.back().expr());
    ++index;
  }

  // SELECT, HAVING and ORDER BY read the aggregates as written.
  for (const auto& agg : aggregates_.calls()) {
    flatInputs_.emplace_back(outputColumns_.at(index).toCol());
    inputs.emplace(agg.expr(), flatInputs_.back().expr());
    ++index;
  }

  // An item a GROUP BY position names reads its grouping key.
  for (const auto item : groupedItems_) {
    const auto it = groupingKeyToIndex_.find(itemValues_.at(item));
    VELOX_CHECK(it != groupingKeyToIndex_.end());
    projections_[item] = lp::ExprApi(
        flatInputs_.at(it->second).expr(), projections_[item].name());
  }

  // GROUPING() resolution introduces Col(kGroupingSetIdColumn) references
  // before the aggregate names the column. Point them at its ID.
  if (groupingSetsIndices_.size() > 1) {
    inputs.emplace(
        lp::Col(kGroupingSetIdColumn).expr(),
        ColumnExprs::column(*builder_, kGroupingSetIdColumn).expr());
  }

  // A column of this block that is neither a grouping key nor inside an
  // aggregate survives the substitution. A column of an enclosing query is
  // constant within the block, so it may.
  auto checkGrouped = [&](const core::FieldAccessExpr& field) {
    const auto* source = exprPlanner_.boundColumnSource(&field);
    if (source != nullptr && source->local) {
      AXIOM_PRESTO_SEMANTIC_FAIL(
          source->location,
          source->name,
          "Column must be an aggregate expression or appear in GROUP BY clause: {}",
          source->name);
    }
  };

  // A marker the substitution leaves behind is a subquery the clause
  // evaluates for itself rather than one the aggregate already computed, so
  // it is planned against the aggregate's output. That is also what makes a
  // correlation to a column that is not a grouping key fail to resolve, as
  // SQL requires.
  PlannedMarkers planned;
  auto substituteAndPlan = [&](const core::ExprPtr& expr) {
    return planMarkers(
        lp::IExprRewriter::replace(expr, inputs, checkGrouped),
        exprPlanner_,
        planned);
  };

  // HAVING is applied here, before any window function: a window sees only
  // the groups HAVING keeps.
  if (filter_.has_value()) {
    filter_ = lp::ExprApi(
        substituteAndPlan(filter_.value().expr()), filter_->alias());
    builder_->filter(filter_.value());
  }

  // Rewrite projections and sorting keys to reference post-aggregate columns.
  for (auto* exprs : {&projections_, &sortingKeyExprs_}) {
    for (auto& expr : *exprs) {
      expr = lp::ExprApi(substituteAndPlan(expr.expr()), expr.name());
    }
  }

  // A named window that no function uses is still checked.
  for (const auto& expr : windowDefinitionExprs) {
    (void)substituteAndPlan(expr.expr());
  }
}

std::vector<size_t> GroupByPlanner::resolveSortOrdinals() {
  if (sortingKeyExprs_.empty()) {
    return {};
  }

  return SortProjection::widenProjections(
      sortingKeyExprs_, sortKeyItems_, projections_);
}

bool GroupByPlanner::isIdentityProjection() const {
  if (flatInputs_.size() != projections_.size()) {
    return false;
  }

  for (size_t i = 0; i < projections_.size(); ++i) {
    if (projections_.at(i).expr() != flatInputs_.at(i).expr()) {
      return false;
    }

    const auto& alias = projections_.at(i).alias();
    if (alias.has_value() &&
        alias.value() != outputColumns_.at(i).outputName()) {
      return false;
    }
  }

  return true;
}

lp::ExprApi GroupByPlanner::resolveGroupingExpression(
    const ExpressionPtr& expr,
    const std::vector<lp::ExprApi>& selectExprs) {
  if (const auto position =
          SelectProjection::position(*expr, selectExprs.size(), "GROUP BY")) {
    const auto item = position.value() - 1;
    AXIOM_PRESTO_SEMANTIC_CHECK(
        !containsAggregateOrWindow(selectProjection_.inlineReferences(
            selectExprs.at(item).expr(), selectExprs)),
        expr->location(),
        std::to_string(position.value()),
        "GROUP BY clause cannot contain aggregations or window functions");
    groupedItems_.insert(item);
    return lp::ExprApi(
        selectProjection_.reference(item), selectExprs.at(item).alias());
  }
  // Deferred so that a subquery written in both GROUP BY and SELECT is one
  // marker on both sides, and the SELECT occurrence therefore resolves to
  // this key's output column.
  return exprPlanner_.toExpr(expr, {.deferSubqueries = true});
}

lp::ExprApi GroupByPlanner::resolveWithCache(
    const ExpressionPtr& expr,
    const std::vector<lp::ExprApi>& selectExprs) {
  const Expression* cacheKey = expr.get();
  auto it = exprCache_.find(cacheKey);
  if (it != exprCache_.end()) {
    return it->second;
  }
  auto resolved = resolveGroupingExpression(expr, selectExprs);
  exprCache_.emplace(cacheKey, resolved);
  return resolved;
}

std::vector<lp::ExprApi> GroupByPlanner::resolveWithCache(
    const std::vector<ExpressionPtr>& exprs,
    const std::vector<lp::ExprApi>& selectExprs) {
  std::vector<lp::ExprApi> result;
  result.reserve(exprs.size());
  for (const auto& expr : exprs) {
    auto resolved = resolveWithCache(expr, selectExprs);

    // Expand COLUMNS() calls to multiple grouping keys.
    auto expanded =
        ColumnsExpansion::expand(resolved, *builder_, expr->location());
    if (!expanded.empty()) {
      result.insert(
          result.end(),
          std::make_move_iterator(expanded.begin()),
          std::make_move_iterator(expanded.end()));
    } else {
      result.push_back(std::move(resolved));
    }
  }
  return result;
}

core::ExprPtr GroupByPlanner::rewriteGroupingMarker(const core::ExprPtr& expr) {
  if (auto* call = asGroupingCall(expr)) {
    std::vector<int32_t> columnIndices;
    columnIndices.reserve(call->inputs().size());
    for (const auto& argument : call->inputs()) {
      // An argument naming an output alias names the grouping key that item
      // projects.
      auto input = argument;
      if (const auto item = selectProjection_.itemOf(argument)) {
        input = itemValues_.at(item.value()) != nullptr
            ? itemValues_.at(item.value())
            : selectProjection_.inlineReferences(argument, projections_);
      }
      VELOX_USER_CHECK(
          input->is(core::IExpr::Kind::kFieldAccess),
          "GROUPING() arguments must be column references");
      const auto* field = input->as<core::FieldAccessExpr>();
      auto it = groupingKeyToIndex_.find(input);
      VELOX_USER_CHECK(
          it != groupingKeyToIndex_.end(),
          "Not a grouping column: {}",
          field->name());
      columnIndices.push_back(it->second);
    }

    VELOX_USER_CHECK(
        !columnIndices.empty(),
        "GROUPING() requires at least one column argument");
    // Presto types GROUPING() by the number of column arguments: the bitmask
    // is INTEGER while it fits in int32, then BIGINT, with the sign bit
    // excluded in both cases.
    constexpr size_t kMaxGroupingArgsInteger = 31;
    constexpr size_t kMaxGroupingArgsBigint = 63;

    VELOX_USER_CHECK_LE(
        columnIndices.size(),
        kMaxGroupingArgsBigint,
        "Too many GROUPING() column arguments");

    const auto literal = [&](int64_t value) {
      return columnIndices.size() <= kMaxGroupingArgsInteger
          ? Variant(static_cast<int32_t>(value))
          : Variant(value);
    };

    if (groupingSetsIndices_.size() == 1) {
      return lp::Lit(literal(0)).expr();
    }

    // MSB = leftmost arg. Bit is 0 when column is present in the
    // active set, 1 when rolled up (absent).
    folly::F14FastSet<int32_t> setIndices;
    std::vector<Variant> bitmaskValues;
    bitmaskValues.reserve(groupingSetsIndices_.size());
    for (const auto& groupingSet : groupingSetsIndices_) {
      int64_t bitmask =
          static_cast<int64_t>((1ULL << columnIndices.size()) - 1);
      setIndices.clear();
      setIndices.insert(groupingSet.begin(), groupingSet.end());
      for (size_t i = 0; i < columnIndices.size(); ++i) {
        if (setIndices.contains(columnIndices[i])) {
          bitmask &=
              ~static_cast<int64_t>(1ULL << (columnIndices.size() - 1 - i));
        }
      }
      bitmaskValues.push_back(literal(bitmask));
    }

    // element_at is 1-indexed; $grouping_set_id is 0-based.
    return lp::Call(
               "element_at",
               lp::Lit(Variant::array(std::move(bitmaskValues))),
               lp::Call(
                   "plus",
                   lp::Col(kGroupingSetIdColumn),
                   lp::Lit(static_cast<int64_t>(1))))
        .expr();
  }

  return lp::IExprRewriter::rewriteInputs(
      expr, [this](const core::ExprPtr& input) {
        return rewriteGroupingMarker(input);
      });
}

void GroupByPlanner::resolveGroupingCalls(std::vector<lp::ExprApi>& exprs) {
  for (auto& expr : exprs) {
    auto resolved = rewriteGroupingMarker(expr.expr());
    if (resolved != expr.expr()) {
      expr = lp::ExprApi(std::move(resolved), expr.alias());
    }
  }
}

} // namespace axiom::sql::presto
