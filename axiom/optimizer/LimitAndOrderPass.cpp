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

#include "axiom/optimizer/LimitAndOrderPass.h"

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>

#include <folly/ConstexprMath.h>

#include "axiom/optimizer/NodeRewriter.h"

namespace facebook::axiom::optimizer {
namespace {

// True when 'node' computes a single `row_number` with no ORDER BY, so each
// row's value is its arbitrary arrival position rather than a function of the
// other rows in its partition.
bool isUnorderedRowNumber(const Window* node, const FunctionNames& names) {
  if (!node->orderKeys().empty() || node->functions().size() != 1) {
    return false;
  }
  const ExprCP call = node->functions()[0].call;
  return call->isCall(names.rowNumber);
}

// A count of this value means "no row bound" (a pure OFFSET)).
constexpr int64_t kNoCount = std::numeric_limits<int64_t>::max();

// A row bound: skip 'offset' rows, then emit up to 'count' (kNoCount means
// unbounded).
struct LimitBound {
  int64_t offset;
  int64_t count;

  // Returns offset + count, saturated at kNoCount.
  int64_t offsetPlusCount() const {
    return folly::constexpr_add_overflow_clamped(offset, count);
  }
};

// Composes two bounds: 'inner' is applied first, then 'outer' on its output.
// inner yields 'inner.count' rows after skipping 'inner.offset'; outer skips
// 'outer.offset' more of those and takes 'outer.count'.
LimitBound collapse(const LimitBound& outer, const LimitBound& inner) {
  const int64_t offset =
      folly::constexpr_add_overflow_clamped(inner.offset, outer.offset);
  int64_t count;
  if (inner.count == kNoCount) {
    // Inner unbounded: outer's bound governs the rows after outer.offset.
    count = outer.count;
  } else {
    const int64_t afterOuterOffset =
        std::max<int64_t>(0, inner.count - outer.offset);
    count = outer.count == kNoCount ? afterOuterOffset
                                    : std::min(outer.count, afterOuterOffset);
  }
  return {offset, count};
}

// True when the join's only question of its right side is whether it has a
// row: a semi or anti join with nothing to match on. A key or a filter would
// make the surviving row matter, so only an unconditional one qualifies.
// Null-aware semantics are defined over equi-keys, so a null-aware join never
// reaches this shape; the term states that rather than relying on it.
bool readsRightForExistenceOnly(const Join* join) {
  using velox::core::JoinType;
  const auto joinType = join->joinType();
  const bool existenceSideIsRight = joinType == JoinType::kLeftSemiFilter ||
      joinType == JoinType::kLeftSemiProject || joinType == JoinType::kAnti;
  return existenceSideIsRight && join->leftKeys().empty() &&
      join->filter().empty() && !join->nullAware();
}

// State threaded top-down.
struct LimitContext {
  // The row bound the consumer imposes on the current node's output, placed as
  // low as the per-node rules allow.
  std::optional<LimitBound> pending;

  // Whether the row order produced at the current node is preserved all the
  // way to the query output. A bare Sort reached with this false is dropped.
  bool orderPreserved{true};
};

// Top-down rewriter that threads the pending row bound and the
// order-preservation flag (see `LimitContext`) and applies the per-node
// limit/order rules described on `LimitAndOrderPass`.
class LimitAndOrderRewriter : public NodeRewriter<LimitContext> {
 public:
  using NodeRewriter::NodeRewriter;

 protected:
  // A Limit folds into the pending bound (collapse) and is dropped here; the
  // bound flows down to be fused into a Sort/TopN or materialized at a barrier.
  NodeCP rewriteLimit(const Limit* node, LimitContext& context) override {
    const LimitBound here{node->offset(), node->count()};
    const LimitBound bound =
        context.pending ? collapse(*context.pending, here) : here;
    if (bound.count == 0) {
      return builder().makeEmptyValues(node->outputColumns());
    }
    context.pending = bound;
    return rewrite(node->input(), context);
  }

  // A bounded pending bound fuses into a TopN. With no bound, a Sort whose
  // order is not observed (orderPreserved == false) is dropped — this covers a
  // Sort feeding an order-non-preserving operator and Sort-over-Sort. An
  // unbounded bound (pure OFFSET) keeps the Sort (the offset selects specific
  // sorted rows) under a materialized Limit. A bounded Sort becomes a TopN;
  // see makeTopN.
  NodeCP rewriteSort(const Sort* node, LimitContext& context) override {
    const auto pending = std::exchange(context.pending, std::nullopt);
    const bool dropSort = !pending && !context.orderPreserved;
    // A Sort establishes its own order, so its input's order is not preserved.
    context.orderPreserved = false;
    const NodeCP newInput = rewrite(node->input(), context);
    if (pending && pending->count != kNoCount) {
      return makeTopN(
          newInput,
          node->orderKeys(),
          node->orderTypes(),
          pending->offset,
          pending->count);
    }
    if (dropSort) {
      return newInput;
    }
    const NodeCP sort = newInput == node->input() ? node
                                                  : builder().make<Sort>(
                                                        {newInput,
                                                         node->orderKeys(),
                                                         node->orderTypes(),
                                                         node->isPartial()});
    return materialize(pending, sort);
  }

  // A pending bound folds into the TopN's bound. The TopN moves below a
  // Project; see makeTopN.
  NodeCP rewriteTopN(const TopN* node, LimitContext& context) override {
    const auto pending = std::exchange(context.pending, std::nullopt);
    // A TopN establishes its own order, so its input's order is not preserved.
    context.orderPreserved = false;
    const NodeCP newInput = rewrite(node->input(), context);
    if (pending) {
      const LimitBound folded =
          collapse(*pending, {node->offset(), node->count()});
      if (folded.count == 0) {
        return builder().makeEmptyValues(node->outputColumns());
      }
      return makeTopN(
          newInput,
          node->orderKeys(),
          node->orderTypes(),
          folded.offset,
          folded.count);
    }
    return makeTopN(
        newInput,
        node->orderKeys(),
        node->orderTypes(),
        node->offset(),
        node->count());
  }

  // UnionAll: copy a bounded bound into every leg (each leg needs at most
  // offset + count rows) and keep the original bound above the union.
  NodeCP rewriteUnionAll(const UnionAll* node, LimitContext& context) override {
    const auto pending = std::exchange(context.pending, std::nullopt);
    std::optional<LimitBound> legBound;
    if (pending && pending->offsetPlusCount() != kNoCount) {
      legBound = LimitBound{0, pending->offsetPlusCount()};
    }

    NodeVector newInputs;
    newInputs.reserve(node->inputs().size());
    bool changed = false;
    for (const NodeCP input : node->inputs()) {
      LimitContext legContext;
      legContext.pending = legBound;
      // UnionAll does not preserve any leg's row order.
      legContext.orderPreserved = false;
      const NodeCP newInput = rewrite(input, legContext);
      changed |= newInput != input;
      newInputs.push_back(newInput);
    }

    const NodeCP newUnion = changed
        ? builder().make<UnionAll>(
              {std::move(newInputs), node->legColumns(), node->outputColumns()})
        : node;
    return materialize(pending, newUnion);
  }

  // EnforceSingleRow yields <=1 row and throws if its input has more. A bound
  // with offset 0 keeps that row, so it is redundant and dropped. A positive
  // offset yields zero rows, but the node must still run to enforce its
  // single-row check, so the bound is materialized above it rather than
  // replacing the node (which would skip the check).
  NodeCP rewriteEnforceSingleRow(
      const EnforceSingleRow* node,
      LimitContext& context) override {
    const auto pending = std::exchange(context.pending, std::nullopt);
    const auto bound =
        (pending && pending->offset > 0) ? pending : std::nullopt;
    return materialize(
        bound, NodeRewriter::rewriteEnforceSingleRow(node, context));
  }

  // Barriers: a bound cannot move below them, so materialize it above and
  // rewrite the inputs with no pending bound. 'preservesOrder' says whether the
  // node passes its input's order through (drives the bare-Sort drop below).
  //
  // The multi-input barrier (Apply) delegates to the base rewriter, which
  // rewrites all inputs with this one shared context. That is safe because the
  // macro clears `pending` (via the std::exchange below) and sets
  // `orderPreserved` false *before* delegating, so no input is rewritten with
  // the bound and none re-enables order preservation.
#define LIMIT_BARRIER(NodeT, RewriteMethod, preservesOrder)                  \
  NodeCP RewriteMethod(const NodeT* node, LimitContext& context) override {  \
    const auto pending = std::exchange(context.pending, std::nullopt);       \
    if (!(preservesOrder)) {                                                 \
      context.orderPreserved = false;                                        \
    }                                                                        \
    return materialize(pending, NodeRewriter::RewriteMethod(node, context)); \
  }

  LIMIT_BARRIER(Scan, rewriteScan, true)
  LIMIT_BARRIER(Values, rewriteValues, true)
  LIMIT_BARRIER(Filter, rewriteFilter, true)
  LIMIT_BARRIER(Aggregation, rewriteAggregate, false)
  LIMIT_BARRIER(GroupId, rewriteGroupId, false)
  // Unnest emits each input row's unnested rows in input order, so it passes
  // its input's order through: a Sort below it stays observable.
  LIMIT_BARRIER(Unnest, rewriteUnnest, true)
  LIMIT_BARRIER(Apply, rewriteApply, false)
  LIMIT_BARRIER(EnforceDistinct, rewriteEnforceDistinct, false)
  // A bound below an Observe would hide rows from the observation.
  LIMIT_BARRIER(Observe, rewriteObserve, true)
  LIMIT_BARRIER(TopNRowNumber, rewriteTopNRowNumber, false)
  LIMIT_BARRIER(Exchange, rewriteExchange, false)
  LIMIT_BARRIER(WorkingTable, rewriteWorkingTable, true)
  // A read hands the input's rows to any driver, in no order.
  LIMIT_BARRIER(InvariantTable, rewriteInvariantTable, false)
  LIMIT_BARRIER(InvariantHashJoin, rewriteInvariantHashJoin, false)
  LIMIT_BARRIER(FixedPoint, rewriteFixedPoint, false)
  LIMIT_BARRIER(Repeat, rewriteRepeat, false)
  // A write does not keep its input's order.
  LIMIT_BARRIER(TableWrite, rewriteTableWrite, false)
  // A probe row gives up to 'k' rows per matching index, and none for an inner
  // search that matches nothing, so a bound on the output does not bound an
  // input.
  LIMIT_BARRIER(VectorSearch, rewriteVectorSearch, false)

#undef LIMIT_BARRIER

  // A Join is a barrier like the nodes above, with one addition: when it asks
  // only whether its right side has any row — a semi or anti join with no keys
  // and no filter — one row answers that, so the right side is rewritten under
  // a bound of one.
  NodeCP rewriteJoin(const Join* node, LimitContext& context) override {
    const auto pending = std::exchange(context.pending, std::nullopt);
    context.orderPreserved = false;

    NodeCP newLeft = rewrite(node->left(), context);

    LimitContext rightContext;
    rightContext.orderPreserved = false;
    if (readsRightForExistenceOnly(node)) {
      rightContext.pending = LimitBound{/*offset=*/0, /*count=*/1};
    }
    NodeCP newRight = rewrite(node->right(), rightContext);

    NodeCP newJoin = node;
    if (newLeft != node->left() || newRight != node->right()) {
      auto key = node->key();
      key.left = newLeft;
      key.right = newRight;
      newJoin = builder().make<Join>(std::move(key));
    }
    return materialize(pending, newJoin);
  }

  // Window: a bound above it counts the rows it emits, which is its input's
  // rows, but the values its functions compute read the whole partition — so a
  // bound below would change them. The exception is an unordered `row_number`,
  // whose value is the arbitrary arrival position: numbering only the rows the
  // bound keeps is as valid an answer as numbering all of them.
  NodeCP rewriteWindow(const Window* node, LimitContext& context) override {
    context.orderPreserved = false;
    if (isUnorderedRowNumber(node, builder().functionNames())) {
      return NodeRewriter::rewriteWindow(node, context);
    }
    const auto pending = std::exchange(context.pending, std::nullopt);
    return materialize(pending, NodeRewriter::rewriteWindow(node, context));
  }

  NodeCP rewriteRowNumber(const RowNumber* /*node*/, LimitContext& /*context*/)
      override {
    // Pushdown and prune specializes a Window into a RowNumber, and runs after
    // this pass. Should that order change, handle a RowNumber the way
    // `rewriteWindow` handles an unordered row_number: a bound may move below
    // one that has no limit of its own.
    VELOX_UNREACHABLE("A RowNumber cannot reach this pass");
  }

  // Project, AssignUniqueId, and MarkDistinct are row-preserving (1:1), so the
  // base rewrites — which thread the pending bound into the input — push the
  // bound below them unchanged.

 private:
  // Makes a TopN over 'input'. A TopN keeps a bounded number of rows, so it
  // moves below a deterministic Project that computes a value other than its
  // sort keys, and the Project computes its values only on the kept rows. A
  // sort key the Project computes is computed below the TopN instead, under
  // the same column.
  NodeCP makeTopN(
      NodeCP input,
      const ExprVector& orderKeys,
      const OrderTypeVector& orderTypes,
      int64_t offset,
      int64_t count) {
    if (!input->is(NodeType::kProject)) {
      return builder().make<TopN>(
          {input, orderKeys, orderTypes, offset, count});
    }
    const auto* project = input->as<Project>();
    if (!project->isDeterministic() ||
        !computesBesideKeys(*project, orderKeys)) {
      return builder().make<TopN>(
          {input, orderKeys, orderTypes, offset, count});
    }

    const auto& columns = project->outputColumns();
    ExprVector aboveExprs = project->exprs();
    ExprVector inputKeys;
    ExprVector keyExprs;
    ColumnVector keyColumns = project->input()->outputColumns();
    keyExprs.assign(keyColumns.begin(), keyColumns.end());
    for (ExprCP key : orderKeys) {
      const auto index = std::ranges::find(columns, key) - columns.begin();
      ExprCP expr = aboveExprs[index];
      if (expr->isColumn()) {
        inputKeys.push_back(expr);
        continue;
      }
      keyExprs.push_back(expr);
      keyColumns.push_back(columns[index]);
      inputKeys.push_back(columns[index]);
      aboveExprs[index] = columns[index];
    }

    NodeCP topNInput = project->input();
    if (keyColumns.size() > topNInput->outputColumns().size()) {
      topNInput = builder().make<Project>(
          {topNInput, std::move(keyExprs), std::move(keyColumns)});
    }
    return builder().make<Project>(
        {makeTopN(topNInput, inputKeys, orderTypes, offset, count),
         std::move(aboveExprs),
         columns});
  }

  // True if 'project' computes a value that is not one of 'orderKeys'.
  static bool computesBesideKeys(
      const Project& project,
      const ExprVector& orderKeys) {
    const auto& exprs = project.exprs();
    const auto& columns = project.outputColumns();
    for (size_t i = 0; i < exprs.size(); ++i) {
      if (!exprs[i]->isColumn() &&
          std::ranges::find(orderKeys, columns[i]) == orderKeys.end()) {
        return true;
      }
    }
    return false;
  }

  // Wraps 'node' in a Limit carrying the bound, or returns it unchanged when
  // there is no bound or the bound keeps every row.
  NodeCP materialize(const std::optional<LimitBound>& pending, NodeCP node) {
    if (!pending ||
        Limit::keepsAllRows(node, pending->offset, pending->count)) {
      return node;
    }
    return builder().make<Limit>({node, pending->offset, pending->count});
  }
};

} // namespace

NodeCP LimitAndOrderPass::run(NodeCP root, Builder& builder) {
  LimitContext context;
  return LimitAndOrderRewriter(builder).rewrite(root, context);
}

} // namespace facebook::axiom::optimizer
