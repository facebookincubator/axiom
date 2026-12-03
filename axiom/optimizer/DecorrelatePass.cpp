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

#include "axiom/optimizer/DecorrelatePass.h"

#include <algorithm>

#include <ranges>

#include "axiom/optimizer/AggregateRecovery.h"
#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/ExprSimplifier.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/JoinCondition.h"
#include "axiom/optimizer/NodeExpressions.h"
#include "axiom/optimizer/NodeRewriter.h"
#include "axiom/optimizer/NodeSimplifier.h"
#include "axiom/optimizer/PrecomputeProjections.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/AggregateFunctionRegistry.h"

namespace facebook::axiom::optimizer {

namespace {

// Returns the subset of `inputColumns` referenced anywhere inside
// `body`'s tree (in expressions on body's nodes and recursive
// sub-nodes). Refs at the Apply boundary (caller's `Apply.filter`)
// are NOT included — those become `Join.filter` at terminus and
// don't block iteration; only refs INSIDE body block terminus.
//
// Recompute (not incremental): a peel may have absorbed body's only
// occurrence of an outer col (drop the ref) or only one of several
// (ref still in body via other occurrences). Subtracting per-peel
// would be wrong; only this walk gives the right answer.
//
// TODO: cache per-node correlation sets to avoid re-walking the full
// body on every iteration. Optimization, not correctness.
ColumnVector recomputeCorrelations(
    NodeCP body,
    const ColumnVector& inputColumns) {
  PlanObjectSet inputSet = PlanObjectSet::fromObjects(inputColumns);
  PlanObjectSet found;

  auto walk = [&](auto& self, NodeCP node) -> void {
    forEachExpressionInNode(node, [&](ExprCP expr) {
      expr->columns().forEach<Column>([&](const Column* column) {
        if (inputSet.contains(column)) {
          found.add(column);
        }
      });
    });
    for (NodeCP child : node->inputs()) {
      self(self, child);
    }
  };
  walk(walk, body);

  ColumnVector result;
  for (ColumnCP column : inputColumns) {
    if (found.contains(column)) {
      result.push_back(column);
    }
  }
  return result;
}

// True when a Sort sits somewhere in the chain of single-input nodes below
// 'node'. Such a Sort establishes an order the caller cannot see.
bool hasSortBelow(NodeCP node) {
  for (NodeCP below = node; below->inputs().size() == 1;
       below = below->inputs()[0]) {
    if (below->is(NodeType::kSort)) {
      return true;
    }
  }
  return false;
}

// Returns 'node' as a Project when it emits columns of its input unchanged,
// dropping some but computing and renaming none, and nullptr otherwise. A
// Project emitting nothing is not pass-through: it keeps only the rows.
const Project* asPassThroughProject(NodeCP node) {
  if (!node->is(NodeType::kProject)) {
    return nullptr;
  }
  const Project* project = node->as<Project>();
  if (project->exprs().empty()) {
    return nullptr;
  }
  for (size_t i = 0; i < project->exprs().size(); ++i) {
    if (project->exprs()[i] != project->outputColumns()[i]) {
      return nullptr;
    }
  }
  return project;
}

// True when a kLeftSemiProject Apply's body Aggregate can be dropped
// without changing the mark: the accumulated filter and `inBodyKey` can all be
// evaluated below the Aggregate (Aggregation::canFilterBelow).
bool canElideBodyAggregate(
    ApplyCP node,
    AggregationCP aggregate,
    const ExprVector& accumulatedFilter) {
  if (aggregate->producesRowOnEmptyInput()) {
    return false;
  }
  if (node->inBodyKey() != nullptr &&
      !aggregate->canFilterBelow(node->inBodyKey())) {
    return false;
  }
  return std::ranges::all_of(accumulatedFilter, [&](ExprCP conjunct) {
    return aggregate->canFilterBelow(conjunct);
  });
}

// Returns nullptr if `expr` is null; otherwise delegates to
// `ExprFactory::substitute`.
ExprCP substituteOrNull(
    ExprFactory& exprFactory,
    ExprCP expr,
    const ColumnVector& sources,
    const ExprVector& targets) {
  return expr == nullptr ? nullptr
                         : exprFactory.substitute(expr, sources, targets);
}

// True if `expr` evaluates to NULL on a pad row of a kLeft Apply,
// where every column of `bodyColumns` is NULL. A default-null
// function returns NULL for a NULL argument, so an expression built
// only from those and reading at least one body column is NULL there
// already and needs no includeMarker guard.
bool isNullOnPadRows(ExprCP expr, const PlanObjectSet& bodyColumns) {
  return expr->columns().hasIntersection(bodyColumns) &&
      !expr->containsNonDefaultNullBehavior();
}

// Decorrelate pass implementation. The per-Apply loop:
// recompute `correlationColumns` from body; if empty, hit terminus;
// otherwise dispatch a peel rule by body's outermost operator and
// continue.
class Decorrelator : public NodeRewriter<> {
 public:
  Decorrelator(Builder& builder, velox::core::ExpressionEvaluator& evaluator)
      : NodeRewriter(builder),
        exprFactory_(builder),
        simplifier_(builder, evaluator),
        nodeSimplifier_(builder, simplifier_) {}

 protected:
  // Decorrelating a subquery body in a loop's step leaves subtrees that read
  // no state and reference no outer columns; they become inputs of the loop.
  NodeCP rewriteFixedPoint(const FixedPoint* node, NoContext& context)
      override {
    NodeCP rewritten = NodeRewriter::rewriteFixedPoint(node, context);
    return builder().make<FixedPoint>(FixedPoint::withInvariantInputs(
        rewritten->as<FixedPoint>()->key(), builder()));
  }

  NodeCP rewriteApply(ApplyCP node, NoContext& context) override {
    // Bottom-up: nested Apply nodes inside input / body get
    // decorrelated first via the base rewriter's dispatch.
    NodeCP input = rewrite(node->input(), context);
    NodeCP body = rewrite(node->body(), context);

    ExprVector accumulatedFilter = node->filter();

    // Recompute correlations from body before each iteration;
    // terminus when empty.
    while (true) {
      ColumnVector correlations =
          recomputeCorrelations(body, input->outputColumns());

      if (correlations.empty()) {
        return terminus(node, input, body, accumulatedFilter);
      }

      // Dispatch by body's outermost operator.
      if (body->is(NodeType::kFilter)) {
        // Filter peel: absorb all predicates into Apply.filter; body
        // shrinks to Filter's child.
        const Filter* filterBody = body->as<Filter>();
        appendAll(accumulatedFilter, filterBody->predicates());
        body = filterBody->input();
        continue;
      }

      if (body->is(NodeType::kProject)) {
        // Project peel returns the fully-decorrelated subtree (it
        // builds the inner Apply and recurses). Driver loop ends here.
        if (node->isLeftSemiProject()) {
          return projectPeelSemi(node, input, body, accumulatedFilter);
        }
        return projectPeelNonSemi(node, input, body, accumulatedFilter);
      }

      if (body->is(NodeType::kAggregate)) {
        // Aggregate peel returns the fully-decorrelated subtree.
        return aggregatePeel(node, input, body, accumulatedFilter);
      }

      if (body->is(NodeType::kLimit)) {
        return limitPeel(node, input, body, accumulatedFilter);
      }

      if (body->is(NodeType::kJoin)) {
        if (auto lifted = liftCorrelationAboveJoin(
                body->as<Join>(), input->outputColumns())) {
          appendAll(accumulatedFilter, lifted->predicates);
          body = lifted->body;
          continue;
        }
        return joinPeel(node, input, body, accumulatedFilter);
      }

      if (body->is(NodeType::kAssignUniqueId)) {
        return assignUniqueIdPeel(node, input, body, accumulatedFilter);
      }

      if (body->is(NodeType::kUnnest)) {
        return unnestPeel(node, input, body, accumulatedFilter);
      }

      if (body->is(NodeType::kEnforceDistinct)) {
        return enforceDistinctPeel(node, input, body, accumulatedFilter);
      }

      VELOX_NYI(
          "Correlated reference inside a {} branch is not supported yet",
          body->nodeType());
    }
  }

 private:
  // Positionally aligned output and source schemas for an Apply boundary.
  struct ApplyColumns {
    // Columns visible above the Apply.
    ColumnVector outputs;
    // Columns supplying `outputs` from the Apply inputs.
    ColumnVector sources;
    // `outputs` widened to expressions for source-to-output substitution.
    ExprVector outputExpressions;
  };

  // Creates an Apply schema, assigning fresh identities to a kLeft body's
  // null-extended outputs.
  ApplyColumns applyColumns(
      NodeCP input,
      NodeCP body,
      velox::core::JoinType kind,
      ColumnCP markColumn,
      ColumnCP includeMarker) {
    ColumnVector sources = input->outputColumns();
    ColumnVector outputs = sources;
    if (kind == velox::core::JoinType::kLeftSemiProject) {
      VELOX_CHECK_NOT_NULL(markColumn);
      VELOX_CHECK_NULL(includeMarker);
      sources.push_back(markColumn);
      outputs.push_back(markColumn);
    } else {
      VELOX_CHECK_NULL(markColumn);
      for (ColumnCP source : body->outputColumns()) {
        if (std::ranges::find(sources, source) == sources.end()) {
          sources.push_back(source);
          outputs.push_back(
              kind == velox::core::JoinType::kLeft
                  ? Column::createForNullExtendedValue(source)
                  : source);
        }
      }
      if (kind == velox::core::JoinType::kLeft) {
        VELOX_CHECK_NOT_NULL(includeMarker);
        sources.push_back(includeMarker);
        outputs.push_back(includeMarker);
      } else {
        VELOX_CHECK_EQ(kind, velox::core::JoinType::kInner);
        VELOX_CHECK_NULL(includeMarker);
      }
    }
    ExprVector outputExpressions;
    appendAll(outputExpressions, outputs);
    return {
        std::move(outputs),
        std::move(sources),
        std::move(outputExpressions),
    };
  }

  // Rewrites every expression carried by an aggregate call across a column
  // boundary.
  AggregateCallVector substituteAggregates(
      const AggregateCallVector& aggregates,
      const ColumnVector& sources,
      const ExprVector& targets) {
    AggregateCallVector result;
    result.reserve(aggregates.size());
    for (const optimizer::Aggregate* aggregate : aggregates) {
      result.push_back(
          builder().rebuildAggregate(
              aggregate,
              exprFactory_.substitute(aggregate->args(), sources, targets),
              aggregate->isDistinct(),
              exprFactory_.substitute(aggregate->condition(), sources, targets),
              exprFactory_.substitute(
                  aggregate->orderKeys(), sources, targets)));
    }
    return result;
  }

  // Project peel (Rule A) for non-semi kinds (kLeft, kInner): Project
  // lifts above Apply. Apply's body becomes Project's child; the lifted
  // Project above the decorrelated inner Apply reproduces the original
  // output schema using Project's original exprs (which may reference L
  // cols, now visible above the inner Apply per the relaxed contract).
  //
  // kLeft carries pad rows and the includeMarker; kInner has neither.
  //
  // Recurses on the inner Apply so the driver continues peeling whatever
  // remains in body (more Filters / Projects below, or terminus).
  NodeCP projectPeelNonSemi(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    const bool hasMarker = node->isLeft();
    const Project* projectBody = body->as<Project>();
    NodeCP newBody = projectBody->input();

    // If accumulatedFilter references any of Project's output cols,
    // substitute those refs with Project's corresponding exprs. After
    // Project peels, body becomes newBody, and Project's outputs no
    // longer exist below — but their values are computed by Project's
    // exprs, which reference newBody cols (and possibly outer cols) —
    // all visible in the inner Apply's outputColumns. Pass-through
    // Project entries (where expr == output col) substitute to
    // themselves — no-op.
    ExprVector newAccumulatedFilter = exprFactory_.substitute(
        accumulatedFilter, projectBody->outputColumns(), projectBody->exprs());

    // Build inner Apply with body = Project's child. Inner Apply
    // inherits the outer's includeMarker. Body cols that alias input
    // cols by identity collapse to a single slot.
    ApplyColumns innerColumns = applyColumns(
        input,
        newBody,
        node->kind(),
        /*markColumn=*/nullptr,
        hasMarker ? node->includeMarker() : nullptr);

    // Recompute correlations for the inner body. Project peel may have
    // lifted outer-column refs out of body (into the lifted Project
    // above), shrinking the correlation set.
    ColumnVector innerCorrelations =
        recomputeCorrelations(newBody, input->outputColumns());

    NodeCP innerApply = builder().make<Apply>({
        input,
        newBody,
        std::move(innerCorrelations),
        node->kind(),
        std::move(newAccumulatedFilter),
        node->enforceSingleRow(),
        node->markColumn(),
        node->inLhs(),
        node->inBodyKey(),
        node->includeMarker(),
        innerColumns.outputs,
        innerColumns.sources,
    });

    // Recurse: continue peeling whatever's in newBody, or hit terminus.
    NodeCP decorrelatedInner = rewrite(innerApply);

    // Build lifted Project reproducing the original Apply output schema:
    // input cols pass through; each Project output col is recomputed from its
    // original expr (per-kind handling below); cols already present in input
    // collapse to the same slot.
    const PlanObjectSet bodyColumns =
        PlanObjectSet::fromObjects(newBody->outputColumns());

    ExprVector liftedExprs;
    liftedExprs.reserve(
        input->outputColumns().size() + projectBody->exprs().size() + 1);
    appendAll(liftedExprs, input->outputColumns());
    PlanObjectSet liftedSeen =
        PlanObjectSet::fromObjects(input->outputColumns());
    const auto& projectOutputs = projectBody->outputColumns();
    for (size_t i = 0; i < projectBody->exprs().size(); ++i) {
      ColumnCP outputColumn = projectOutputs[i];
      if (liftedSeen.contains(outputColumn)) {
        continue;
      }
      liftedSeen.add(outputColumn);
      ExprCP expr = projectBody->exprs()[i];
      const bool nullOnPad = isNullOnPadRows(expr, bodyColumns);
      expr = exprFactory_.substitute(
          expr, innerColumns.sources, innerColumns.outputExpressions);
      if (hasMarker && !nullOnPad) {
        // kLeft: NULL out exprs a pad row would otherwise give a value.
        liftedExprs.push_back(nullUnless(node->includeMarker(), expr));
      } else {
        liftedExprs.push_back(expr);
      }
    }
    if (hasMarker) {
      liftedExprs.push_back(node->includeMarker());
    }

    return builder().make<Project>({
        decorrelatedInner,
        std::move(liftedExprs),
        node->outputColumns(),
    });
  }

  // Project peel (Rule B) for kLeftSemiProject. Project dissolves
  // into the mark predicate: substitute refs to Project's output cols
  // in `inBodyKey` (and `Apply.filter`) with Project's corresponding
  // exprs. Body becomes Project's child; no Project lives above Apply
  // (kSemi's output doesn't carry body cols, so there's nothing for a
  // lifted Project to feed). Recurses on the inner Apply.
  NodeCP projectPeelSemi(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    const Project* projectBody = body->as<Project>();
    NodeCP newBody = projectBody->input();

    // Substitution: Project's output cols → Project's exprs.
    // (Pass-through entries have expr == output col, so they substitute
    // to themselves — no-op.)
    ExprCP newInBodyKey = substituteOrNull(
        exprFactory_,
        node->inBodyKey(),
        projectBody->outputColumns(),
        projectBody->exprs());
    ExprVector newAccumulatedFilter = exprFactory_.substitute(
        accumulatedFilter, projectBody->outputColumns(), projectBody->exprs());

    // Recompute inner correlations against the new body.
    ColumnVector innerCorrelations =
        recomputeCorrelations(newBody, input->outputColumns());

    // Inner Apply.outputColumns for kLeftSemiProject:
    //   input.cols ++ markColumn (per Apply contract).
    ColumnVector innerOutputColumns;
    innerOutputColumns.reserve(input->outputColumns().size() + 1);
    appendAll(innerOutputColumns, input->outputColumns());
    innerOutputColumns.push_back(node->markColumn());

    NodeCP innerApply = builder().make<Apply>({
        input,
        newBody,
        std::move(innerCorrelations),
        velox::core::JoinType::kLeftSemiProject,
        newAccumulatedFilter,
        /*enforceSingleRow=*/false,
        node->markColumn(),
        node->inLhs(),
        newInBodyKey,
        /*includeMarker=*/nullptr,
        std::move(innerOutputColumns),
    });

    return rewrite(innerApply);
  }

  // Peels a Limit body operator. Handles all kind × count
  // combinations; kSemi+IN with count >= 1 and non-zero Limit.offset
  // are NYI.
  NodeCP limitPeel(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    LimitCP limitBody = body->as<Limit>();
    VELOX_USER_CHECK_EQ(
        limitBody->offset(),
        0,
        "Decorrelate: Limit with non-zero offset in correlated body "
        "not yet supported");
    // Translate rewrites `LIMIT 0` to `Values(empty)` before this pass,
    // so decorrelate never sees a zero-count Limit body.
    const int64_t count{limitBody->count()};
    VELOX_CHECK_GE(count, 1);
    const bool isInSubquery =
        node->isLeftSemiProject() && node->inLhs() != nullptr;

    if (node->isLeftSemiProject() && !isInSubquery) {
      return limitPeelDropForExists(node, input, limitBody, accumulatedFilter);
    }
    VELOX_NYI_CHECK(
        !isInSubquery,
        "Decorrelate: kLeftSemiProject IN over Limit with count >= 1 "
        "not yet implemented (LIMIT must precede the IN equi check)");
    if (node->isInner() || node->isLeft()) {
      if (auto equi =
              limitPeelEqui(node, input, limitBody, count, accumulatedFilter)) {
        return *equi;
      }
      VELOX_NYI_CHECK(
          !node->isInner(),
          "Decorrelate: INNER LATERAL over a Limit body is not yet "
          "supported for this shape");
    }
    VELOX_USER_CHECK(
        node->isLeft(),
        "Decorrelate Limit peel: unexpected Apply kind {}",
        node->kind());
    return limitPeelLeftWindowed(
        node, input, limitBody, count, accumulatedFilter);
  }

  // kSemi+EXISTS+count>=1: drop Limit, recurse on body = Limit.input.
  // Existence is unchanged when truncating to first N for N>=1.
  NodeCP limitPeelDropForExists(
      ApplyCP node,
      NodeCP input,
      LimitCP limitBody,
      ExprVector accumulatedFilter) {
    NodeCP newBody = limitBody->input();
    ColumnVector innerOutputColumns;
    innerOutputColumns.reserve(input->outputColumns().size() + 1);
    appendAll(innerOutputColumns, input->outputColumns());
    innerOutputColumns.push_back(node->markColumn());
    ColumnVector innerCorrelations =
        recomputeCorrelations(newBody, input->outputColumns());
    NodeCP innerApply = builder().make<Apply>({
        input,
        newBody,
        std::move(innerCorrelations),
        node->kind(),
        std::move(accumulatedFilter),
        /*enforceSingleRow=*/false,
        node->markColumn(),
        node->inLhs(),
        node->inBodyKey(),
        /*includeMarker=*/nullptr,
        std::move(innerOutputColumns),
    });
    return rewrite(innerApply);
  }

  // The ORDER BY 'node' establishes, and 'node' without it.
  struct BodyOrder {
    // 'node' with the Sort removed, or 'node' itself where there was none.
    NodeCP body;
    // The Sort's keys, empty where there was no Sort.
    ExprVector orderKeys;
    OrderTypeVector orderTypes;
  };

  // Takes the ORDER BY off 'node' so a row_number can carry it. Returns
  // nullopt where a Sort sits below 'node' instead: its order decides which
  // rows a LIMIT keeps, and a ranking that cannot see it would pick others.
  static std::optional<BodyOrder> takeSortOrder(NodeCP node) {
    if (node->is(NodeType::kSort)) {
      const Sort* sort = node->as<Sort>();
      return BodyOrder{sort->input(), sort->orderKeys(), sort->orderTypes()};
    }
    if (hasSortBelow(node)) {
      return std::nullopt;
    }
    return BodyOrder{node, {}, {}};
  }

  // Replaces the Sort in 'node' with a ranking over 'partitionKeys', keeping
  // only the first 'count' rows of each partition. Descends through Projects
  // that only pass columns through, so the ranking lands where the Sort's keys
  // are still in scope. With no Sort at all the rows are ranked as they
  // arrive, which is what an unordered LIMIT asks for. Returns nullopt when a
  // Sort sits below where the descent reaches, since ranking would then pick
  // rows in an order that Sort was there to decide.
  std::optional<NodeCP> rankPerPartition(
      NodeCP node,
      const ExprVector& partitionKeys,
      int64_t count) {
    if (const Project* project = asPassThroughProject(node)) {
      auto input = rankPerPartition(project->input(), partitionKeys, count);
      if (!input.has_value()) {
        return std::nullopt;
      }
      return builder().make<Project>(
          {*input, project->exprs(), project->outputColumns()});
    }

    auto order = takeSortOrder(node);
    if (!order.has_value()) {
      return std::nullopt;
    }

    ColumnCP rowNumberColumn = makeIdColumn("__limit_rn");
    NodeCP windowed = addRowNumberWindow(
        order->body,
        partitionKeys,
        rowNumberColumn,
        std::move(order->orderKeys),
        std::move(order->orderTypes));

    const Literal* countLiteral =
        builder().makeLiteral(velox::Variant(count), toType(velox::BIGINT()));
    return builder().make<Filter>(
        {windowed,
         ExprVector{
             exprFactory_.makeLessThanOrEqual(rowNumberColumn, countLiteral)}});
  }

  // What a join-back produced.
  struct JoinBack {
    // The join, with the outer tagged and the scalar bound asserted where the
    // caller asked for them.
    NodeCP node;

    // Reads NULL on a padded left-join row, or nullptr for an inner join or
    // where the caller asked for no marker.
    ColumnCP includeMarker;

    // Maps the body's columns to the identities published by the join.
    ColumnVector bodySources;
    ColumnVector bodyOutputs;
  };

  // Joins a correlation-free 'body' back to 'input' on the lifted equi keys,
  // so the body is read once rather than once per outer row. The join publishes
  // the outer columns and 'bodyColumns'.
  //
  // A left join pads an outer the body has no row for. 'markPads' asks for a
  // marker the pad reads NULL: sourcing it from the body makes the pad visible
  // above, where a literal would claim the outer had a row.
  //
  // 'enforceSingleRow' tags the outer rows and asserts one row each over the
  // join's output, for a body that can match an outer more than once.
  JoinBack joinBodyBack(
      ApplyCP apply,
      NodeCP input,
      NodeCP body,
      velox::core::JoinType joinType,
      const ExprVector& leftKeys,
      const ExprVector& rightKeys,
      ColumnVector bodySources,
      ColumnVector bodyOutputs,
      bool markPads,
      bool enforceSingleRow) {
    VELOX_CHECK(
        joinType == velox::core::JoinType::kInner ||
        joinType == velox::core::JoinType::kLeft);
    VELOX_CHECK(!markPads || joinType == velox::core::JoinType::kLeft);
    VELOX_CHECK_EQ(bodySources.size(), bodyOutputs.size());
    ColumnCP includeMarkerSource = nullptr;
    if (markPads) {
      includeMarkerSource = makeIncludeSource(apply->includeMarker());
      body = addIncludeMarkerToBody(
          body, includeMarkerSource, input->outputColumns());
    }

    NodeCP joinLeft = input;
    ColumnCP rowId = nullptr;
    if (enforceSingleRow) {
      rowId = makeIdColumn();
      joinLeft = tagOuterRows(input, rowId);
    }

    ColumnVector joinSources = joinLeft->outputColumns();
    ColumnVector joinOutput = joinSources;
    appendAll(joinSources, bodySources);
    appendAll(joinOutput, bodyOutputs);
    if (includeMarkerSource != nullptr) {
      joinSources.push_back(includeMarkerSource);
      joinOutput.push_back(apply->includeMarker());
    }

    NodeCP join = builder().make<Join>({
        joinLeft,
        body,
        joinType,
        leftKeys,
        rightKeys,
        /*filter=*/{},
        /*nullAware=*/false,
        /*nullAsValue=*/false,
        std::move(joinOutput),
        std::move(joinSources),
    });

    return JoinBack{
        rowId != nullptr ? enforceScalarSingleRow(join, rowId) : join,
        includeMarkerSource != nullptr ? apply->includeMarker() : nullptr,
        std::move(bodySources),
        std::move(bodyOutputs),
    };
  }

  // kLeft or kInner over a Limit whose correlation is an equality: rank the
  // body once, partitioned by the correlation key, and join it back to the
  // outer. The body is read once rather than once per outer row. The kLeft
  // join keeps an unmatched outer with NULL body values; the kInner join drops
  // it.
  //
  // Returns nullopt for the correlations and counts this shape cannot serve,
  // leaving them to the per-outer form.
  std::optional<NodeCP> limitPeelEqui(
      ApplyCP node,
      NodeCP input,
      LimitCP limitBody,
      int64_t count,
      const ExprVector& accumulatedFilter) {
    // A filter above the body would have to be applied after the join-back,
    // and more than one row per outer would still need the scalar bound
    // asserted; both are left to the per-outer form.
    if (!accumulatedFilter.empty() || (count > 1 && node->enforceSingleRow())) {
      return std::nullopt;
    }

    auto correlation =
        liftEquiCorrelation(limitBody->input(), input->outputColumns());
    if (!correlation.has_value()) {
      return std::nullopt;
    }

    auto [bodyWithPartitionKeys, partitionKeys] =
        PrecomputeProjections::materializeKeys(
            correlation->cleanBody,
            correlation->rightKeys,
            builder(),
            simplifier_);
    auto rankedBody =
        rankPerPartition(bodyWithPartitionKeys, partitionKeys, count);
    if (!rankedBody.has_value()) {
      return std::nullopt;
    }

    // Ranking to `count` rows per key already holds any scalar bound this
    // shape accepts, so the join needs no assertion of its own.
    ColumnVector bodyOutputs;
    bodyOutputs.reserve(limitBody->outputColumns().size());
    for (ColumnCP source : limitBody->outputColumns()) {
      bodyOutputs.push_back(node->outputForSource(source));
    }
    JoinBack back = joinBodyBack(
        node,
        input,
        *rankedBody,
        node->kind(),
        correlation->leftKeys,
        partitionKeys,
        limitBody->outputColumns(),
        std::move(bodyOutputs),
        /*markPads=*/node->isLeft(),
        /*enforceSingleRow=*/false);

    ExprVector visibleColumns;
    appendAll(visibleColumns, node->outputColumns());
    return projectApplyOutput(
        node, back.node, back.includeMarker, std::move(visibleColumns));
  }

  // kLeft+count>=1: per-outer LIMIT via Window+Filter. Tags input with
  // a per-outer `rn`, decorrelates `Apply(taggedInput, body, kLeft)`,
  // then keeps the first `count` body rows per `rn`. When the outer
  // Apply has enforceSingleRow=true, EnforceDistinct on `rn` asserts
  // <=1 row per outer.
  //
  // If `body` is a Sort, its ORDER BY is lifted into the row_number
  // window's OVER clause so the per-outer LIMIT picks the
  // sort-deterministic first `count` rows per partition.
  NodeCP limitPeelLeftWindowed(
      ApplyCP node,
      NodeCP input,
      LimitCP limitBody,
      int64_t count,
      ExprVector accumulatedFilter) {
    ColumnCP rowNumberPartition = makeIdColumn();
    NodeCP taggedInput =
        builder().make<AssignUniqueId>({input, rowNumberPartition});

    // Translating `SELECT x ... ORDER BY y` materializes y for the Sort and
    // prunes it above, so the Sort sits under Projects that only drop columns.
    NodeCP beneathLimit = limitBody->input();
    while (const Project* project = asPassThroughProject(beneathLimit)) {
      beneathLimit = project->input();
    }

    auto order = takeSortOrder(beneathLimit);
    VELOX_NYI_CHECK(
        order.has_value(),
        "Decorrelate Limit peel: a Sort under {} does not reach the "
        "window's ordering",
        beneathLimit->nodeType());
    // Where there was no Sort the Projects descended through above still
    // belong to the body.
    NodeCP newBody =
        order->orderKeys.empty() ? limitBody->input() : order->body;
    ExprVector windowOrderKeys = std::move(order->orderKeys);
    OrderTypeVector windowOrderTypes = std::move(order->orderTypes);
    ColumnCP innerIncludeMarker = makeIncludeColumn();

    ApplyColumns innerColumns = applyColumns(
        taggedInput,
        newBody,
        velox::core::JoinType::kLeft,
        /*markColumn=*/nullptr,
        innerIncludeMarker);

    ColumnVector innerCorrelations =
        recomputeCorrelations(newBody, taggedInput->outputColumns());

    NodeCP innerApply = builder().make<Apply>({
        taggedInput,
        newBody,
        std::move(innerCorrelations),
        velox::core::JoinType::kLeft,
        std::move(accumulatedFilter),
        /*enforceSingleRow=*/false,
        /*markColumn=*/nullptr,
        /*inLhs=*/nullptr,
        /*inBodyKey=*/nullptr,
        innerIncludeMarker,
        innerColumns.outputs,
        innerColumns.sources,
    });
    NodeCP decorrelatedInner = rewrite(innerApply);

    ColumnCP rowNumberColumn = makeIdColumn("__limit_rn");
    NodeCP windowed = addRowNumberWindow(
        decorrelatedInner,
        ExprVector{rowNumberPartition},
        rowNumberColumn,
        std::move(windowOrderKeys),
        std::move(windowOrderTypes));

    const Literal* countLiteral =
        builder().makeLiteral(velox::Variant(count), toType(velox::BIGINT()));
    NodeCP filtered = builder().make<Filter>({
        windowed,
        ExprVector{
            exprFactory_.makeLessThanOrEqual(rowNumberColumn, countLiteral)},
    });

    // Trivially holds for count=1; for count>=2 the EnforceDistinct
    // fires when an outer has >1 matches.
    NodeCP enforced = node->enforceSingleRow()
        ? enforceScalarSingleRow(filtered, rowNumberPartition)
        : filtered;

    // Outer Apply's includeMarker is sourced from the inner Apply's
    // includeMarker so per-outer LIMIT preserves the real-vs-pad signal.
    ExprVector visibleColumns;
    appendAll(visibleColumns, node->sourceColumns());
    visibleColumns = exprFactory_.substitute(
        visibleColumns, innerColumns.sources, innerColumns.outputExpressions);
    return projectApplyOutput(
        node, enforced, innerIncludeMarker, std::move(visibleColumns));
  }

  // A `row_number()` window function over the default running frame.
  Window::Function rowNumberWindowFunction() {
    return Window::Function{
        exprFactory_.makeRowNumber(),
        Frame::toCurrentRow(),
        /*ignoreNulls=*/false};
  }

  // `bool_or(source)` over the whole partition, reading true when any row of
  // the partition has it.
  Window::Function boolOrWindowFunction(ColumnCP source) {
    const auto& boolOrName = queryCtx()->functionRegistry().boolOr();
    VELOX_USER_CHECK(
        boolOrName.has_value(),
        "Decorrelate requires bool_or registered via "
        "FunctionRegistry::registerBoolOr");

    // bool_or yields a BOOLEAN (two distinct values).
    ExprCP call = builder().makeCall(
        toName(*boolOrName),
        Value(toType(velox::BOOLEAN()), /*cardinality=*/2),
        ExprVector{source},
        source->functions() | FunctionSet::kNonDeterministic |
            FunctionSet::kNonDefaultNullBehavior);
    return Window::Function{
        call, Frame::wholePartition(), /*ignoreNulls=*/false};
  }

  // Returns 'expression' where 'marker' is true and NULL elsewhere: the value
  // a kLeft Apply publishes for an outer whose body produced no row.
  ExprCP nullUnless(ExprCP marker, ExprCP expression) {
    return exprFactory_.makeIf(
        marker, expression, builder().makeNull(expression->value().type));
  }

  // Shapes 'child' to the outer Apply's output columns, writing 'marker' where
  // the includeMarker goes and passing every other column through.
  NodeCP projectApplyOutput(
      ApplyCP node,
      NodeCP child,
      ExprCP marker,
      ExprVector visibleColumns) {
    VELOX_CHECK_EQ(visibleColumns.size(), node->outputColumns().size());
    ExprVector finalExprs;
    finalExprs.reserve(node->outputColumns().size());
    for (size_t i = 0; i < node->outputColumns().size(); ++i) {
      ColumnCP outputColumn = node->outputColumns()[i];
      finalExprs.push_back(
          outputColumn == node->includeMarker() ? marker : visibleColumns[i]);
    }
    return builder().make<Project>(
        {child, std::move(finalExprs), node->outputColumns()});
  }

  // Wraps 'input' in a Window that emits `row_number() OVER
  // (PARTITION BY partitionKeys [ORDER BY orderKeys])` into
  // 'rowNumberColumn'. Empty 'orderKeys' yields an unordered
  // row_number assignment.
  NodeCP addRowNumberWindow(
      NodeCP input,
      ExprVector partitionKeys,
      ColumnCP rowNumberColumn,
      ExprVector orderKeys,
      OrderTypeVector orderTypes) {
    Window::Functions functions;
    functions.push_back(rowNumberWindowFunction());

    ColumnVector outputs;
    outputs.reserve(input->outputColumns().size() + 1);
    appendAll(outputs, input->outputColumns());
    outputs.push_back(rowNumberColumn);

    return nodeSimplifier_.materialize(nodeSimplifier_.make(
        Window::Key{
            input,
            std::move(functions),
            std::move(partitionKeys),
            std::move(orderKeys),
            std::move(orderTypes),
            std::move(outputs),
        },
        {input, {}}));
  }

  // What a lift leaves behind.
  struct LiftedJoinFilter {
    // The Join with the lifted conjuncts removed from its sides.
    NodeCP body;
    // The lifted conjuncts, to be applied above the Join.
    ExprVector predicates;
  };

  // A correlated predicate the body Join keeps on a preserved side filters
  // that side's rows, so it selects the same rows above the Join. Lifting it
  // there can leave the body uncorrelated, which the driver then hands to the
  // terminus without peeling the Join at all. A predicate on a null-supplying
  // side decides which rows pad and does not lift.
  std::optional<LiftedJoinFilter> liftCorrelationAboveJoin(
      JoinCP join,
      const ColumnVector& outerColumns) {
    // A conjunct only lifts if it still resolves above the Join, which keeps
    // only the columns its output names.
    PlanObjectSet visibleAbove =
        PlanObjectSet::fromObjects(join->outputColumns());
    visibleAbove.unionSet(PlanObjectSet::fromObjects(outerColumns));

    ExprVector lifted;
    auto liftFrom = [&](NodeCP side) {
      if (!side->is(NodeType::kFilter)) {
        return side;
      }
      const Filter* filter = side->as<Filter>();
      ExprVector correlated;
      ExprVector kept;
      for (ExprCP conjunct : filter->predicates()) {
        const bool lifts = conjunct->columns().containsAny(outerColumns) &&
            conjunct->columns().isSubset(visibleAbove);
        (lifts ? correlated : kept).push_back(conjunct);
      }
      if (correlated.empty()) {
        return side;
      }
      appendAll(lifted, correlated);
      return kept.empty()
          ? filter->input()
          : builder().make<Filter>({filter->input(), std::move(kept)});
    };

    const bool leftIsPreserved =
        join->isInner() || join->isLeft() || join->isLeftSemiProject();
    NodeCP left = leftIsPreserved ? liftFrom(join->left()) : join->left();
    NodeCP right = join->isInner() ? liftFrom(join->right()) : join->right();

    if (lifted.empty()) {
      return std::nullopt;
    }

    // Lifting is predicate pushdown in reverse, so it only pays when it
    // leaves nothing correlated behind: the body then needs no peel at all.
    // A body still correlated elsewhere keeps its filter where it is.
    if (!recomputeCorrelations(left, outerColumns).empty() ||
        !recomputeCorrelations(right, outerColumns).empty()) {
      return std::nullopt;
    }

    return LiftedJoinFilter{
        builder().make<Join>({
            left,
            right,
            join->joinType(),
            join->leftKeys(),
            join->rightKeys(),
            join->filter(),
            join->nullAware(),
            join->nullAsValue(),
            join->outputColumns(),
            join->sourceColumns(),
        }),
        std::move(lifted)};
  }

  // Peels a Join body operator. Serializes `Apply(L, Join(A, B, ...))`
  // into a chain `Apply(Apply(L, A), B)`. Most kind / correlation
  // combinations dispatched out to helpers; kFull and several mixed
  // cases are NYI loud pending further design.
  NodeCP joinPeel(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    JoinCP joinBody = body->as<Join>();

    ExprVector joinPredicate = flattenJoinPredicate(joinBody);

    VELOX_NYI_CHECK(
        !joinBody->isFull(),
        "Decorrelate: Apply over kFull Join in body is not yet "
        "supported (tree-only execution can't preserve both sides' "
        "unmatched rows without DAG support)");

    if (node->isLeft()) {
      return joinPeelLeft(
          node,
          input,
          joinBody,
          std::move(joinPredicate),
          std::move(accumulatedFilter));
    }

    if (node->isLeftSemiProject()) {
      return joinPeelSemi(
          node,
          input,
          joinBody,
          std::move(joinPredicate),
          std::move(accumulatedFilter));
    }

    VELOX_NYI_CHECK(
        !node->isInner(),
        "Decorrelate: INNER LATERAL over a Join body is not yet supported");

    VELOX_FAIL(
        "Decorrelate joinPeel: unexpected outer Apply kind {}", node->kind());
  }

  // Flattens Join's split form (equi-pairs as `eq(leftKeys[i],
  // rightKeys[i])` plus `filter`) into a single conjunct vector.
  ExprVector flattenJoinPredicate(JoinCP joinBody) {
    ExprVector conjuncts;
    conjuncts.reserve(joinBody->leftKeys().size() + joinBody->filter().size());
    for (size_t i = 0; i < joinBody->leftKeys().size(); ++i) {
      conjuncts.push_back(exprFactory_.makeEq(
          joinBody->leftKeys()[i], joinBody->rightKeys()[i]));
    }
    appendAll(conjuncts, joinBody->filter());
    return conjuncts;
  }

  // Outer Apply is kLeft (scalar). Supports a kLeftSemiProject body and a
  // kLeft or kInner body, with or without a predicate. The remaining kinds
  // NYI loud.
  NodeCP joinPeelLeft(
      ApplyCP node,
      NodeCP input,
      JoinCP joinBody,
      ExprVector joinPredicate,
      ExprVector accumulatedFilter) {
    if (joinBody->joinType() == velox::core::JoinType::kLeftSemiProject) {
      return joinPeelLeftSemiProject(
          node, input, joinBody, std::move(accumulatedFilter));
    }

    VELOX_NYI_CHECK(
        joinBody->isInner() || joinBody->isLeft(),
        "Decorrelate joinPeel: outer kLeft over this body Join kind is not "
        "yet implemented: {}",
        joinBody->joinTypeName());

    if (joinBody->isInner()) {
      // A row the join predicate rejects is not a body row, and neither is
      // one the accumulated filter rejects, so both ride on applyB and the
      // collapse drops what they reject.
      ExprVector applyBFilter = std::move(joinPredicate);
      appendAll(applyBFilter, accumulatedFilter);
      return joinPeelLeftInner(node, input, joinBody, std::move(applyBFilter));
    }

    return joinPeelLeftOuter(
        node,
        input,
        joinBody,
        std::move(joinPredicate),
        std::move(accumulatedFilter));
  }

  // Outer kLeft over a body kLeft Join. A row the join predicate rejects is
  // still a body row, the left side preserved with NULL right columns, so
  // only the predicate rides on applyB. A row the accumulated filter rejects
  // is not a body row, so the filter decides which rows the per-rn
  // pad-collapse keeps, and an outer left with none keeps one pad.
  NodeCP joinPeelLeftOuter(
      ApplyCP node,
      NodeCP input,
      JoinCP joinBody,
      ExprVector joinPredicate,
      ExprVector accumulatedFilter) {
    NodeCP leftSide = joinBody->left();
    NodeCP rightSide = joinBody->right();
    ColumnCP rowId = makeIdColumn();
    NodeCP taggedInput = tagOuterRows(input, rowId);

    // The accumulated filter can cut a multi-row body down to one, so the
    // scalar bound is checked once after the collapse, not per leg.
    ColumnCP markA = makeIncludeColumn();
    NodeCP applyA = makeLeftLeg(
        taggedInput,
        leftSide,
        /*filter=*/ExprVector{},
        /*enforceSingleRow=*/false,
        markA);
    ExprVector applyAOutputs;
    appendAll(applyAOutputs, applyA->outputColumns());
    joinPredicate = exprFactory_.substitute(
        joinPredicate, applyA->as<Apply>()->sourceColumns(), applyAOutputs);

    NodeCP applyB = makeLeftLeg(
        applyA,
        rightSide,
        std::move(joinPredicate),
        /*enforceSingleRow=*/false,
        makeIncludeColumn());

    ExprVector visibleColumns;
    appendAll(visibleColumns, node->sourceColumns());
    ExprVector joinSources;
    appendAll(joinSources, joinBody->sourceColumns());
    visibleColumns = exprFactory_.substitute(
        visibleColumns, joinBody->outputColumns(), joinSources);
    visibleColumns = exprFactory_.substitute(
        visibleColumns, applyA->as<Apply>()->sourceColumns(), applyAOutputs);
    ExprVector applyBOutputs;
    appendAll(applyBOutputs, applyB->outputColumns());
    visibleColumns = exprFactory_.substitute(
        visibleColumns, applyB->as<Apply>()->sourceColumns(), applyBOutputs);

    NodeCP chain = rewrite(applyB);

    ExprCP matched = accumulatedFilter.empty()
        ? markA
        : exprFactory_.makeAnd(markA, exprFactory_.andAll(accumulatedFilter));
    matched =
        exprFactory_.substitute(matched, node->sourceColumns(), visibleColumns);
    return collapsePadRows(
        node, input, chain, rowId, matched, std::move(visibleColumns));
  }

  // Outer kLeft over a body kLeftSemiProject: the body emits A's rows plus a
  // mark saying whether any B row matched. applyA carries the outer scalar
  // Apply's kLeft pad semantics over A, and applyB tests B for existence and
  // writes the body's own mark.
  //
  // A filter reading that mark selects among body rows, and an outer whose
  // every body row it rejects must still emit one NULL-padded row.
  NodeCP joinPeelLeftSemiProject(
      ApplyCP node,
      NodeCP input,
      JoinCP joinBody,
      ExprVector accumulatedFilter) {
    NodeCP leftSide = joinBody->left();
    NodeCP rightSide = joinBody->right();
    ColumnCP mark = joinBody->markColumn();
    VELOX_CHECK_NOT_NULL(mark);

    ExprVector markFilter;
    ExprVector rowFilter;
    for (ExprCP conjunct : accumulatedFilter) {
      if (conjunct->columns().contains(mark)) {
        markFilter.push_back(conjunct);
      } else {
        rowFilter.push_back(conjunct);
      }
    }

    // A null-aware body carries the IN equality as its single equi-pair, and
    // applyB must keep the two sides apart to stay null-aware.
    ExprCP inLhs = nullptr;
    ExprCP inBodyKey = nullptr;
    ExprVector applyBFilter;
    if (joinBody->nullAware()) {
      // A body whose IN key reads outer columns carries the equality in its
      // filter instead, leaving nothing to hand applyB as the null-aware pair.
      VELOX_NYI_CHECK_EQ(
          joinBody->leftKeys().size(),
          1,
          "Decorrelate joinPeel: outer kLeft over a null-aware "
          "kLeftSemiProject Join without a single equi-pair is not yet "
          "implemented");
      inLhs = joinBody->leftKeys()[0];
      inBodyKey = joinBody->rightKeys()[0];
      appendAll(applyBFilter, joinBody->filter());
    } else {
      applyBFilter = flattenJoinPredicate(joinBody);
    }

    // Collapsing keeps the rows the mark filter accepts and one pad row per
    // outer that has none, which needs a per-outer id and defers the
    // cardinality assertion until after the collapse.
    const bool collapse = !markFilter.empty();
    ColumnCP rowId = collapse ? makeIdColumn() : nullptr;
    NodeCP chainInput = collapse ? tagOuterRows(input, rowId) : input;

    ColumnCP applyAIncludeMarker = makeIncludeColumn();
    NodeCP applyA = makeLeftLeg(
        chainInput,
        leftSide,
        std::move(rowFilter),
        collapse ? false : node->enforceSingleRow(),
        applyAIncludeMarker);
    ExprVector applyAOutputs;
    appendAll(applyAOutputs, applyA->outputColumns());
    applyBFilter = exprFactory_.substitute(
        applyBFilter, applyA->as<Apply>()->sourceColumns(), applyAOutputs);
    inLhs = substituteOrNull(
        exprFactory_,
        inLhs,
        applyA->as<Apply>()->sourceColumns(),
        applyAOutputs);

    // Semi projection is one row in, one row out, so A's rows are neither
    // multiplied nor dropped by the existence test.
    NodeCP applyB = makeSemiLeg(
        applyA, rightSide, std::move(applyBFilter), mark, inLhs, inBodyKey);

    ExprVector visibleColumns;
    appendAll(visibleColumns, node->sourceColumns());
    ExprVector joinSources;
    appendAll(joinSources, joinBody->sourceColumns());
    visibleColumns = exprFactory_.substitute(
        visibleColumns, joinBody->outputColumns(), joinSources);
    visibleColumns = exprFactory_.substitute(
        visibleColumns, applyA->as<Apply>()->sourceColumns(), applyAOutputs);
    ExprVector applyBOutputs;
    appendAll(applyBOutputs, applyB->outputColumns());
    visibleColumns = exprFactory_.substitute(
        visibleColumns, applyB->as<Apply>()->sourceColumns(), applyBOutputs);

    NodeCP chain = rewrite(applyB);

    if (!collapse) {
      // Without a mark filter the mark is a value on an A row rather than a
      // reason to keep or drop it, so applyA's marker alone gates inclusion.
      // applyB writes a mark on applyA's pad row too, and the scalar must read
      // it as NULL there.
      visibleColumns = exprFactory_.substitute(
          visibleColumns,
          ColumnVector{mark},
          ExprVector{nullUnless(applyAIncludeMarker, mark)});
      return projectApplyOutput(
          node, chain, applyAIncludeMarker, std::move(visibleColumns));
    }

    // A body row counts when A matched and the mark filter accepts it.
    ExprCP matchedExpr = markFilter.empty()
        ? applyAIncludeMarker
        : exprFactory_.makeAnd(
              applyAIncludeMarker, exprFactory_.andAll(markFilter));
    matchedExpr = exprFactory_.substitute(
        matchedExpr, node->sourceColumns(), visibleColumns);
    return collapsePadRows(
        node, input, chain, rowId, matchedExpr, std::move(visibleColumns));
  }

  // Outer kLeft over a body kInner Join. The leg cascade uses kLeft legs
  // so outers and left rows survive, but that over-produces pad rows: from
  // an empty side, and from a row applyB's filter rejects. Restore
  // `outer LEFT JOIN (A JOIN B)` semantics with a per-rn pad-collapse:
  // keep every real (a, b) row and, for an outer with no match, keep
  // exactly one pad row. See
  // Decorrelate-join-rules.md §"INNER pad-row drop".
  NodeCP joinPeelLeftInner(
      ApplyCP node,
      NodeCP input,
      JoinCP joinBody,
      ExprVector applyBFilter) {
    NodeCP leftSide = joinBody->left();
    NodeCP rightSide = joinBody->right();
    ColumnCP rowId = makeIdColumn();
    NodeCP taggedInput = tagOuterRows(input, rowId);

    // Legs never enforce single row: an empty side makes the cross join
    // empty (a valid 0-row scalar), which a per-leg check would misread
    // as the other side's rows. ESR is applied once after the collapse.
    ColumnCP markA = makeIncludeColumn();
    NodeCP applyA = makeLeftLeg(
        taggedInput,
        leftSide,
        /*filter=*/ExprVector{},
        /*enforceSingleRow=*/false,
        markA);
    ExprVector applyAOutputs;
    appendAll(applyAOutputs, applyA->outputColumns());
    applyBFilter = exprFactory_.substitute(
        applyBFilter, applyA->as<Apply>()->sourceColumns(), applyAOutputs);

    ColumnCP markB = makeIncludeColumn();
    NodeCP applyB = makeLeftLeg(
        applyA,
        rightSide,
        std::move(applyBFilter),
        /*enforceSingleRow=*/false,
        markB);

    ExprVector visibleColumns;
    appendAll(visibleColumns, node->sourceColumns());
    ExprVector joinSources;
    appendAll(joinSources, joinBody->sourceColumns());
    visibleColumns = exprFactory_.substitute(
        visibleColumns, joinBody->outputColumns(), joinSources);
    visibleColumns = exprFactory_.substitute(
        visibleColumns, applyA->as<Apply>()->sourceColumns(), applyAOutputs);
    ExprVector applyBOutputs;
    appendAll(applyBOutputs, applyB->outputColumns());
    visibleColumns = exprFactory_.substitute(
        visibleColumns, applyB->as<Apply>()->sourceColumns(), applyBOutputs);

    NodeCP chain = rewrite(applyB);

    // A real body row requires both sides to match.
    return collapsePadRows(
        node,
        input,
        chain,
        rowId,
        exprFactory_.makeAnd(markA, markB),
        std::move(visibleColumns));
  }

  // Reduces 'chain' to the outer Apply's contract: every row 'matchedExpr'
  // accepts survives, and an outer with no such row keeps exactly one
  // NULL-padded row. 'rowId', unique per row of 'input', identifies the outer
  // a row belongs to.
  NodeCP collapsePadRows(
      ApplyCP node,
      NodeCP input,
      NodeCP chain,
      ColumnCP rowId,
      ExprCP matchedExpr,
      ExprVector visibleColumns) {
    VELOX_CHECK_EQ(visibleColumns.size(), node->outputColumns().size());
    PerOuterMatch perOuter = markPerOuter(chain, rowId, matchedExpr);
    ColumnCP matched = perOuter.matched;

    // Keep real rows; for a match-less outer keep only its first row (a
    // pad) and drop the duplicate pads.
    ExprCP keep = exprFactory_.makeOr(
        matched,
        exprFactory_.makeAnd(
            exprFactory_.makeNot(perOuter.anyMatch),
            isFirstRowOfOuter(perOuter.padOrdinal)));
    NodeCP filtered = builder().make<Filter>({perOuter.node, ExprVector{keep}});

    NodeCP enforced = node->enforceSingleRow()
        ? enforceScalarSingleRow(filtered, rowId)
        : filtered;

    // The kept pad row carries real body values, so body columns must be
    // NULLed when this outer had no match; otherwise the scalar would leak
    // the pad's value. Outer columns are valid on a pad and pass through;
    // the matched marker becomes the outer includeMarker. rowId, leg
    // markers, and window columns drop here.
    PlanObjectSet outerColumns =
        PlanObjectSet::fromObjects(input->outputColumns());
    ExprVector finalExprs;
    finalExprs.reserve(node->outputColumns().size());
    for (size_t i = 0; i < node->outputColumns().size(); ++i) {
      ColumnCP outputColumn = node->outputColumns()[i];
      if (outputColumn == node->includeMarker()) {
        finalExprs.push_back(matched);
      } else {
        ExprCP visibleColumn = visibleColumns[i];
        if (outerColumns.contains(node->sourceColumns()[i])) {
          finalExprs.push_back(visibleColumn);
        } else {
          finalExprs.push_back(nullUnless(matched, visibleColumn));
        }
      }
    }
    return builder().make<Project>({
        enforced,
        std::move(finalExprs),
        node->outputColumns(),
    });
  }

  // Tags each 'input' row with a fresh id, so a later window can group a
  // chain's rows by the outer they came from.
  NodeCP tagOuterRows(NodeCP input, ColumnCP rowId) {
    return builder().make<AssignUniqueId>({input, rowId});
  }

  // A fresh BOOLEAN column for a kLeftSemiProject leg's mark. Each leg of a
  // chain names its own, so a plan dump tells them apart.
  static ColumnCP makeMarkColumn(std::string_view name) {
    return Column::createBoolean(name);
  }

  // A kLeft Apply leg over 'body': every 'input' row survives, padded when
  // the body has no row for it. A null 'marker' creates a private marker that
  // remains available while the Apply is decorrelated.
  NodeCP makeLeftLeg(
      NodeCP input,
      NodeCP body,
      ExprVector filter,
      bool enforceSingleRow,
      ColumnCP marker) {
    ColumnCP includeMarker = marker ? marker : makeIncludeColumn();
    ApplyColumns columns = applyColumns(
        input,
        body,
        velox::core::JoinType::kLeft,
        /*markColumn=*/nullptr,
        includeMarker);

    return builder().make<Apply>({
        input,
        body,
        recomputeCorrelations(body, input->outputColumns()),
        velox::core::JoinType::kLeft,
        std::move(filter),
        enforceSingleRow,
        /*markColumn=*/nullptr,
        /*inLhs=*/nullptr,
        /*inBodyKey=*/nullptr,
        includeMarker,
        std::move(columns.outputs),
        std::move(columns.sources),
    });
  }

  // A kLeftSemiProject Apply leg over 'body': one row out per 'input' row,
  // with 'mark' saying whether 'body' had a row the filter accepts. 'inLhs'
  // and 'inBodyKey' carry an IN equality, which makes the leg null-aware.
  NodeCP makeSemiLeg(
      NodeCP input,
      NodeCP body,
      ExprVector filter,
      ColumnCP mark,
      ExprCP inLhs,
      ExprCP inBodyKey) {
    ColumnVector outputs;
    outputs.reserve(input->outputColumns().size() + 1);
    appendAll(outputs, input->outputColumns());
    outputs.push_back(mark);

    return builder().make<Apply>({
        input,
        body,
        recomputeCorrelations(body, input->outputColumns()),
        velox::core::JoinType::kLeftSemiProject,
        std::move(filter),
        /*enforceSingleRow=*/false,
        mark,
        inLhs,
        inBodyKey,
        /*includeMarker=*/nullptr,
        std::move(outputs),
    });
  }

  // A chain's rows seen per outer: 'matched' says whether the row counts,
  // 'anyMatch' whether any row of the same outer does, and 'padOrdinal'
  // numbers an outer's rows so exactly one can be singled out.
  struct PerOuterMatch {
    NodeCP node;
    ColumnCP matched;
    ColumnCP anyMatch;
    ColumnCP padOrdinal;
  };

  // Leg markers read `true` on a match and NULL on a pad, so 'matchedExpr'
  // folds to a clean boolean before the window: `bool_or` over all-NULL
  // markers would yield NULL rather than false.
  PerOuterMatch markPerOuter(NodeCP chain, ColumnCP rowId, ExprCP matchedExpr) {
    ColumnCP matched = makeIncludeColumn();
    NodeCP marked = appendColumn(
        chain,
        matched,
        exprFactory_.makeCoalesce(matchedExpr, builder().makeBoolean(false)));

    ColumnCP anyMatch = Column::createBoolean("__any_match");
    ColumnCP padOrdinal = makeIdColumn("__pad_rn");
    return {
        addPadCollapseWindow(marked, rowId, matched, anyMatch, padOrdinal),
        matched,
        anyMatch,
        padOrdinal};
  }

  // Groups rows by outer id while preserving the outer columns.
  NodeCP aggregatePerOuter(
      ApplyCP node,
      NodeCP rows,
      ColumnCP rowId,
      AggregateCallVector aggregates,
      const ColumnVector& aggregateOutputs) {
    VELOX_CHECK_EQ(aggregates.size(), aggregateOutputs.size());

    PlanObjectSet rowColumns =
        PlanObjectSet::fromObjects(rows->outputColumns());
    ColumnVector outerColumns;
    for (ColumnCP outputColumn : node->outputColumns()) {
      if (outputColumn == node->markColumn()) {
        continue;
      }
      VELOX_CHECK(
          rowColumns.contains(outputColumn),
          "kLeftSemiProject Apply must output only outer columns and its mark");
      aggregates.push_back(makeArbitrary(outputColumn));
      outerColumns.push_back(outputColumn);
    }

    ColumnVector outputs;
    outputs.reserve(1 + aggregateOutputs.size() + outerColumns.size());
    outputs.push_back(rowId);
    appendAll(outputs, aggregateOutputs);
    appendAll(outputs, outerColumns);
    return builder().make<Aggregation>(
        {.input = rows,
         .groupingKeys = ExprVector{rowId},
         .aggregates = std::move(aggregates),
         .outputColumns = std::move(outputs),
         .step = AggregateStep::kSingle,
         .groupId = nullptr,
         .globalGroupingSets = {}});
  }

  // Projects the outer Apply's schema with `mark` in its mark column.
  NodeCP projectApplyMark(ApplyCP node, NodeCP input, ExprCP mark) {
    ExprVector finalExprs;
    finalExprs.reserve(node->outputColumns().size());
    for (size_t i = 0; i < node->outputColumns().size(); ++i) {
      ColumnCP outputColumn = node->outputColumns()[i];
      if (outputColumn == node->markColumn()) {
        finalExprs.push_back(mark);
      } else {
        finalExprs.push_back(outputColumn);
      }
    }
    return builder().make<Project>({
        input,
        std::move(finalExprs),
        node->outputColumns(),
    });
  }

  // Reduces rows to one row per outer and writes whether any input row
  // satisfied `matchedExpr` into the outer Apply's mark column.
  NodeCP collapseToSemiMark(
      ApplyCP node,
      NodeCP rows,
      ColumnCP rowId,
      ExprCP matchedExpr) {
    ColumnCP matched = makeIncludeColumn();
    NodeCP marked = appendColumn(
        rows,
        matched,
        exprFactory_.makeCoalesce(matchedExpr, builder().makeBoolean(false)));

    AggregateRecovery recovery(builder(), exprFactory_);
    ColumnCP anyMatch = Column::createBoolean("__any_match");
    NodeCP collapsed = aggregatePerOuter(
        node,
        marked,
        rowId,
        AggregateCallVector{recovery.makeBoolOr(matched)},
        ColumnVector{anyMatch});
    return projectApplyMark(node, collapsed, anyMatch);
  }

  // Reduces row-level IN results to one three-valued mark per outer row. A
  // qualified true comparison makes the result true. Otherwise, a qualified
  // unknown comparison makes it NULL, and no qualifying comparison makes it
  // false, including the synthetic row for an empty body.
  NodeCP collapseToInMark(
      ApplyCP node,
      NodeCP rows,
      ColumnCP rowId,
      ExprCP qualifies,
      ExprCP comparison) {
    const Literal* falseLiteral = builder().makeBoolean(false);
    // A row that does not qualify compares FALSE. The comparison is computed
    // once, and only for qualifying rows.
    ColumnCP comparisonRow = Column::createBoolean("__in_comparison");
    NodeCP compared = appendColumns(
        rows,
        ColumnVector{comparisonRow},
        ExprVector{exprFactory_.makeIf(qualifies, comparison, falseLiteral)});
    ColumnCP matchRow = Column::createBoolean("__in_match");
    ColumnCP unknownRow = Column::createBoolean("__in_unknown");
    compared = appendColumns(
        compared,
        ColumnVector{matchRow, unknownRow},
        ExprVector{
            exprFactory_.makeCoalesce(comparisonRow, falseLiteral),
            exprFactory_.makeIsNull(comparisonRow)});

    ColumnCP anyMatch = Column::createBoolean("__any_match");
    ColumnCP anyUnknown = Column::createBoolean("__any_unknown");
    AggregateRecovery recovery(builder(), exprFactory_);
    NodeCP collapsed = aggregatePerOuter(
        node,
        compared,
        rowId,
        AggregateCallVector{
            recovery.makeBoolOr(matchRow), recovery.makeBoolOr(unknownRow)},
        ColumnVector{anyMatch, anyUnknown});

    ExprCP mark = exprFactory_.makeSwitch(
        {{anyMatch, builder().makeBoolean(true)},
         {anyUnknown, builder().makeNull(toType(velox::BOOLEAN()))}},
        falseLiteral);
    return projectApplyMark(node, collapsed, mark);
  }

  // Holds the state needed to evaluate the right side of a join body.
  struct SemiJoinChainHead {
    // The kLeft Apply over the body's left input.
    NodeCP leftApply;
    // Groups all chain rows that came from the same outer row.
    ColumnCP outerRowId;
    // Distinguishes real left-input rows from padding.
    ColumnCP leftIncludeMarker;
  };

  // Groups join-chain filters by the latest leg needed to evaluate them.
  struct JoinChainFilterSplit {
    // Conjuncts that read only outer and left-side columns.
    ExprVector leftAndOuter;
    // Conjuncts that read a right-side output or semi-project mark.
    ExprVector rightDependent;
  };

  // Separates conjuncts that can ride on the left leg from those that require
  // the right leg.
  JoinChainFilterSplit splitJoinChainFilters(
      const ExprVector& filter,
      JoinCP joinBody) {
    PlanObjectSet rightColumns =
        PlanObjectSet::fromObjects(joinBody->right()->outputColumns());
    if (joinBody->isLeftSemiProject()) {
      ColumnCP bodyMark = joinBody->markColumn();
      VELOX_CHECK_NOT_NULL(bodyMark);
      rightColumns.add(bodyMark);
    }

    JoinChainFilterSplit split;
    for (ExprCP conjunct : filter) {
      if (conjunct->columns().hasIntersection(rightColumns)) {
        split.rightDependent.push_back(conjunct);
      } else {
        split.leftAndOuter.push_back(conjunct);
      }
    }
    return split;
  }

  // Starts a semi-project join chain while retaining outers with no left row.
  SemiJoinChainHead
  makeSemiJoinChainHead(NodeCP input, NodeCP leftSide, ExprVector leftFilter) {
    ColumnCP outerRowId = makeIdColumn();
    NodeCP taggedInput = tagOuterRows(input, outerRowId);
    ColumnCP leftIncludeMarker = makeIncludeColumn();
    return {
        makeLeftLeg(
            taggedInput,
            leftSide,
            std::move(leftFilter),
            /*enforceSingleRow=*/false,
            leftIncludeMarker),
        outerRowId,
        leftIncludeMarker,
    };
  }

  // Reads `padOrdinal = 1`, which picks one row of each outer.
  ExprCP isFirstRowOfOuter(ColumnCP padOrdinal) {
    return exprFactory_.makeEq(
        padOrdinal,
        builder().makeLiteral(
            velox::Variant(static_cast<int64_t>(1)), toType(velox::BIGINT())));
  }

  // Returns a Project that passes `input`'s columns through unchanged
  // and appends `columns`, computed as the matching entry of `newExprs`.
  NodeCP appendColumns(
      NodeCP input,
      const ColumnVector& columns,
      const ExprVector& newExprs) {
    VELOX_CHECK_EQ(columns.size(), newExprs.size());
    const auto& inputColumns = input->outputColumns();

    ExprVector exprs;
    ColumnVector outputs;
    exprs.reserve(inputColumns.size() + columns.size());
    outputs.reserve(inputColumns.size() + columns.size());
    appendAll(exprs, inputColumns);
    appendAll(outputs, inputColumns);
    appendAll(exprs, newExprs);
    appendAll(outputs, columns);
    return builder().make<Project>(
        {input, std::move(exprs), std::move(outputs)});
  }

  NodeCP appendColumn(NodeCP input, ColumnCP column, ExprCP expr) {
    return appendColumns(input, ColumnVector{column}, ExprVector{expr});
  }

  // Window over PARTITION BY `partition` computing `anyMatch =
  // bool_or(marker)` across the whole partition and `padOrdinal =
  // row_number()` (running frame; used only to pick one pad row).
  NodeCP addPadCollapseWindow(
      NodeCP input,
      ColumnCP partition,
      ColumnCP marker,
      ColumnCP anyMatch,
      ColumnCP padOrdinal) {
    Window::Functions functions;
    functions.push_back(boolOrWindowFunction(marker));
    functions.push_back(rowNumberWindowFunction());

    ColumnVector outputs;
    outputs.reserve(input->outputColumns().size() + 2);
    appendAll(outputs, input->outputColumns());
    outputs.push_back(anyMatch);
    outputs.push_back(padOrdinal);

    return builder().make<Window>({
        input,
        std::move(functions),
        ExprVector{partition},
        /*orderKeys=*/{},
        /*orderTypes=*/{},
        std::move(outputs),
    });
  }

  // Outer Apply is kLeftSemiProject. Supports IN over a kInner body and EXISTS
  // over a kInner, kLeft, or non-null-aware kLeftSemiProject body. With
  // nothing pairing the two sides of an inner Join the EXISTS mark is markA
  // AND markB; otherwise it is a property of the pair. Other Join kinds NYI
  // loud.
  NodeCP joinPeelSemi(
      ApplyCP node,
      NodeCP input,
      JoinCP joinBody,
      ExprVector joinPredicate,
      ExprVector accumulatedFilter) {
    if (node->inLhs() != nullptr) {
      return joinPeelSemiIn(
          node, input, joinBody, std::move(joinPredicate), accumulatedFilter);
    }
    if (joinBody->isLeft() || joinBody->isLeftSemiProject()) {
      return joinPeelSemiWithGuaranteedLeftOutput(
          node,
          input,
          joinBody,
          std::move(joinPredicate),
          std::move(accumulatedFilter));
    }
    VELOX_NYI_CHECK(
        joinBody->isInner(),
        "Decorrelate joinPeel: outer kLeftSemiProject EXISTS requires a "
        "kInner, kLeft, or kLeftSemiProject body: joinType={}",
        joinBody->joinTypeName());

    // A predicate ties the two sides together, so existence is not the
    // conjunction of each side's own. Anything accumulated above the body join
    // counts: a single-side conjunct is pushed into its side before this pass,
    // so what remains here reads both. The chain below could not test it
    // anyway, its first leg being a semi join that forwards the outer's
    // columns but not the body side's.
    if (!joinPredicate.empty() || !accumulatedFilter.empty()) {
      return joinPeelSemiInnerWithPredicate(
          node,
          input,
          joinBody,
          std::move(joinPredicate),
          std::move(accumulatedFilter));
    }

    // Cross-join EXISTS: mark = (∃a) AND (∃b).
    NodeCP leftSide = joinBody->left();
    NodeCP rightSide = joinBody->right();

    ColumnCP markA = makeMarkColumn("_join_chain_markA");
    NodeCP applyA = makeSemiLeg(
        input,
        leftSide,
        /*filter=*/ExprVector{},
        markA,
        /*inLhs=*/nullptr,
        /*inBodyKey=*/nullptr);

    ColumnCP markB = makeMarkColumn("_join_chain_markB");
    NodeCP applyB = makeSemiLeg(
        applyA,
        rightSide,
        std::move(accumulatedFilter),
        markB,
        /*inLhs=*/nullptr,
        /*inBodyKey=*/nullptr);

    NodeCP decorrelatedChain = rewrite(applyB);

    // Final Project: markColumn = markA AND markB.
    ExprCP combinedMark = exprFactory_.makeAnd(markA, markB);
    ExprVector finalExprs;
    finalExprs.reserve(node->outputColumns().size());
    for (ColumnCP outputColumn : node->outputColumns()) {
      if (outputColumn == node->markColumn()) {
        finalExprs.push_back(combinedMark);
      } else {
        finalExprs.push_back(outputColumn);
      }
    }
    return builder().make<Project>({
        decorrelatedChain,
        std::move(finalExprs),
        node->outputColumns(),
    });
  }

  // Evaluates IN against the rows of an inner Join body, retaining one pad
  // row per outer so an empty body produces false.
  NodeCP joinPeelSemiIn(
      ApplyCP node,
      NodeCP input,
      JoinCP joinBody,
      ExprVector joinPredicate,
      const ExprVector& accumulatedFilter) {
    VELOX_NYI_CHECK(
        joinBody->isInner(),
        "Decorrelate joinPeel: outer kLeftSemiProject IN requires a "
        "kInner body: joinType={}",
        joinBody->joinTypeName());

    // applyB resolves the IN key against its body, the Join's right input. A
    // key reading anything else resolves on the input side, where the pair is
    // demoted to a filter and the leg loses the null-awareness the mark's
    // unknown case depends on.
    PlanObjectSet rightColumns =
        PlanObjectSet::fromObjects(joinBody->right()->outputColumns());
    VELOX_NYI_CHECK(
        rightColumns.containsColumns(node->inBodyKey()),
        "Decorrelate joinPeel: outer kLeftSemiProject IN over a Join body "
        "requires a body key reading only the Join's right input");

    JoinChainFilterSplit filterSplit =
        splitJoinChainFilters(accumulatedFilter, joinBody);
    SemiJoinChainHead chain = makeSemiJoinChainHead(
        input, joinBody->left(), std::move(filterSplit.leftAndOuter));
    ExprVector applyBFilter = std::move(joinPredicate);
    appendAll(applyBFilter, filterSplit.rightDependent);
    ApplyCP leftApply = chain.leftApply->as<Apply>();
    ExprVector leftApplyOutputs;
    appendAll(leftApplyOutputs, leftApply->outputColumns());
    applyBFilter = exprFactory_.substitute(
        applyBFilter, leftApply->sourceColumns(), leftApplyOutputs);

    ColumnCP inMark = makeMarkColumn("_join_chain_in");
    NodeCP applyB = makeSemiLeg(
        chain.leftApply,
        joinBody->right(),
        std::move(applyBFilter),
        inMark,
        node->inLhs(),
        node->inBodyKey());

    return collapseToInMark(
        node,
        rewrite(applyB),
        chain.outerRowId,
        chain.leftIncludeMarker,
        inMark);
  }

  // Handles a body that produces at least one output row for every left input
  // row. Keep an empty left side long enough to produce a false outer mark,
  // then reduce to one row per outer.
  NodeCP joinPeelSemiWithGuaranteedLeftOutput(
      ApplyCP node,
      NodeCP input,
      JoinCP joinBody,
      ExprVector joinPredicate,
      const ExprVector& accumulatedFilter) {
    JoinChainFilterSplit filterSplit =
        splitJoinChainFilters(accumulatedFilter, joinBody);
    SemiJoinChainHead chain = makeSemiJoinChainHead(
        input, joinBody->left(), std::move(filterSplit.leftAndOuter));

    ApplyCP leftApply = chain.leftApply->as<Apply>();
    ExprVector leftApplyOutputs;
    appendAll(leftApplyOutputs, leftApply->outputColumns());
    joinPredicate = exprFactory_.substitute(
        joinPredicate, leftApply->sourceColumns(), leftApplyOutputs);

    if (filterSplit.rightDependent.empty()) {
      // Both supported joins emit at least one row per left row. Their
      // predicate only chooses right-side matches or computes the body mark,
      // neither of which affects EXISTS when the remaining filters read only
      // outer and left columns.
      return collapseToSemiMark(
          node,
          rewrite(chain.leftApply),
          chain.outerRowId,
          chain.leftIncludeMarker);
    }

    NodeCP applyB;
    if (joinBody->isLeft()) {
      applyB = makeLeftLeg(
          chain.leftApply,
          joinBody->right(),
          std::move(joinPredicate),
          /*enforceSingleRow=*/false,
          /*marker=*/nullptr);
    } else {
      // A semi-project body emits one row for every left row and exposes its
      // match result through the body's mark.
      ColumnCP bodyMark = joinBody->markColumn();
      VELOX_CHECK_NOT_NULL(bodyMark);
      VELOX_NYI_CHECK(
          !joinBody->nullAware(),
          "Decorrelate joinPeel: outer kLeftSemiProject EXISTS over a "
          "null-aware kLeftSemiProject Join is not yet implemented");
      applyB = makeSemiLeg(
          chain.leftApply,
          joinBody->right(),
          std::move(joinPredicate),
          bodyMark,
          /*inLhs=*/nullptr,
          /*inBodyKey=*/nullptr);
    }

    // Evaluating the post-join filter in the mark keeps the pad row that
    // produces false when no body row qualifies.
    ExprVector applyBOutputs;
    appendAll(applyBOutputs, applyB->outputColumns());
    ExprVector rightDependent = exprFactory_.substitute(
        filterSplit.rightDependent,
        leftApply->sourceColumns(),
        leftApplyOutputs);
    rightDependent = exprFactory_.substitute(
        rightDependent, applyB->as<Apply>()->sourceColumns(), applyBOutputs);
    ExprCP matchedExpr = exprFactory_.makeAnd(
        chain.leftIncludeMarker, exprFactory_.andAll(rightDependent));

    return collapseToSemiMark(
        node, rewrite(applyB), chain.outerRowId, matchedExpr);
  }

  // Outer kLeftSemiProject EXISTS over a body kInner Join where some predicate
  // pairs the two sides, whether it came from the join itself or from a filter
  // above it. The mark asks whether the outer has any (a, b) pair the
  // predicate accepts, which a per-outer `bool_or` over the chain's rows
  // answers. The chain then collapses to the one row per outer the outer
  // Apply's contract calls for.
  NodeCP joinPeelSemiInnerWithPredicate(
      ApplyCP node,
      NodeCP input,
      JoinCP joinBody,
      ExprVector joinPredicate,
      const ExprVector& accumulatedFilter) {
    JoinChainFilterSplit filterSplit =
        splitJoinChainFilters(accumulatedFilter, joinBody);
    SemiJoinChainHead chain = makeSemiJoinChainHead(
        input, joinBody->left(), std::move(filterSplit.leftAndOuter));

    ExprVector applyBFilter = std::move(joinPredicate);
    appendAll(applyBFilter, filterSplit.rightDependent);
    ApplyCP leftApply = chain.leftApply->as<Apply>();
    ExprVector leftApplyOutputs;
    appendAll(leftApplyOutputs, leftApply->outputColumns());
    applyBFilter = exprFactory_.substitute(
        applyBFilter, leftApply->sourceColumns(), leftApplyOutputs);

    ColumnCP markB = makeMarkColumn("_join_chain_markB");
    NodeCP applyB = makeSemiLeg(
        chain.leftApply,
        joinBody->right(),
        std::move(applyBFilter),
        markB,
        /*inLhs=*/nullptr,
        /*inBodyKey=*/nullptr);

    // A pad row of applyA reads its include marker as NULL, and applyB's
    // existence test over its NULL columns reads false, so padding cannot
    // count as a match.
    return collapseToSemiMark(
        node,
        rewrite(applyB),
        chain.outerRowId,
        exprFactory_.makeAnd(chain.leftIncludeMarker, markB));
  }

  // Rebuilds `unnestBody` over `input`, replicating every column `input`
  // produces. A non-null `marker` makes it an outer Unnest, which keeps an
  // input row whose unnested value is empty.
  NodeCP
  liftUnnestOver(const Unnest* unnestBody, NodeCP input, ColumnCP marker) {
    ColumnVector replicated = input->outputColumns();
    ColumnVector outputs = replicated;
    for (const auto& columns : unnestBody->unnestColumns()) {
      appendAll(outputs, columns);
    }
    if (unnestBody->withOrdinality()) {
      outputs.push_back(unnestBody->ordinalityColumn());
    }
    if (marker != nullptr) {
      outputs.push_back(marker);
    }

    return builder().make<Unnest>({
        input,
        unnestBody->unnestExpressions(),
        std::move(replicated),
        unnestBody->unnestColumns(),
        unnestBody->ordinalityColumn(),
        marker,
        std::move(outputs),
    });
  }

  // Unnest peel. An Unnest whose expressions read outer columns produces
  // rows per outer row, which is what an Apply already means, so the Unnest
  // lifts above the Apply and replicates the outer columns. Conjuncts
  // reading a column the Unnest produces cannot go below the lift and stay
  // above it.
  //
  // Only kInner lifts this way, since a plain Unnest drops an outer whose
  // array is empty. kLeftSemiProject keeps such an outer with an outer Unnest
  // and reduces per outer; see `unnestPeelSemi`. kLeft is not implemented.
  NodeCP unnestPeel(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    if (node->isLeftSemiProject()) {
      return unnestPeelSemi(node, input, body, accumulatedFilter);
    }
    VELOX_NYI_CHECK(
        node->isInner(),
        "Decorrelate unnestPeel: a {} Apply over an Unnest body is not yet "
        "implemented",
        node->isLeft() ? "kLeft" : "semi-filter or anti");
    const Unnest* unnestBody = body->as<Unnest>();
    NodeCP newBody = unnestBody->input();

    PlanObjectSet unnestedColumns;
    for (const auto& columns : unnestBody->unnestColumns()) {
      unnestedColumns.unionObjects(columns);
    }
    if (unnestBody->withOrdinality()) {
      unnestedColumns.add(unnestBody->ordinalityColumn());
    }

    ExprVector innerFilter;
    ExprVector liftedFilter;
    for (ExprCP conjunct : accumulatedFilter) {
      if (conjunct->columns().hasIntersection(unnestedColumns)) {
        liftedFilter.push_back(conjunct);
      } else {
        innerFilter.push_back(conjunct);
      }
    }

    ApplyColumns innerColumns = applyColumns(
        input,
        newBody,
        node->kind(),
        node->markColumn(),
        node->includeMarker());

    NodeCP innerApply = builder().make<Apply>({
        input,
        newBody,
        recomputeCorrelations(newBody, input->outputColumns()),
        node->kind(),
        std::move(innerFilter),
        node->enforceSingleRow(),
        node->markColumn(),
        node->inLhs(),
        node->inBodyKey(),
        node->includeMarker(),
        std::move(innerColumns.outputs),
        std::move(innerColumns.sources),
    });

    NodeCP decorrelatedInner = rewrite(innerApply);

    NodeCP lifted = liftUnnestOver(
        unnestBody, decorrelatedInner, unnestBody->markerColumn());
    const ColumnVector unnestOutputs = lifted->outputColumns();

    if (!liftedFilter.empty()) {
      lifted = builder().make<Filter>({lifted, std::move(liftedFilter)});
    }

    // The lift carries every column the inner Apply produced, in its own
    // order; the Apply's schema may differ in either.
    if (unnestOutputs == node->outputColumns()) {
      return lifted;
    }
    ExprVector finalExprs;
    appendAll(finalExprs, node->outputColumns());
    return builder().make<Project>({
        lifted,
        std::move(finalExprs),
        node->outputColumns(),
    });
  }

  // Unnest peel for kLeftSemiProject: `EXISTS (SELECT ... FROM UNNEST(a) ...)`
  // asks whether any element of the outer row's array passes the filter.
  //
  // The lift is an outer Unnest, which keeps an outer whose array is empty and
  // says so in its marker, so every outer reaches the answer. A row counts
  // when it came from a real element and the filter accepts it; `bool_or` over
  // an outer's rows turns that into the mark, and one row per outer survives.
  NodeCP unnestPeelSemi(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      const ExprVector& accumulatedFilter) {
    VELOX_CHECK(
        !node->enforceSingleRow(),
        "A kLeftSemiProject Apply does not assert a single row");

    const Unnest* unnestBody = body->as<Unnest>();
    VELOX_NYI_CHECK(
        Values::isSingleRowNoColumns(unnestBody->input()),
        "Decorrelate unnestPeel: EXISTS over an Unnest of a relation is not "
        "yet implemented; only over the subquery's own row is");

    ColumnCP rowId = makeIdColumn();
    NodeCP tagged = tagOuterRows(input, rowId);

    ColumnCP marker = makeIncludeColumn();
    NodeCP expanded = liftUnnestOver(unnestBody, tagged, marker);

    // A row of `expanded` is an element of this outer's array when the marker
    // says it came from a value and the subquery's own predicates accept it.
    ExprCP qualifies = marker;
    for (ExprCP conjunct : accumulatedFilter) {
      qualifies = exprFactory_.makeAnd(qualifies, conjunct);
    }

    if (!node->nullAware()) {
      return collapseToSemiMark(node, expanded, rowId, qualifies);
    }

    return collapseToInMark(
        node,
        expanded,
        rowId,
        qualifies,
        exprFactory_.makeEq(node->inLhs(), node->inBodyKey()));
  }

  // Peels an AssignUniqueId body operator by lifting it above Apply.
  // Body = `AssignUniqueId(child, idColumn)`. The inner Apply
  // decorrelates `child`; an `AssignUniqueId` placed above re-supplies
  // `idColumn` to the result. ID values differ from the original (per
  // Apply-output row instead of per child row), but the column's
  // identity and schema position are preserved — consumers that rely
  // only on uniqueness (the common case for ESR-style enforcement)
  // are unaffected.
  NodeCP assignUniqueIdPeel(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    VELOX_NYI_CHECK(
        !node->isInner(),
        "Decorrelate: INNER LATERAL over an AssignUniqueId body is not "
        "yet supported");
    AssignUniqueIdCP assignUniqueIdBody = body->as<AssignUniqueId>();
    NodeCP newBody = assignUniqueIdBody->input();
    ColumnCP idColumn = assignUniqueIdBody->idColumn();

    ColumnCP innerIncludeMarker =
        node->isLeft() ? makeIncludeColumn() : nullptr;

    ApplyColumns innerColumns = applyColumns(
        input, newBody, node->kind(), node->markColumn(), innerIncludeMarker);

    ColumnVector innerCorrelations =
        recomputeCorrelations(newBody, input->outputColumns());

    NodeCP innerApply = builder().make<Apply>({
        input,
        newBody,
        std::move(innerCorrelations),
        node->kind(),
        std::move(accumulatedFilter),
        node->enforceSingleRow(),
        node->markColumn(),
        node->inLhs(),
        node->inBodyKey(),
        innerIncludeMarker,
        innerColumns.outputs,
        innerColumns.sources,
    });
    NodeCP decorrelatedInner = rewrite(innerApply);

    NodeCP withId =
        builder().make<AssignUniqueId>({decorrelatedInner, idColumn});

    // Final Project reorders `withId`'s cols to match
    // `node->outputColumns()` and aliases the inner includeMarker to
    // the outer's (kLeft only).
    ExprVector finalExprs;
    finalExprs.reserve(node->outputColumns().size());
    for (size_t i = 0; i < node->outputColumns().size(); ++i) {
      ColumnCP outputColumn = node->outputColumns()[i];
      if (node->isLeft() && outputColumn == node->includeMarker()) {
        finalExprs.push_back(innerIncludeMarker);
      } else {
        finalExprs.push_back(node->sourceColumns()[i]);
      }
    }
    finalExprs = exprFactory_.substitute(
        finalExprs, innerColumns.sources, innerColumns.outputExpressions);
    return builder().make<Project>({
        withId,
        std::move(finalExprs),
        node->outputColumns(),
    });
  }

  // Peels an EnforceDistinct body operator by lifting it above Apply. Each key
  // must be the id column of an AssignUniqueId below, which identifies a body
  // row but can repeat across outer rows, and can be NULL on a pad row.
  // The lifted check also keys on a per-outer-row id, so it counts the rows of
  // one outer row.
  //
  // The columns produced above those AssignUniqueIds are the values the check
  // vouches for. A predicate that reads one must see only rows that passed the
  // check, so it applies above the check; an outer whose rows it all rejects
  // keeps one pad row. The other predicates join below.
  NodeCP enforceDistinctPeel(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    VELOX_NYI_CHECK(
        node->isLeft(),
        "Decorrelate: Apply over an EnforceDistinct body is not yet "
        "supported for kind: {}",
        node->kindName());
    EnforceDistinctCP enforceDistinct = body->as<EnforceDistinct>();
    NodeCP newBody = enforceDistinct->input();

    PlanObjectSet checkedColumns =
        PlanObjectSet::fromObjects(newBody->outputColumns());
    for (ExprCP key : enforceDistinct->distinctKeys()) {
      AssignUniqueIdCP keySource = findAssignUniqueId(newBody, key);
      VELOX_CHECK_NOT_NULL(
          keySource,
          "EnforceDistinct key is not a unique id: {}",
          key->toString());
      checkedColumns.eraseAll(keySource->outputColumns());
    }

    ExprVector joinFilter;
    ExprVector checkedFilter;
    for (ExprCP conjunct : accumulatedFilter) {
      (conjunct->columns().hasIntersection(checkedColumns) ? checkedFilter
                                                           : joinFilter)
          .push_back(conjunct);
    }

    ColumnCP outerRowId = makeIdColumn();
    NodeCP taggedInput = tagOuterRows(input, outerRowId);

    // With 'checkedFilter', the outer's single-row check applies after it, in
    // 'collapsePadRows'.
    ColumnCP innerIncludeMarker = makeIncludeColumn();
    NodeCP innerApply = makeLeftLeg(
        taggedInput,
        newBody,
        std::move(joinFilter),
        /*enforceSingleRow=*/checkedFilter.empty() && node->enforceSingleRow(),
        innerIncludeMarker);
    ApplyCP leg = innerApply->as<Apply>();
    ExprVector legOutputs;
    appendAll(legOutputs, leg->outputColumns());
    ExprVector distinctKeys = exprFactory_.substitute(
        enforceDistinct->distinctKeys(), leg->sourceColumns(), legOutputs);
    distinctKeys.push_back(outerRowId);
    NodeCP decorrelatedInner = rewrite(innerApply);
    NodeCP enforced = builder().make<EnforceDistinct>({
        decorrelatedInner,
        std::move(distinctKeys),
        enforceDistinct->errorMessage(),
    });
    ExprVector visibleColumns;
    appendAll(visibleColumns, node->sourceColumns());
    visibleColumns = exprFactory_.substitute(
        visibleColumns, leg->sourceColumns(), legOutputs);

    if (!checkedFilter.empty()) {
      checkedFilter = exprFactory_.substitute(
          checkedFilter, leg->sourceColumns(), legOutputs);
      return collapsePadRows(
          node,
          input,
          enforced,
          outerRowId,
          exprFactory_.makeAnd(
              innerIncludeMarker, exprFactory_.andAll(checkedFilter)),
          std::move(visibleColumns));
    }

    return projectApplyOutput(
        node, enforced, innerIncludeMarker, std::move(visibleColumns));
  }

  // Returns the AssignUniqueId in the tree rooted at 'node' whose id column is
  // 'key', or nullptr if there is none.
  static AssignUniqueIdCP findAssignUniqueId(NodeCP node, ExprCP key) {
    if (node->is(NodeType::kAssignUniqueId) &&
        node->as<AssignUniqueId>()->idColumn() == key) {
      return node->as<AssignUniqueId>();
    }
    for (NodeCP child : node->inputs()) {
      if (AssignUniqueIdCP found = findAssignUniqueId(child, key)) {
        return found;
      }
    }
    return nullptr;
  }

  // Aggregate peel (Rule A): the body aggregates once per outer row. Supports
  // kLeft, and kInner where an unfiltered global aggregate guarantees one row.
  //
  // Shape:
  //   - Project (strip rn, COALESCE empty-input aggs, reorder)
  //     - Aggregate (groupingKeys = [rn, gby],
  //                  aggregates = user aggs FILTER (_include)
  //                            ++ arbitrary(L.col) for each L.col)
  //       - Apply (kLeft, filter = F_pre)  ← recurses
  //         - body  = Project(agg.input, [..., _include := true])
  //         - input = tagged_L: AssignUniqueId(L), or L reusing a row id
  //
  // A non-empty gby leaves an outer one row per group, and F_post drops the
  // groups it rejects, so an outer it rejects every group of needs a pad row
  // kept in their place. That collapse sits below the Project. Which pad it
  // keeps is arbitrary, since they carry the same values, so the row_number
  // picking one needs no ORDER BY:
  //
  //   - Project
  //     - Filter (accepted, or the first row of an outer with none)
  //       - Window (row_number and any-match, both over the outer)
  //         - Project (rowId, real-group marker AND F_post)
  //           - Aggregate (as above)
  //
  // The other two combinations drop no row and go straight from the Aggregate
  // to the Project, which NULLs the values of a row that does not count: over
  // an empty gby the aggregate gives an outer one row, and with no F_post
  // every group is either real or the one pad standing for an outer's
  // absence.
  //
  // In scope: kind = kLeft with gby empty or non-empty and F_post empty or
  // non-empty; kind = kInner with an empty gby and no accumulated filter.
  //
  // COALESCE for non-NULL empty-input aggregates: applied in final
  // Project. The lifted Agg's aggregate-result output uses a fresh
  // Column* (slot-identity invariant); the original aggregate output
  // Column* is reused at the final Project's output position so parent
  // expressions resolve.
  NodeCP aggregatePeel(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    AggregationCP aggregate = body->as<Aggregation>();

    if (node->isLeftSemiProject()) {
      return aggregatePeelSemi(node, input, body, accumulatedFilter);
    }
    VELOX_NYI_CHECK(
        !node->isInner() ||
            (aggregate->groupingKeys().empty() && accumulatedFilter.empty()),
        "Decorrelate: INNER LATERAL over an Aggregate body is not yet "
        "supported");
    VELOX_NYI_CHECK(
        node->isLeft() || node->isInner(),
        "Decorrelate: Aggregate peel for kind={} not yet supported",
        node->kind());
    VELOX_NYI_CHECK(
        !aggregate->input()->is(NodeType::kGroupId),
        "Decorrelate: Aggregate peel over GROUPING SETS NYI");

    const size_t numGroupingKeys = aggregate->groupingKeys().size();
    auto [filterPreConjuncts, filterPostConjuncts] =
        splitFilterPreAndPost(accumulatedFilter, aggregate);

    // Equi-correlated scalar aggregate with no boundary pre-filter and
    // aggregates that don't reference the outer: group the body once by the
    // correlation key and LEFT JOIN it back to the outer, aggregating once
    // per key instead of once per outer row. Other correlations use the
    // general shape below.
    // With an inner GROUP BY the post-aggregation filter runs below the
    // join-back, once per correlation key: one that reads outer columns, which
    // are not visible there, or that is nondeterministic, which must draw once
    // per outer row, takes the general shape instead. Without one it runs above
    // the join, per outer row, and reads whatever it likes.
    const bool filterPostIsBodyLocal = numGroupingKeys == 0 ||
        (!readsOuter(filterPostConjuncts, input->outputColumns()) &&
         std::ranges::none_of(filterPostConjuncts, [](ExprCP conjunct) {
           return conjunct->containsNonDeterministic();
         }));

    if (filterPreConjuncts.empty() && filterPostIsBodyLocal &&
        !readsOuter(aggregate, input->outputColumns())) {
      if (auto correlation =
              liftEquiCorrelation(aggregate->input(), input->outputColumns())) {
        return aggregatePeelEqui(
            node,
            input,
            aggregate,
            std::move(*correlation),
            filterPostConjuncts,
            numGroupingKeys);
      }
    }

    // Validator: reject aggregates whose args reference ONLY outer
    // correlation columns (e.g., `max(t.a)`, `count(t.a)`). These are
    // "pure-outer" aggregates: SQL semantics demand outer-scope
    // collapse (one output row per outer scope), but the lifted shape
    // produces per-(rn, gby) results — wrong row count and wrong
    // values. A separate rewrite is required (tracked as the
    // pure-outer aggregate semantics work); until it lands we decline
    // here.
    //
    // Aggregates with literal-only args (e.g., `count(1)`) are NOT
    // pure-outer — no column refs at all, and the lifted shape handles
    // them correctly via FILTER(_include). The check is "ARGS
    // REFERENCE AT LEAST ONE COLUMN AND EVERY REFERENCED COLUMN IS
    // OUTER".
    AggregateRecovery::validateAggregateArgs(
        aggregate->aggregates(), node->correlationColumns());
    AggregateRecovery recovery(builder(), exprFactory_);

    // Build the recovered chain bottom-up.
    // A grouped body under the single-row check keys that check on its row id,
    // so the id is its own. An enclosing Apply that lifts its EnforceDistinct
    // on the id applies after it every conjunct on a column computed above the
    // id's AssignUniqueId, so a reused id would move a filter on an earlier
    // subquery's value after the check.
    const bool rowIdKeysSingleRowCheck =
        numGroupingKeys > 0 && node->enforceSingleRow();
    auto innerApply = buildAggregateInnerApply(
        input,
        aggregate,
        std::move(filterPreConjuncts),
        /*reuseRowId=*/!rowIdKeysSingleRowCheck);
    NodeCP decorrelatedInner = rewrite(innerApply.apply);

    auto wraps = buildAggregateWraps(
        aggregate, numGroupingKeys, /*coalesceEmptyInput=*/false);

    // A grouped body that produced no rows for an outer has no groups, so its
    // pad group is not a body row however its aggregates read.
    ColumnCP realGroupMarker =
        numGroupingKeys > 0 ? makeIncludeColumn() : nullptr;
    NodeCP liftedAggregate = buildLiftedAggregate(
        input,
        aggregate,
        recovery,
        innerApply.rowIdColumn,
        innerApply.includeMarker,
        wraps,
        numGroupingKeys,
        decorrelatedInner,
        realGroupMarker,
        innerApply.sources,
        innerApply.outputs);

    // With an inner GROUP BY the lifted aggregate groups by (rowId, gby keys),
    // so it can emit several rows per outer row; grouping on the rowId alone no
    // longer guarantees one row per outer.
    if (numGroupingKeys > 0) {
      if (filterPostConjuncts.empty()) {
        // An outer's groups are all real, or are the one pad group standing
        // for its absence, so no row needs dropping: the pad's values are
        // NULLed at the final Project and the scalar bound asserted over the
        // groups.
        NodeCP enforced = node->enforceSingleRow()
            ? enforceScalarSingleRow(liftedAggregate, innerApply.rowIdColumn)
            : liftedAggregate;
        return buildAggregateFinalProject(
            node,
            input,
            aggregate,
            wraps,
            /*valueIsLive=*/realGroupMarker,
            enforced,
            numGroupingKeys,
            /*includeMarkerValue=*/realGroupMarker,
            /*boundarySources=*/{},
            /*boundaryOutputs=*/{});
      }

      // F_post drops the groups it rejects rather than NULLing them, and an
      // outer left with none keeps one pad. Which rows survive decides the row
      // count, so the scalar bound is asserted inside the collapse, after it.
      //
      // F_post reads the aggregate's own output columns, which the Project
      // below publishes, so it is applied as written rather than substituted.
      ExprVector visibleColumns;
      appendAll(visibleColumns, node->sourceColumns());
      return collapsePadRows(
          node,
          input,
          buildAggregateRowIdProject(
              input,
              aggregate,
              wraps,
              liftedAggregate,
              numGroupingKeys,
              innerApply.rowIdColumn,
              realGroupMarker),
          innerApply.rowIdColumn,
          exprFactory_.makeAnd(
              realGroupMarker, exprFactory_.andAll(filterPostConjuncts)),
          std::move(visibleColumns));
    }

    // Every outer has a group here, holding either its body rows or the pad
    // that stands for none, so every row counts for its outer. F_post runs at
    // the final Project, over the lifted Aggregate's own outputs, so it is
    // substituted onto those.
    return buildAggregateFinalProject(
        node,
        input,
        aggregate,
        wraps,
        buildFilterPostSubstituted(
            filterPostConjuncts, aggregate, wraps, numGroupingKeys),
        liftedAggregate,
        numGroupingKeys,
        builder().makeBoolean(true),
        /*boundarySources=*/{},
        /*boundaryOutputs=*/{});
  }

  // For each aggregate in the original Aggregate, decides what the
  // lifted Aggregate should emit (`liftedOutput`) and what the final
  // Project should produce at the original output position
  // (`finalExpression`). Aggregates whose empty-input value
  // (Aggregate::emptyInputResult) is non-NULL, such as count and count_if, need
  // COALESCE; others pass through.
  //
  // 'coalesceEmptyInput' restores an aggregate's empty-input value on an outer
  // row that reaches the final Project with no group behind it. Two shapes do
  // not need it: one where the lifted Aggregate groups by the outer row id, so
  // an outer with no matches still forms a group and a masked aggregate over
  // it already returns that value; and one with an inner GROUP BY, where an
  // outer with no group read no rows at all and the scalar is NULL.
  //
  // Slot-identity invariant: a Column* must carry the same value
  // across all output positions. For COALESCE-needing aggregates,
  // the lifted Aggregate's raw output
  // (NULL for pad rows) and the final Project's COALESCE output
  // (non-NULL for pad rows) must occupy DIFFERENT Column*s. We
  // allocate a fresh Column* for the lifted raw output and reuse the
  // original output Column* at the final Project — parent expressions
  // referencing the original Column* see the coalesced value.
  struct AggregateWrap {
    // What the lifted Aggregate emits for this aggregate. Either the
    // original output Column* (no COALESCE needed) or a fresh Column*.
    ColumnCP liftedOutput;
    // The expression at the final Project's output position. Either
    // the original Column* itself (pass-through) or a COALESCE Call.
    ExprCP finalExpression;
  };

  std::vector<AggregateWrap> buildAggregateWraps(
      AggregationCP aggregate,
      size_t numGroupingKeys,
      bool coalesceEmptyInput) {
    std::vector<AggregateWrap> wraps;
    wraps.reserve(aggregate->aggregates().size());
    for (size_t i = 0; i < aggregate->aggregates().size(); ++i) {
      const auto* aggregateCall = aggregate->aggregates()[i];
      // outputColumns positional layout: [gby_cols, agg_result_cols].
      ColumnCP originalOutput = aggregate->outputColumns()[numGroupingKeys + i];
      velox::Variant emptyValue = aggregateCall->emptyInputResult();

      if (!coalesceEmptyInput || emptyValue.isNull()) {
        wraps.push_back({originalOutput, originalOutput});
      } else {
        ColumnCP rawOutput =
            Column::create(originalOutput->name(), originalOutput->value());
        const Literal* emptyLiteral = builder().makeLiteral(
            std::move(emptyValue), originalOutput->value().type);
        ExprCP coalesceExpression =
            exprFactory_.makeCoalesce(rawOutput, emptyLiteral);
        wraps.push_back({rawOutput, coalesceExpression});
      }
    }
    return wraps;
  }

  // Splits the accumulated Apply.filter into F_pre, the conjuncts that may
  // move below the Aggregate (Aggregation::canFilterBelow), rewritten onto the
  // grouping keys to run as the inner Apply's filter over the Aggregate's
  // input, and F_post, the rest, which each caller applies above the Aggregate.
  std::pair<ExprVector, ExprVector> splitFilterPreAndPost(
      const ExprVector& accumulatedFilter,
      AggregationCP aggregate) {
    const ColumnVector groupingKeyOutputs(
        aggregate->outputColumns().begin(),
        aggregate->outputColumns().begin() + aggregate->groupingKeys().size());
    ExprVector pre;
    ExprVector post;
    for (ExprCP conjunct : accumulatedFilter) {
      if (aggregate->canFilterBelow(conjunct)) {
        pre.push_back(exprFactory_.substitute(
            conjunct, groupingKeyOutputs, aggregate->groupingKeys()));
      } else {
        post.push_back(conjunct);
      }
    }
    return {std::move(pre), std::move(post)};
  }

  // Result of the inner-Apply construction step of Aggregate peel.
  struct InnerApplyResult {
    NodeCP apply;
    ColumnCP rowIdColumn;
    ColumnCP includeMarker;
    // Columns read below the inner Apply boundary.
    ColumnVector sources;
    // Aligned expressions visible above the inner Apply boundary.
    ExprVector outputs;
  };

  // An input rebuilt to output a column that tells its rows apart.
  struct TaggedInput {
    NodeCP node;
    ColumnCP rowId;
  };

  // Returns 'input' rebuilt to also output a row id it already carries, or
  // nullopt if it carries none or already outputs it. The id is the first
  // single-column unique key from an AssignUniqueId, found by descending
  // through Filters and Projects. Those keep a subset of the rows or every
  // row, so the result is unique on the id too. It replaces 'input'.
  std::optional<TaggedInput> passUpRowId(NodeCP input) {
    const auto idKey = [](NodeCP node) -> ColumnCP {
      for (const PlanObjectSet& key : node->relationalProperties().unique) {
        if (key.size() == 1 &&
            findAssignUniqueId(node, key.onlyObject<Column>()) != nullptr) {
          return key.onlyObject<Column>();
        }
      }
      return nullptr;
    };

    std::vector<NodeCP> walked;
    NodeCP node = input;
    ColumnCP rowId = idKey(node);
    while (rowId == nullptr) {
      if (!node->is(NodeType::kFilter) && !node->is(NodeType::kProject)) {
        return std::nullopt;
      }
      walked.push_back(node);
      node = node->inputs().front();
      rowId = idKey(node);
    }
    // The lifted Aggregate would output the id twice: as its grouping key and
    // through 'arbitrary'.
    if (std::ranges::find(input->outputColumns(), rowId) !=
        input->outputColumns().end()) {
      return std::nullopt;
    }

    for (NodeCP above : walked | std::views::reverse) {
      if (above->is(NodeType::kFilter)) {
        node =
            builder().make<Filter>({node, above->as<Filter>()->predicates()});
        continue;
      }
      const auto* project = above->as<Project>();
      ExprVector exprs = project->exprs();
      exprs.push_back(rowId);
      ColumnVector outputs = project->outputColumns();
      outputs.push_back(rowId);
      node =
          builder().make<Project>({node, std::move(exprs), std::move(outputs)});
    }
    return TaggedInput{node, rowId};
  }

  // Builds the inner Apply (kLeft, filter = F_pre) over 'input' tagged with a
  // row id that tells its rows apart, with body = aggregate's input. With
  // 'reuseRowId' the id is one the rows already carry, when there is one;
  // otherwise AssignUniqueId(input) adds one. The Apply's includeMarker is
  // consumed by the lifted Aggregate's FILTER. The driver recurses on this
  // inner Apply to handle any remaining peels in the Aggregate's input chain.
  // enforceSingleRow is false: the caller asserts any single-row bound over
  // the lifted Aggregate.
  InnerApplyResult buildAggregateInnerApply(
      NodeCP input,
      AggregationCP aggregate,
      ExprVector filterPre,
      bool reuseRowId) {
    std::optional<TaggedInput> reused =
        reuseRowId ? passUpRowId(input) : std::nullopt;
    ColumnCP rowIdColumn = reused ? reused->rowId : makeIdColumn();
    NodeCP taggedInput = reused
        ? reused->node
        : builder().make<AssignUniqueId>({input, rowIdColumn});

    NodeCP body = aggregate->input();

    // Fresh includeMarker per inner Apply.
    ColumnCP includeMarker = makeIncludeColumn();

    ApplyColumns innerColumns = applyColumns(
        taggedInput,
        body,
        velox::core::JoinType::kLeft,
        /*markColumn=*/nullptr,
        includeMarker);

    ColumnVector innerCorrelations =
        recomputeCorrelations(body, taggedInput->outputColumns());

    NodeCP applyNode = builder().make<Apply>({
        taggedInput,
        body,
        std::move(innerCorrelations),
        velox::core::JoinType::kLeft,
        std::move(filterPre),
        /*enforceSingleRow=*/false,
        /*markColumn=*/nullptr,
        /*inLhs=*/nullptr,
        /*inBodyKey=*/nullptr,
        includeMarker,
        innerColumns.outputs,
        innerColumns.sources,
    });
    return {
        applyNode,
        rowIdColumn,
        includeMarker,
        std::move(innerColumns.sources),
        std::move(innerColumns.outputExpressions),
    };
  }

  // Builds the lifted Aggregate above the decorrelated inner Apply.
  //
  // groupingKeys = [rowId, original gby...]: each (rowId, gby_values)
  // tuple corresponds to one outer row's worth of body rows grouped by
  // the original gby. The outer-input columns (L.cols) are NOT in
  // groupingKeys (they would inflate cardinality with no benefit);
  // they ride out via `arbitrary(L.col)` aggregates instead, without
  // the _include FILTER (pad rows have real L.col values that we want
  // preserved).
  //
  // aggregates = (a) original aggregates with `count(*)` rewritten and
  // the `_include` marker AND-folded into every aggregate's FILTER
  // condition; plus (b) `arbitrary(L.col)` for each outer-input
  // column.
  NodeCP buildLiftedAggregate(
      NodeCP input,
      AggregationCP aggregate,
      AggregateRecovery& recovery,
      ColumnCP rowIdColumn,
      ColumnCP includeMarker,
      const std::vector<AggregateWrap>& wraps,
      size_t numGroupingKeys,
      NodeCP decorrelatedInner,
      ColumnCP realGroupMarker,
      const ColumnVector& boundarySources,
      const ExprVector& boundaryOutputs) {
    AggregateCallVector liftedAggregates = substituteAggregates(
        aggregate->aggregates(), boundarySources, boundaryOutputs);
    liftedAggregates =
        recovery.rewriteCountStar(liftedAggregates, includeMarker);
    liftedAggregates =
        recovery.addFilterCondition(liftedAggregates, includeMarker);
    for (ColumnCP outerColumn : input->outputColumns()) {
      liftedAggregates.push_back(makeArbitrary(outerColumn));
    }
    // An outer with no body rows contributes one pad row, so a group holds
    // either only real rows or only that pad: the marker is constant per
    // group and 'arbitrary' reads it exactly.
    if (realGroupMarker != nullptr) {
      liftedAggregates.push_back(makeArbitrary(includeMarker));
    }

    ExprVector groupingKeys;
    groupingKeys.reserve(1 + numGroupingKeys);
    groupingKeys.push_back(rowIdColumn);
    appendAll(
        groupingKeys,
        exprFactory_.substitute(
            aggregate->groupingKeys(), boundarySources, boundaryOutputs));

    // outputColumns positional contract:
    //   [groupingKeys (rowId, gby_cols),
    //    user aggregate outputs (wraps[i].liftedOutput),
    //    arbitrary(L.col) outputs (reuse L.col Column*s)]
    ColumnVector liftedOutputColumns;
    liftedOutputColumns.reserve(
        1 + numGroupingKeys + wraps.size() + input->outputColumns().size());
    liftedOutputColumns.push_back(rowIdColumn);
    for (size_t i = 0; i < numGroupingKeys; ++i) {
      liftedOutputColumns.push_back(aggregate->outputColumns()[i]);
    }
    for (const auto& wrap : wraps) {
      liftedOutputColumns.push_back(wrap.liftedOutput);
    }
    appendAll(liftedOutputColumns, input->outputColumns());
    if (realGroupMarker != nullptr) {
      liftedOutputColumns.push_back(realGroupMarker);
    }

    return builder().make<Aggregation>({
        decorrelatedInner,
        std::move(groupingKeys),
        std::move(liftedAggregates),
        std::move(liftedOutputColumns),
    });
  }

  // Substitutes each aggregate-result column reference in F_post
  // conjuncts with the corresponding `c_coal` expression
  // (= wraps[i].finalExpression). Ensures F_post evaluates over the
  // COALESCE-corrected per-outer values rather than the raw
  // aggregate results.
  ExprCP buildFilterPostSubstituted(
      const ExprVector& filterPostConjuncts,
      AggregationCP aggregate,
      const std::vector<AggregateWrap>& wraps,
      size_t numGroupingKeys) {
    if (filterPostConjuncts.empty()) {
      return nullptr;
    }
    ColumnVector substitutionSource;
    ExprVector substitutionTarget;
    substitutionSource.reserve(wraps.size());
    substitutionTarget.reserve(wraps.size());
    for (size_t i = 0; i < wraps.size(); ++i) {
      substitutionSource.push_back(
          aggregate->outputColumns()[numGroupingKeys + i]);
      substitutionTarget.push_back(wraps[i].finalExpression);
    }
    ExprCP combined = exprFactory_.andAll(filterPostConjuncts);
    return exprFactory_.substitute(
        combined, substitutionSource, substitutionTarget);
  }

  // Projects the lifted Aggregate onto the outer Apply's output columns and
  // keeps 'rowId', which identifies the outer a row belongs to, and
  // 'realGroupMarker', which the collapse below reads. Writes no
  // includeMarker: which rows count is decided by the filter that runs next.
  //
  // Only the inner-GROUP BY shape collapses, so 'realGroupMarker' is always a
  // column here, never null.
  NodeCP buildAggregateRowIdProject(
      NodeCP input,
      AggregationCP aggregate,
      const std::vector<AggregateWrap>& wraps,
      NodeCP child,
      size_t numGroupingKeys,
      ColumnCP rowId,
      ColumnCP realGroupMarker) {
    ExprVector expressions;
    ColumnVector outputColumns;
    appendAll(expressions, input->outputColumns());
    appendAll(outputColumns, input->outputColumns());
    for (size_t i = 0; i < numGroupingKeys; ++i) {
      expressions.push_back(aggregate->outputColumns()[i]);
      outputColumns.push_back(aggregate->outputColumns()[i]);
    }
    for (size_t i = 0; i < wraps.size(); ++i) {
      expressions.push_back(wraps[i].finalExpression);
      outputColumns.push_back(aggregate->outputColumns()[numGroupingKeys + i]);
    }
    expressions.push_back(rowId);
    outputColumns.push_back(rowId);
    expressions.push_back(realGroupMarker);
    outputColumns.push_back(realGroupMarker);
    return builder().make<Project>({
        child,
        std::move(expressions),
        std::move(outputColumns),
    });
  }

  // True if any of 'expressions' reads an outer (input) column. Such an
  // expression can only be evaluated where the outer columns are visible,
  // which a join-back's body side is not: it reads the body alone.
  static bool readsOuter(
      const ExprVector& expressions,
      const ColumnVector& outerColumns) {
    return std::any_of(
        expressions.begin(), expressions.end(), [&](ExprCP expression) {
          return expression->columns().containsAny(outerColumns);
        });
  }

  // True if any expression a Node carries reads an outer column. Asking the
  // Node rather than the members a caller happens to think of covers every
  // place one can hide — an Aggregate's grouping keys, and each aggregate's
  // arguments, FILTER mask and order keys.
  static bool readsOuter(NodeCP node, const ColumnVector& outerColumns) {
    bool readsOuterColumn = false;
    forEachExpressionInNode(node, [&](ExprCP expression) {
      readsOuterColumn =
          readsOuterColumn || expression->columns().containsAny(outerColumns);
    });
    return readsOuterColumn;
  }

  // Equi-correlation lifted from a correlated body, for the join-back
  // decorrelations.
  struct EquiCorrelation {
    // The body with the correlation predicates removed.
    NodeCP cleanBody;
    // Equi keys: `leftKeys` over the outer input, `rightKeys` over
    // `cleanBody`.
    ExprVector leftKeys;
    ExprVector rightKeys;
  };

  // Describes an Aggregate grouping extended with correlation keys.
  struct CorrelationGrouping {
    // Correlation keys followed by original grouping keys not already present.
    ExprVector groupingKeys;
    // Output columns positionally corresponding to 'groupingKeys'.
    ColumnVector groupingOutputColumns;
    // Output columns corresponding to the correlation keys.
    ColumnVector rightKeyColumns;
    // True when an original grouping key is not a correlation key.
    bool hasNonCorrelationGroupingKey;
  };

  // Adds input-side correlation keys ahead of an Aggregate's existing
  // grouping keys and maps each expression to its output column.
  CorrelationGrouping makeCorrelationGrouping(
      AggregationCP aggregate,
      ExprVector rightKeys) {
    const size_t numGroupingKeys = aggregate->groupingKeys().size();
    ColumnVector rightKeyColumns;
    rightKeyColumns.reserve(rightKeys.size());
    for (ExprCP key : rightKeys) {
      ColumnCP groupingKeyOutput = nullptr;
      for (size_t i = 0; i < numGroupingKeys; ++i) {
        if (aggregate->groupingKeys()[i] == key) {
          groupingKeyOutput = aggregate->outputColumns()[i];
          break;
        }
      }
      if (groupingKeyOutput != nullptr) {
        rightKeyColumns.push_back(groupingKeyOutput);
      } else if (key->is(PlanType::kColumnExpr)) {
        rightKeyColumns.push_back(key->as<Column>());
      } else {
        rightKeyColumns.push_back(
            Column::create("__groupingKey", key->value()));
      }
    }

    ColumnVector groupingOutputColumns = rightKeyColumns;
    bool hasNonCorrelationGroupingKey = false;
    PlanObjectSet keyColumns = PlanObjectSet::fromObjects(rightKeyColumns);
    for (size_t i = 0; i < numGroupingKeys; ++i) {
      ColumnCP groupingKeyOutput = aggregate->outputColumns()[i];
      if (keyColumns.contains(groupingKeyOutput)) {
        continue;
      }
      keyColumns.add(groupingKeyOutput);
      rightKeys.push_back(aggregate->groupingKeys()[i]);
      groupingOutputColumns.push_back(groupingKeyOutput);
      hasNonCorrelationGroupingKey = true;
    }

    return {
        std::move(rightKeys),
        std::move(groupingOutputColumns),
        std::move(rightKeyColumns),
        hasNonCorrelationGroupingKey,
    };
  }

  // Carries equality-correlation keys through a grouped Aggregate. Adding the
  // inner key splits each group by the value that filtering before aggregation
  // would have selected; joining on that key afterward selects the same
  // groups. A global aggregate has no group to split and its empty-input row
  // has no key to join back. Grouping sets, residual correlations, and outer
  // references in aggregate expressions also require different rewrites.
  std::optional<NodeCP> liftCorrelationThroughGroupedAggregate(
      AggregationCP aggregate,
      const ColumnVector& inputColumns,
      ExprVector& correlation) {
    if (aggregate->groupingKeys().empty() || aggregate->groupId() != nullptr ||
        readsOuter(aggregate, inputColumns)) {
      return std::nullopt;
    }

    ExprVector inputCorrelation;
    NodeCP cleanInput = liftCorrelationFromBody(
        aggregate->input(), inputColumns, inputCorrelation);
    if (inputCorrelation.empty() ||
        !recomputeCorrelations(cleanInput, inputColumns).empty()) {
      return std::nullopt;
    }

    JoinCondition::Split split = JoinCondition::splitEquiKeys(
        inputCorrelation,
        PlanObjectSet::fromObjects(inputColumns),
        PlanObjectSet::fromObjects(cleanInput->outputColumns()));
    if (!split.residual.empty()) {
      return std::nullopt;
    }

    CorrelationGrouping grouping =
        makeCorrelationGrouping(aggregate, std::move(split.rightKeys));
    ColumnVector outputColumns = grouping.groupingOutputColumns;
    for (size_t i = aggregate->groupingKeys().size();
         i < aggregate->outputColumns().size();
         ++i) {
      outputColumns.push_back(aggregate->outputColumns()[i]);
    }

    NodeCP grouped = builder().make<Aggregation>({
        .input = cleanInput,
        .groupingKeys = std::move(grouping.groupingKeys),
        .aggregates = aggregate->aggregates(),
        .outputColumns = std::move(outputColumns),
        .step = aggregate->step(),
        .groupId = aggregate->groupId(),
        .globalGroupingSets = aggregate->globalGroupingSets(),
    });

    for (size_t i = 0; i < split.leftKeys.size(); ++i) {
      correlation.push_back(exprFactory_.makeEq(
          split.leftKeys[i], grouping.rightKeyColumns.at(i)));
    }
    return grouped;
  }

  // Removes conjuncts reading 'inputColumns' from the Filters of 'node',
  // collecting them in 'correlation', and returns what is left. Descends
  // through Sort, pass-through Projects, and grouped Aggregates. A lifted
  // conjunct becomes a join key, so a rebuilt Project also carries body-side
  // columns that its original output may have pruned.
  NodeCP liftCorrelationFromBody(
      NodeCP node,
      const ColumnVector& inputColumns,
      ExprVector& correlation) {
    if (node->is(NodeType::kFilter)) {
      const Filter* filter = node->as<Filter>();
      ExprVector kept;
      for (ExprCP conjunct : filter->predicates()) {
        (conjunct->columns().containsAny(inputColumns) ? correlation : kept)
            .push_back(conjunct);
      }
      // Classify before descending, so a Project below carries the columns
      // these conjuncts read, which it may have pruned.
      NodeCP input =
          liftCorrelationFromBody(filter->input(), inputColumns, correlation);
      if (input == filter->input() &&
          kept.size() == filter->predicates().size()) {
        return node;
      }
      return kept.empty() ? input
                          : builder().make<Filter>({input, std::move(kept)});
    }

    if (node->is(NodeType::kAggregate)) {
      if (auto lifted = liftCorrelationThroughGroupedAggregate(
              node->as<Aggregation>(), inputColumns, correlation)) {
        return *lifted;
      }
      return node;
    }

    if (const Project* project = asPassThroughProject(node)) {
      NodeCP input =
          liftCorrelationFromBody(project->input(), inputColumns, correlation);
      if (input == project->input()) {
        return node;
      }
      // The lifted predicate becomes a join key, so the columns it reads on
      // the body side have to reach the join. A Project that pruned them is
      // rebuilt carrying them.
      ExprVector exprs = project->exprs();
      ColumnVector outputColumns = project->outputColumns();
      PlanObjectSet present = PlanObjectSet::fromObjects(outputColumns);
      PlanObjectSet available =
          PlanObjectSet::fromObjects(input->outputColumns());
      for (ExprCP conjunct : correlation) {
        conjunct->columns().forEach<Column>([&](const Column* column) {
          if (available.contains(column) && !present.contains(column)) {
            present.add(column);
            exprs.push_back(column);
            outputColumns.push_back(column);
          }
        });
      }
      return builder().make<Project>(
          {input, std::move(exprs), std::move(outputColumns)});
    }

    // A Sort neither adds nor drops rows, so a predicate below it selects the
    // same rows as one above it.
    if (node->is(NodeType::kSort)) {
      const Sort* sort = node->as<Sort>();
      NodeCP input =
          liftCorrelationFromBody(sort->input(), inputColumns, correlation);
      if (input == sort->input()) {
        return node;
      }
      return builder().make<Sort>(
          {input, sort->orderKeys(), sort->orderTypes()});
    }

    return node;
  }

  // Lifts the equi-correlation out of 'body'. Succeeds only when every
  // correlation conjunct is an equality partitioning cleanly into an
  // outer-side and a body-side expression, and what remains after removing
  // them is correlation-free; returns nullopt otherwise.
  std::optional<EquiCorrelation> liftEquiCorrelation(
      NodeCP body,
      const ColumnVector& inputColumns) {
    ExprVector correlation;
    NodeCP base = liftCorrelationFromBody(body, inputColumns, correlation);

    if (correlation.empty() ||
        !recomputeCorrelations(base, inputColumns).empty()) {
      return std::nullopt;
    }

    JoinCondition::Split split = JoinCondition::splitEquiKeys(
        correlation,
        PlanObjectSet::fromObjects(inputColumns),
        PlanObjectSet::fromObjects(base->outputColumns()));
    if (!split.residual.empty()) {
      return std::nullopt;
    }

    return EquiCorrelation{
        base, std::move(split.leftKeys), std::move(split.rightKeys)};
  }

  // Decorrelates an equi-correlated kLeft Aggregate Apply by grouping the
  // (correlation-free) body once by the correlation key, plus any inner
  // GROUP BY key, then LEFT JOINing the result back to the outer on the
  // correlation equi keys.
  //
  // Without an inner GROUP BY the grouped body has one row per correlation
  // key, empty-input aggregates receive their empty value on an outer with no
  // match via the COALESCE in `wraps`, and a post-aggregation filter reads
  // that value at the final Project. With one, an outer can match several
  // groups: the filter selects among them below the join, an outer left with
  // none reads NULL, and the scalar bound is asserted over the join output.
  NodeCP aggregatePeelEqui(
      ApplyCP node,
      NodeCP input,
      AggregationCP aggregate,
      EquiCorrelation correlation,
      const ExprVector& filterPostConjuncts,
      size_t numGroupingKeys) {
    std::vector<AggregateWrap> wraps = buildAggregateWraps(
        aggregate,
        numGroupingKeys,
        /*coalesceEmptyInput=*/numGroupingKeys == 0);

    CorrelationGrouping grouping =
        makeCorrelationGrouping(aggregate, std::move(correlation.rightKeys));
    ColumnVector aggregateOutputColumns = grouping.groupingOutputColumns;
    aggregateOutputColumns.reserve(
        aggregateOutputColumns.size() + wraps.size());

    for (const auto& wrap : wraps) {
      aggregateOutputColumns.push_back(wrap.liftedOutput);
    }

    AggregateCallVector aggregates = aggregate->aggregates();
    NodeCP groupedBody = builder().make<Aggregation>({
        .input = correlation.cleanBody,
        .groupingKeys = std::move(grouping.groupingKeys),
        .aggregates = std::move(aggregates),
        .outputColumns = std::move(aggregateOutputColumns),
    });

    // With an inner GROUP BY the filter selects among an outer's groups, so
    // it runs below the join and a rejected group leaves the outer NULL. A
    // global aggregate gives an outer one row, which the filter must NULL
    // rather than drop, so it runs at the final Project.
    ExprCP filterPostSubstituted = buildFilterPostSubstituted(
        filterPostConjuncts, aggregate, wraps, numGroupingKeys);
    if (numGroupingKeys > 0 && filterPostSubstituted != nullptr) {
      groupedBody = builder().make<Filter>(
          {groupedBody, ExprVector{filterPostSubstituted}});
    }

    // The join publishes the inner gby keys and the raw aggregate outputs;
    // the correlation key columns are internal and dropped. Every grouping
    // key is published, including one shared with a correlation key: the
    // grouped body carries it either way.
    ColumnVector bodyColumns;
    bodyColumns.reserve(numGroupingKeys + wraps.size());
    for (size_t i = 0; i < numGroupingKeys; ++i) {
      bodyColumns.push_back(aggregate->outputColumns()[i]);
    }
    for (const auto& wrap : wraps) {
      bodyColumns.push_back(wrap.liftedOutput);
    }

    ExprVector rightKeyExprs;
    appendAll(rightKeyExprs, grouping.rightKeyColumns);

    // Without an inner GROUP BY every outer has a row carrying its
    // aggregate's empty-input value, and that row counts, so no marker is
    // needed. An outer matches several groups only where the query groups by
    // a key the join does not match on.
    JoinBack back = joinBodyBack(
        node,
        input,
        groupedBody,
        velox::core::JoinType::kLeft,
        correlation.leftKeys,
        rightKeyExprs,
        bodyColumns,
        ColumnVector{
            node->outputColumns().begin() + input->outputColumns().size(),
            node->outputColumns().begin() + input->outputColumns().size() +
                bodyColumns.size()},
        /*markPads=*/numGroupingKeys > 0,
        /*enforceSingleRow=*/grouping.hasNonCorrelationGroupingKey &&
            node->enforceSingleRow());

    return buildAggregateFinalProject(
        node,
        input,
        aggregate,
        wraps,
        numGroupingKeys == 0 ? filterPostSubstituted : nullptr,
        back.node,
        numGroupingKeys,
        back.includeMarker != nullptr ? static_cast<ExprCP>(back.includeMarker)
                                      : builder().makeBoolean(true),
        back.bodySources,
        back.bodyOutputs);
  }

  // Final Project: shapes `child`'s output to node->outputColumns()
  // (= L.cols ++ gby_cols ++ aggregate_results, plus includeMarker for
  // kLeft).
  //   - L.cols: pass-through from the input columns (the outer side of
  //     the join-back, or the lifted `arbitrary` outputs).
  //   - gby_cols and aggregate_results: the grouping-key outputs, and each
  //     `wrap.finalExpression` (pass-through or COALESCE), both wrapped in
  //     IF('valueIsLive', ..., NULL) where that is given. 'valueIsLive' says
  //     the body values on a row count for its outer — a substituted F_post
  //     where a HAVING-style predicate selects among an outer's groups, or
  //     the real-group marker where the row may be the pad standing for an
  //     outer that read no rows. Either way the outer row is preserved and
  //     only what the body would have produced is NULLed, which is kLeft
  //     semantics. A grouping key is NULLed with the aggregates, since a key
  //     whose expression is non-NULL over the body's NULLs would otherwise
  //     publish a value for an outer that read no rows.
  //   - includeMarker for kLeft: 'includeMarkerValue', additionally gated by
  //     'valueIsLive' where a post-aggregate filter can reject the body row.
  //     The value is literal `true` where every outer reaches here with a row
  //     of its own, and a marker column sourced from the body where a join
  //     below can pad an outer, so the pad reads NULL.
  NodeCP buildAggregateFinalProject(
      ApplyCP node,
      NodeCP input,
      AggregationCP aggregate,
      const std::vector<AggregateWrap>& wraps,
      ExprCP valueIsLive,
      NodeCP child,
      size_t numGroupingKeys,
      ExprCP includeMarkerValue,
      const ColumnVector& boundarySources,
      const ColumnVector& boundaryOutputs) {
    const ExprVector boundaryExpressions{
        boundaryOutputs.begin(), boundaryOutputs.end()};
    auto atBoundary = [&](ExprCP expression) {
      return boundarySources.empty()
          ? expression
          : exprFactory_.substitute(
                expression, boundarySources, boundaryExpressions);
    };
    valueIsLive = valueIsLive == nullptr ? nullptr : atBoundary(valueIsLive);
    auto nullUnlessLive = [&](ExprCP expression) {
      expression = atBoundary(expression);
      return valueIsLive == nullptr ? expression
                                    : nullUnless(valueIsLive, expression);
    };

    ExprVector finalExpressions;
    finalExpressions.reserve(node->outputColumns().size());
    appendAll(finalExpressions, input->outputColumns());
    for (size_t i = 0; i < numGroupingKeys; ++i) {
      ColumnCP groupingKeyOutput = aggregate->outputColumns()[i];
      finalExpressions.push_back(nullUnlessLive(groupingKeyOutput));
    }
    for (size_t i = 0; i < wraps.size(); ++i) {
      finalExpressions.push_back(nullUnlessLive(wraps[i].finalExpression));
    }
    if (node->isLeft()) {
      ExprCP includeMarker = atBoundary(includeMarkerValue);
      if (valueIsLive != nullptr) {
        includeMarker = exprFactory_.makeAnd(includeMarker, valueIsLive);
      }
      finalExpressions.push_back(includeMarker);
    }
    return builder().make<Project>({
        child,
        std::move(finalExpressions),
        node->outputColumns(),
    });
  }

  // Builds the terminus shape from a fully-peeled Apply.
  NodeCP terminus(ApplyCP apply, NodeCP input, NodeCP body, ExprVector filter) {
    switch (apply->kind()) {
      case velox::core::JoinType::kInner:
        return terminusInner(apply, input, body, filter);
      case velox::core::JoinType::kLeft:
        return terminusLeft(apply, input, body, filter);
      case velox::core::JoinType::kLeftSemiProject:
        return terminusSemi(apply, input, body, filter);
      default:
        VELOX_NYI("Decorrelate: unexpected Apply.kind {}", apply->kind());
    }
  }

  // Adds `_include := true` to body. After LEFT JOIN it reads `true`
  // on real body rows and NULL on pad rows.
  // Wraps body in a Project exposing body cols absent from `excluded`
  // plus `_include := true`. After LEFT JOIN above this, the marker
  // reads `true` on real body rows and NULL on pad rows. Excluding
  // input cols keeps the join's right side disjoint from its left.
  NodeCP addIncludeMarkerToBody(
      NodeCP body,
      ColumnCP includeMarker,
      const ColumnVector& excluded) {
    PlanObjectSet excludedSet = PlanObjectSet::fromObjects(excluded);
    ExprVector exprs;
    ColumnVector outputColumns;
    exprs.reserve(body->outputColumns().size() + 1);
    outputColumns.reserve(body->outputColumns().size() + 1);
    for (ColumnCP column : body->outputColumns()) {
      if (!excludedSet.contains(column)) {
        exprs.push_back(column);
        outputColumns.push_back(column);
      }
    }
    exprs.push_back(builder().makeBoolean(true));
    outputColumns.push_back(includeMarker);

    return builder().make<Project>(
        {body, std::move(exprs), std::move(outputColumns)});
  }

  NodeCP
  terminusLeft(ApplyCP apply, NodeCP input, NodeCP body, ExprVector filter) {
    ColumnCP includeMarkerSource = makeIncludeSource(apply->includeMarker());
    NodeCP markedBody = addIncludeMarkerToBody(
        body, includeMarkerSource, input->outputColumns());

    if (!apply->enforceSingleRow()) {
      // Plain LEFT JOIN terminus: no per-outer cardinality assertion.
      JoinCondition::Split split = JoinCondition::splitEquiKeys(
          filter,
          PlanObjectSet::fromObjects(input->outputColumns()),
          PlanObjectSet::fromObjects(markedBody->outputColumns()));
      ColumnVector joinSources = apply->sourceColumns();
      joinSources.back() = includeMarkerSource;
      return builder().make<Join>({
          input,
          markedBody,
          velox::core::JoinType::kLeft,
          std::move(split.leftKeys),
          std::move(split.rightKeys),
          std::move(split.residual),
          /*nullAware=*/false,
          /*nullAsValue=*/false,
          apply->outputColumns(),
          std::move(joinSources),
      });
    }

    // ESR=true: wrap LEFT JOIN in EnforceDistinct on the per-row id
    // (from AssignUniqueId on input) so cardinality > 1 per outer
    // raises at runtime. Final Project strips the id so the output
    // matches Apply's contract.

    // Tag input rows with a fresh BIGINT id column.
    ColumnCP idColumn = makeIdColumn();
    NodeCP taggedInput = builder().make<AssignUniqueId>({input, idColumn});

    // Build LEFT JOIN; output carries taggedInput.cols ++ markedBody.cols
    // (i.e., input.cols + idColumn + body.cols + includeMarker).
    ColumnVector joinSources;
    joinSources.reserve(
        taggedInput->outputColumns().size() +
        markedBody->outputColumns().size());
    appendAll(joinSources, taggedInput->outputColumns());
    appendAll(joinSources, markedBody->outputColumns());
    ColumnVector joinOutput = taggedInput->outputColumns();
    joinOutput.reserve(joinSources.size());
    for (ColumnCP source : markedBody->outputColumns()) {
      if (source == includeMarkerSource) {
        joinOutput.push_back(apply->includeMarker());
        continue;
      }
      joinOutput.push_back(apply->outputForSource(source));
    }

    JoinCondition::Split split = JoinCondition::splitEquiKeys(
        filter,
        PlanObjectSet::fromObjects(taggedInput->outputColumns()),
        PlanObjectSet::fromObjects(markedBody->outputColumns()));
    NodeCP join = builder().make<Join>({
        taggedInput,
        markedBody,
        velox::core::JoinType::kLeft,
        std::move(split.leftKeys),
        std::move(split.rightKeys),
        std::move(split.residual),
        /*nullAware=*/false,
        /*nullAsValue=*/false,
        joinOutput,
        joinSources,
    });

    NodeCP enforced = enforceScalarSingleRow(join, idColumn);

    // Strip the id column. Final outputColumns match Apply's contract
    // (input.cols ++ body.cols ++ includeMarker). EnforceDistinct
    // passes through (incl. the id col); the Project here is the
    // column-prune that removes the id from the public output schema.
    ExprVector finalExprs;
    finalExprs.reserve(apply->outputColumns().size());
    appendAll(finalExprs, apply->outputColumns());
    return builder().make<Project>({
        enforced,
        std::move(finalExprs),
        apply->outputColumns(),
    });
  }

  NodeCP terminusInner(
      ApplyCP apply,
      NodeCP input,
      NodeCP body,
      const ExprVector& filter) {
    // A body that is one empty row contributes nothing to join, so the
    // Apply is its input.
    if (filter.empty() && Values::isSingleRowNoColumns(body)) {
      return input;
    }

    // Plain INNER JOIN: no cardinality assertion, no include marker. Body and
    // input columns are disjoint (correlation columns live on the Apply, not
    // in body output), so the output is input ++ body with no collision.
    JoinCondition::Split split = JoinCondition::splitEquiKeys(
        filter,
        PlanObjectSet::fromObjects(input->outputColumns()),
        PlanObjectSet::fromObjects(body->outputColumns()));
    return builder().make<Join>({
        input,
        body,
        velox::core::JoinType::kInner,
        std::move(split.leftKeys),
        std::move(split.rightKeys),
        std::move(split.residual),
        /*nullAware=*/false,
        /*nullAsValue=*/false,
        apply->outputColumns(),
        apply->sourceColumns(),
    });
  }

  // Aggregate peel for kLeftSemiProject:
  //   - body aggregate elidable → drop it, recurse against its input
  //   - inLhs != nullptr → Rule B-IN  (Cases 5b/6b/7b/8b)
  //   - inLhs == nullptr → Rule B-EXISTS (Cases 5a/6a/7a/8a)
  NodeCP aggregatePeelSemi(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    AggregationCP aggregate = body->as<Aggregation>();

    VELOX_NYI_CHECK(
        !aggregate->input()->is(NodeType::kGroupId),
        "Decorrelate: Aggregate peel for kLeftSemiProject over GROUPING "
        "SETS NYI");

    if (canElideBodyAggregate(node, aggregate, accumulatedFilter)) {
      return aggregatePeelSemiDropAggregate(
          node, input, aggregate, accumulatedFilter);
    }

    if (node->inLhs() != nullptr) {
      return aggregatePeelSemiIn(node, input, body, accumulatedFilter);
    }
    return aggregatePeelSemiExists(node, input, body, accumulatedFilter);
  }

  // Drops the body Aggregate and rewrites the Apply against its input.
  // Caller must have verified `canElideBodyAggregate`.
  NodeCP aggregatePeelSemiDropAggregate(
      ApplyCP node,
      NodeCP input,
      AggregationCP aggregate,
      ExprVector accumulatedFilter) {
    ColumnVector substitutionSource =
        prefix(aggregate->outputColumns(), aggregate->groupingKeys().size());

    ExprVector newFilter = exprFactory_.substitute(
        accumulatedFilter, substitutionSource, aggregate->groupingKeys());
    ExprCP newInBodyKey = substituteOrNull(
        exprFactory_,
        node->inBodyKey(),
        substitutionSource,
        aggregate->groupingKeys());

    NodeCP newBody = aggregate->input();
    ColumnVector innerCorrelations =
        recomputeCorrelations(newBody, input->outputColumns());

    ColumnVector innerOutputColumns;
    innerOutputColumns.reserve(input->outputColumns().size() + 1);
    appendAll(innerOutputColumns, input->outputColumns());
    innerOutputColumns.push_back(node->markColumn());

    NodeCP newApply = builder().make<Apply>({
        input,
        newBody,
        std::move(innerCorrelations),
        node->kind(),
        std::move(newFilter),
        node->enforceSingleRow(),
        node->markColumn(),
        node->inLhs(),
        newInBodyKey,
        /*includeMarker=*/nullptr,
        std::move(innerOutputColumns),
    });
    return rewrite(newApply);
  }

  // Aggregate peel for kLeftSemiProject in the EXISTS branch (Rule
  // B-EXISTS, Cases 5a/6a/7a/8a).
  //
  // Three branches, dispatched by (F_post presence, gby presence):
  //
  // - **Case 5a** (no F_post, empty gby): mark = TRUE per outer.
  //   Body is elided — scalar aggregates always emit one row, so
  //   EXISTS is unconditionally TRUE. Matches strict SQL; same
  //   trade-off as Translate's EXISTS-over-scalar-agg fold, which
  //   catches the common case earlier.
  //
  // - **Case 6a** (no F_post, non-empty gby): single Aggregate per
  //   `[rn]` with `bool_or(_include)` collapsing across gby groups.
  //   Drops the body's user aggregates (kSemi doesn't expose them).
  //   For unmatched outer (pad-only): bool_or({NULL}) → NULL →
  //   COALESCE → false. Matches strict SQL: gby on empty input → 0
  //   groups → EXISTS = false.
  //
  // - **Cases 7a / 8a** (F_post present): unified Stage 1 / Stage 2
  //   shape paralleling `aggregatePeelSemiIn`, with the equi-pair
  //   dropped from `combined` and the mark CASE reduced to two-state
  //   (no null-aware tri-state — EXISTS has no equi-pair to source
  //   NULL from). The `combined` bit is `COALESCE(F_post_subst,
  //   false)`. Path 1 (empty gby = 7a) emits one row per outer; mark
  //   = combined. Path 2 (non-empty gby = 8a) collapses gby groups
  //   per outer via `bool_or(combined) FILTER(_include)`.
  NodeCP aggregatePeelSemiExists(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    AggregationCP aggregate = body->as<Aggregation>();
    const size_t numGroupingKeys = aggregate->groupingKeys().size();

    auto [filterPreConjuncts, filterPostConjuncts] =
        splitFilterPreAndPost(accumulatedFilter, aggregate);

    // Case 5a: scalar agg with no HAVING. Per strict SQL, mark = TRUE
    // for every outer regardless of body content (scalar aggs always
    // emit one row → EXISTS sees that row → TRUE). The body is elided
    // — same trade-off as Translate's EXISTS-over-scalar-agg fold,
    // which catches the common case earlier. This handles the rare
    // shapes Translate's fold misses (e.g., bodies with a Sort/Window
    // operator above the Aggregate that breaks Translate's walker).
    if (filterPostConjuncts.empty() && numGroupingKeys == 0) {
      ExprVector finalExprs;
      finalExprs.reserve(input->outputColumns().size() + 1);
      appendAll(finalExprs, input->outputColumns());
      finalExprs.push_back(builder().makeBoolean(true));
      return builder().make<Project>({
          input,
          std::move(finalExprs),
          node->outputColumns(),
      });
    }

    AggregateRecovery recovery(builder(), exprFactory_);
    auto innerApply = buildAggregateInnerApply(
        input,
        aggregate,
        std::move(filterPreConjuncts),
        /*reuseRowId=*/true);
    NodeCP decorrelatedInner = rewrite(innerApply.apply);

    // Case 6a: non-empty gby with no HAVING. Single Aggregate per
    // [rn] with `bool_or(_include)` collapsing across gby groups.
    // Drops the body's user aggregates entirely — kSemi doesn't
    // expose them, and without F_post nothing else references them.
    if (filterPostConjuncts.empty()) {
      ColumnCP rawMark = Column::create(
          node->markColumn()->name(), node->markColumn()->value());

      AggregateCallVector aggregates;
      aggregates.reserve(1 + input->outputColumns().size());
      aggregates.push_back(recovery.makeBoolOr(innerApply.includeMarker));
      for (ColumnCP outerColumn : input->outputColumns()) {
        aggregates.push_back(makeArbitrary(outerColumn));
      }

      ColumnVector outputs;
      outputs.reserve(2 + input->outputColumns().size());
      outputs.push_back(innerApply.rowIdColumn);
      outputs.push_back(rawMark);
      appendAll(outputs, input->outputColumns());

      NodeCP agg = builder().make<Aggregation>({
          decorrelatedInner,
          ExprVector{innerApply.rowIdColumn},
          std::move(aggregates),
          std::move(outputs),
      });

      ExprCP markExpr =
          exprFactory_.makeCoalesce(rawMark, builder().makeBoolean(false));

      ExprVector finalExprs;
      finalExprs.reserve(input->outputColumns().size() + 1);
      appendAll(finalExprs, input->outputColumns());
      finalExprs.push_back(markExpr);
      return builder().make<Project>({
          agg,
          std::move(finalExprs),
          node->outputColumns(),
      });
    }

    // Cases 7a / 8a: F_post present. Stage 1 keeps user aggregates so
    // F_post can reference them (via wraps substitution). The
    // validator only applies here — 5a / 6a don't compute the user
    // aggregates at all, so the pure-outer-args concern is moot.
    AggregateRecovery::validateAggregateArgs(
        aggregate->aggregates(), node->correlationColumns());

    auto wraps = buildAggregateWraps(
        aggregate, numGroupingKeys, /*coalesceEmptyInput=*/false);

    AggregateCallVector stage1Aggregates = substituteAggregates(
        aggregate->aggregates(), innerApply.sources, innerApply.outputs);
    stage1Aggregates =
        recovery.rewriteCountStar(stage1Aggregates, innerApply.includeMarker);
    stage1Aggregates =
        recovery.addFilterCondition(stage1Aggregates, innerApply.includeMarker);
    for (ColumnCP outerColumn : input->outputColumns()) {
      stage1Aggregates.push_back(makeArbitrary(outerColumn));
    }
    ColumnCP padPresentColumn = nullptr;
    if (numGroupingKeys > 0) {
      padPresentColumn = Column::create(
          innerApply.includeMarker->name(), innerApply.includeMarker->value());
      stage1Aggregates.push_back(makeArbitrary(innerApply.includeMarker));
    }

    ExprVector stage1GroupingKeys;
    stage1GroupingKeys.reserve(1 + numGroupingKeys);
    stage1GroupingKeys.push_back(innerApply.rowIdColumn);
    appendAll(
        stage1GroupingKeys,
        exprFactory_.substitute(
            aggregate->groupingKeys(), innerApply.sources, innerApply.outputs));

    ColumnVector stage1OutputColumns;
    stage1OutputColumns.reserve(
        1 + numGroupingKeys + wraps.size() + input->outputColumns().size() +
        (padPresentColumn != nullptr ? 1 : 0));
    stage1OutputColumns.push_back(innerApply.rowIdColumn);
    for (size_t i = 0; i < numGroupingKeys; ++i) {
      stage1OutputColumns.push_back(aggregate->outputColumns()[i]);
    }
    for (const auto& wrap : wraps) {
      stage1OutputColumns.push_back(wrap.liftedOutput);
    }
    appendAll(stage1OutputColumns, input->outputColumns());
    if (padPresentColumn != nullptr) {
      stage1OutputColumns.push_back(padPresentColumn);
    }

    NodeCP stage1 = builder().make<Aggregation>({
        decorrelatedInner,
        std::move(stage1GroupingKeys),
        std::move(stage1Aggregates),
        std::move(stage1OutputColumns),
    });

    const Literal* falseLiteral = builder().makeBoolean(false);

    // combined: TRUE if no F_post, else COALESCE(F_post_subst, false).
    ExprCP combinedExpr = builder().makeBoolean(true);
    if (!filterPostConjuncts.empty()) {
      ColumnVector substitutionSource;
      ExprVector substitutionTarget;
      substitutionSource.reserve(wraps.size());
      substitutionTarget.reserve(wraps.size());
      for (size_t i = 0; i < wraps.size(); ++i) {
        substitutionSource.push_back(
            aggregate->outputColumns()[numGroupingKeys + i]);
        substitutionTarget.push_back(wraps[i].finalExpression);
      }
      ExprCP filterPostCombined = exprFactory_.andAll(filterPostConjuncts);
      ExprCP filterPostSubst = exprFactory_.substitute(
          filterPostCombined, substitutionSource, substitutionTarget);
      combinedExpr = exprFactory_.makeCoalesce(filterPostSubst, falseLiteral);
    }

    NodeCP finalInput;
    ExprCP markExpr;
    if (numGroupingKeys == 0) {
      // Path 1 — empty gby.
      markExpr = combinedExpr;
      finalInput = stage1;
    } else {
      // Path 2 — non-empty gby.
      ColumnCP combinedColumn =
          Column::create("_combined", combinedExpr->value());

      ExprVector stage15Expressions;
      ColumnVector stage15Outputs;
      const size_t stage15Width = 3 + input->outputColumns().size();
      stage15Expressions.reserve(stage15Width);
      stage15Outputs.reserve(stage15Width);
      stage15Expressions.push_back(innerApply.rowIdColumn);
      stage15Outputs.push_back(innerApply.rowIdColumn);
      stage15Expressions.push_back(padPresentColumn);
      stage15Outputs.push_back(padPresentColumn);
      for (ColumnCP outerColumn : input->outputColumns()) {
        stage15Expressions.push_back(outerColumn);
        stage15Outputs.push_back(outerColumn);
      }
      stage15Expressions.push_back(combinedExpr);
      stage15Outputs.push_back(combinedColumn);

      NodeCP stage15 = builder().make<Project>({
          stage1,
          std::move(stage15Expressions),
          std::move(stage15Outputs),
      });

      ColumnCP hasTrueColumn = Column::createBoolean("_has_true");

      AggregateCallVector boolOrs;
      boolOrs.reserve(1);
      boolOrs.push_back(recovery.makeBoolOr(combinedColumn));
      boolOrs = recovery.addFilterCondition(boolOrs, padPresentColumn);

      AggregateCallVector stage2Aggregates;
      stage2Aggregates.reserve(1 + input->outputColumns().size());
      appendAll(stage2Aggregates, boolOrs);
      for (ColumnCP outerColumn : input->outputColumns()) {
        stage2Aggregates.push_back(makeArbitrary(outerColumn));
      }

      ColumnVector stage2Outputs;
      stage2Outputs.reserve(2 + input->outputColumns().size());
      stage2Outputs.push_back(innerApply.rowIdColumn);
      stage2Outputs.push_back(hasTrueColumn);
      appendAll(stage2Outputs, input->outputColumns());

      NodeCP stage2 = builder().make<Aggregation>({
          stage15,
          ExprVector{innerApply.rowIdColumn},
          std::move(stage2Aggregates),
          std::move(stage2Outputs),
      });

      markExpr = exprFactory_.makeCoalesce(hasTrueColumn, falseLiteral);
      finalInput = stage2;
    }

    ExprVector finalExpressions;
    finalExpressions.reserve(input->outputColumns().size() + 1);
    appendAll(finalExpressions, input->outputColumns());
    finalExpressions.push_back(markExpr);

    return builder().make<Project>({
        finalInput,
        std::move(finalExpressions),
        node->outputColumns(),
    });
  }

  // Aggregate peel for kLeftSemiProject in the IN-pair branch (Rule
  // B-IN, Cases 5b/6b/7b/8b).
  //
  // Two paths, branched on `aggregate->groupingKeys().empty()`. Both
  // share Stage 1 — a lifted Aggregate that runs the body's user aggs
  // FILTER(_include) and carries the outer columns via arbitrary().
  // The IN equi pair becomes a per-row `combined` bit:
  //
  //   combined := [if F_post present: COALESCE(F_post_subst, false) AND]
  //               eq(inLhs, inBodyKey_subst)
  //
  // F_post coalesces to FALSE — a HAVING that fails or returns NULL
  // means the row does not contribute to the IN match.
  //
  // Path 1 (empty gby): Stage 1 emits one row per outer. Mark is
  // computed inline in the final Project from `combined` alone — no
  // pad-row short-circuit needed, because Stage 1's FILTER(_include)
  // makes user aggs evaluate over the empty set for unmatched outers,
  // so `inBodyKey_subst` already carries the SQL "agg over empty"
  // value (NULL for max, 0 for count, etc.) and the IN equi test runs
  // against that.
  //
  // Path 2 (non-empty gby): Stage 1 emits multiple rows per outer
  // (one per gby group). A Stage 1.5 Project computes `combined` per
  // group. Stage 2 collapses across groups per outer using two
  // bool_ors — `has_true = bool_or(combined)` and
  // `has_null = bool_or(combined IS NULL)` — both with
  // `FILTER(_include)` to discard the pad-row group. The mark CASE
  // then maps (has_true, has_null) to the tri-state IN result.
  //
  // `nullAware = false`: wrap the final mark with `COALESCE(mark,
  // false)` to collapse the NULL state to false.
  NodeCP aggregatePeelSemiIn(
      ApplyCP node,
      NodeCP input,
      NodeCP body,
      ExprVector accumulatedFilter) {
    AggregationCP aggregate = body->as<Aggregation>();
    const size_t numGroupingKeys = aggregate->groupingKeys().size();

    auto [filterPreConjuncts, filterPostConjuncts] =
        splitFilterPreAndPost(accumulatedFilter, aggregate);

    // Validator (same as Rule A): pure-outer aggregates need
    // outer-scope-collapse semantics not modeled here.
    AggregateRecovery::validateAggregateArgs(
        aggregate->aggregates(), node->correlationColumns());

    auto wraps = buildAggregateWraps(
        aggregate, numGroupingKeys, /*coalesceEmptyInput=*/false);

    AggregateRecovery recovery(builder(), exprFactory_);
    auto innerApply = buildAggregateInnerApply(
        input,
        aggregate,
        std::move(filterPreConjuncts),
        /*reuseRowId=*/true);
    NodeCP decorrelatedInner = rewrite(innerApply.apply);

    // Stage 1 Aggregate:
    //   groupingKeys = [rowId, original gby...]
    //   aggregates   = user aggs FILTER(_include)
    //                + arbitrary(L.col) for each outer col
    //                + arbitrary(_include) AS padPresent   [Path 2 only]
    AggregateCallVector stage1Aggregates = substituteAggregates(
        aggregate->aggregates(), innerApply.sources, innerApply.outputs);
    stage1Aggregates =
        recovery.rewriteCountStar(stage1Aggregates, innerApply.includeMarker);
    stage1Aggregates =
        recovery.addFilterCondition(stage1Aggregates, innerApply.includeMarker);
    for (ColumnCP outerColumn : input->outputColumns()) {
      stage1Aggregates.push_back(makeArbitrary(outerColumn));
    }
    // Pad-present marker: needed only by Path 2's Stage 2 FILTER.
    // For Path 1 the mark CASE consumes `inBodyKey_subst` directly,
    // which already encodes the unmatched-outer case via FILTER(_include)
    // on the user aggs.
    ColumnCP padPresentColumn = nullptr;
    if (numGroupingKeys > 0) {
      padPresentColumn = Column::create(
          innerApply.includeMarker->name(), innerApply.includeMarker->value());
      stage1Aggregates.push_back(makeArbitrary(innerApply.includeMarker));
    }

    ExprVector stage1GroupingKeys;
    stage1GroupingKeys.reserve(1 + numGroupingKeys);
    stage1GroupingKeys.push_back(innerApply.rowIdColumn);
    appendAll(
        stage1GroupingKeys,
        exprFactory_.substitute(
            aggregate->groupingKeys(), innerApply.sources, innerApply.outputs));

    ColumnVector stage1OutputColumns;
    stage1OutputColumns.reserve(
        1 + numGroupingKeys + wraps.size() + input->outputColumns().size() +
        (padPresentColumn != nullptr ? 1 : 0));
    stage1OutputColumns.push_back(innerApply.rowIdColumn);
    for (size_t i = 0; i < numGroupingKeys; ++i) {
      stage1OutputColumns.push_back(aggregate->outputColumns()[i]);
    }
    for (const auto& wrap : wraps) {
      stage1OutputColumns.push_back(wrap.liftedOutput);
    }
    appendAll(stage1OutputColumns, input->outputColumns());
    if (padPresentColumn != nullptr) {
      stage1OutputColumns.push_back(padPresentColumn);
    }

    NodeCP stage1 = builder().make<Aggregation>({
        decorrelatedInner,
        std::move(stage1GroupingKeys),
        std::move(stage1Aggregates),
        std::move(stage1OutputColumns),
    });

    // Substitute agg-result columns in `inBodyKey` and `F_post` with
    // their post-COALESCE expressions so the mark evaluates over the
    // SQL "agg over empty" values when applicable. Same mechanism as
    // Rule A's F_post substitution.
    ColumnVector substitutionSource;
    ExprVector substitutionTarget;
    substitutionSource.reserve(wraps.size());
    substitutionTarget.reserve(wraps.size());
    for (size_t i = 0; i < wraps.size(); ++i) {
      substitutionSource.push_back(
          aggregate->outputColumns()[numGroupingKeys + i]);
      substitutionTarget.push_back(wraps[i].finalExpression);
    }
    ExprCP inBodyKeySubst = exprFactory_.substitute(
        node->inBodyKey(), substitutionSource, substitutionTarget);

    const Literal* falseLiteral = builder().makeBoolean(false);

    ExprCP equiPair = exprFactory_.makeEq(node->inLhs(), inBodyKeySubst);
    ExprCP combinedExpr = equiPair;
    if (!filterPostConjuncts.empty()) {
      ExprCP filterPostCombined = exprFactory_.andAll(filterPostConjuncts);
      ExprCP filterPostSubst = exprFactory_.substitute(
          filterPostCombined, substitutionSource, substitutionTarget);
      ExprCP havingCoalesced =
          exprFactory_.makeCoalesce(filterPostSubst, falseLiteral);
      combinedExpr = exprFactory_.makeAnd(havingCoalesced, equiPair);
    }

    const Literal* trueLiteral = builder().makeBoolean(true);
    const Literal* nullBoolLiteral =
        builder().makeNull(toType(velox::BOOLEAN()));

    NodeCP finalInput;
    ExprCP markExpr;
    if (numGroupingKeys == 0) {
      // ===== Path 1 — empty gby =====
      //
      // Single Aggregate; mark inline:
      //   IF(combined, true, IF(combined IS NULL, NULL, false))
      ExprCP combinedIsNull = exprFactory_.makeIsNull(combinedExpr);
      markExpr = exprFactory_.makeIf(
          combinedExpr,
          trueLiteral,
          exprFactory_.makeIf(combinedIsNull, nullBoolLiteral, falseLiteral));
      finalInput = stage1;
    } else {
      // ===== Path 2 — non-empty gby =====
      //
      // Stage 1.5 Project: per-(rn, gby) combined bit + carry-through
      // (rowId, padPresent, L.cols). Stage 2 aggregates over [rowId].
      ColumnCP combinedColumn =
          Column::create("_combined", combinedExpr->value());

      ExprVector stage15Expressions;
      ColumnVector stage15Outputs;
      const size_t stage15Width = 3 + input->outputColumns().size();
      stage15Expressions.reserve(stage15Width);
      stage15Outputs.reserve(stage15Width);

      stage15Expressions.push_back(innerApply.rowIdColumn);
      stage15Outputs.push_back(innerApply.rowIdColumn);
      stage15Expressions.push_back(padPresentColumn);
      stage15Outputs.push_back(padPresentColumn);
      for (ColumnCP outerColumn : input->outputColumns()) {
        stage15Expressions.push_back(outerColumn);
        stage15Outputs.push_back(outerColumn);
      }
      stage15Expressions.push_back(combinedExpr);
      stage15Outputs.push_back(combinedColumn);

      NodeCP stage15 = builder().make<Project>({
          stage1,
          std::move(stage15Expressions),
          std::move(stage15Outputs),
      });

      // Stage 2: bool_or(combined) and bool_or(combined IS NULL), both
      // FILTER(_include); + arbitrary(L.cols).
      ColumnCP hasTrueColumn = Column::createBoolean("_has_true");
      ColumnCP hasNullColumn = Column::createBoolean("_has_null");

      AggregateCallVector boolOrs;
      boolOrs.reserve(2);
      boolOrs.push_back(recovery.makeBoolOr(combinedColumn));
      boolOrs.push_back(
          recovery.makeBoolOr(exprFactory_.makeIsNull(combinedColumn)));
      boolOrs = recovery.addFilterCondition(boolOrs, padPresentColumn);

      AggregateCallVector stage2Aggregates;
      stage2Aggregates.reserve(2 + input->outputColumns().size());
      appendAll(stage2Aggregates, boolOrs);
      for (ColumnCP outerColumn : input->outputColumns()) {
        stage2Aggregates.push_back(makeArbitrary(outerColumn));
      }

      ColumnVector stage2Outputs;
      stage2Outputs.reserve(3 + input->outputColumns().size());
      stage2Outputs.push_back(innerApply.rowIdColumn);
      stage2Outputs.push_back(hasTrueColumn);
      stage2Outputs.push_back(hasNullColumn);
      appendAll(stage2Outputs, input->outputColumns());

      NodeCP stage2 = builder().make<Aggregation>({
          stage15,
          ExprVector{innerApply.rowIdColumn},
          std::move(stage2Aggregates),
          std::move(stage2Outputs),
      });

      // Mark CASE: IF(COALESCE(has_true, false), true,
      //               IF(has_null, NULL, false))
      ExprCP hasTrueCoalesced =
          exprFactory_.makeCoalesce(hasTrueColumn, falseLiteral);
      markExpr = exprFactory_.makeIf(
          hasTrueCoalesced,
          trueLiteral,
          exprFactory_.makeIf(hasNullColumn, nullBoolLiteral, falseLiteral));
      finalInput = stage2;
    }

    // `nullAware = false`: collapse the NULL mark state to false.
    if (!node->nullAware()) {
      markExpr = exprFactory_.makeCoalesce(markExpr, falseLiteral);
    }

    // Final Project: input.cols ++ markColumn.
    ExprVector finalExpressions;
    finalExpressions.reserve(input->outputColumns().size() + 1);
    appendAll(finalExpressions, input->outputColumns());
    finalExpressions.push_back(markExpr);

    return builder().make<Project>({
        finalInput,
        std::move(finalExpressions),
        node->outputColumns(),
    });
  }

  // Terminus for kLeftSemiProject. Builds a Join with
  // joinType=kLeftSemiProject; the markColumn flows through Apply's
  // outputColumns to the Join's outputColumns. For IN, the
  // (inLhs, inBodyKey) pair seeds the Join's equi-keys; any equi
  // conjuncts in `filter` that partition cleanly left/right become
  // additional equi-keys, the rest stays in the Join's filter.
  NodeCP
  terminusSemi(ApplyCP apply, NodeCP input, NodeCP body, ExprVector filter) {
    ExprVector leftKeys;
    ExprVector rightKeys;
    if (apply->inLhs() != nullptr) {
      // Equi-keys must each resolve on a single join side. A body key that
      // reads outer columns cannot be one.
      if (apply->inBodyKey()->columns().containsAny(input->outputColumns())) {
        return inMarkWithOuterKey(apply, input, body, std::move(filter));
      }
      leftKeys.push_back(apply->inLhs());
      rightKeys.push_back(apply->inBodyKey());
    }
    JoinCondition::Split split = JoinCondition::splitEquiKeys(
        filter,
        PlanObjectSet::fromObjects(input->outputColumns()),
        PlanObjectSet::fromObjects(body->outputColumns()));
    // Null-aware semantics apply only to the IN equality. Keep
    // correlation equi-conditions in the residual so they execute
    // under standard `=`.
    //
    // A correlation repeating the IN equality makes the IN an EXISTS: the body
    // holds only rows equal to the left side, so neither the repeated
    // predicate nor a null-aware key is needed.
    bool repeatsInEquality = false;
    if (apply->nullAware()) {
      for (size_t i = 0; i < split.leftKeys.size(); ++i) {
        if (split.leftKeys[i] == apply->inLhs() &&
            split.rightKeys[i] == apply->inBodyKey()) {
          repeatsInEquality = true;
          continue;
        }
        split.residual.push_back(
            exprFactory_.makeEq(split.leftKeys[i], split.rightKeys[i]));
      }
    } else {
      appendAll(leftKeys, split.leftKeys);
      appendAll(rightKeys, split.rightKeys);
    }
    return builder().make<Join>({
        input,
        body,
        velox::core::JoinType::kLeftSemiProject,
        std::move(leftKeys),
        std::move(rightKeys),
        std::move(split.residual),
        apply->nullAware() && !repeatsInEquality,
        /*nullAsValue=*/false,
        apply->outputColumns(),
    });
  }

  // Builds the three-valued mark of an IN whose body key reads outer columns.
  //
  // A deterministic key that reads no body column has one value per outer row,
  // so the mark is the comparison when the body has a row the filter accepts,
  // else FALSE. Otherwise each outer row is LEFT joined to the body rows the
  // filter accepts, and the comparisons are reduced to one mark per outer row.
  NodeCP inMarkWithOuterKey(
      ApplyCP apply,
      NodeCP input,
      NodeCP body,
      ExprVector filter) {
    ExprCP comparison = exprFactory_.makeEq(apply->inLhs(), apply->inBodyKey());

    if (!apply->inBodyKey()->columns().containsAny(body->outputColumns()) &&
        !apply->inBodyKey()->containsNonDeterministic()) {
      ColumnCP bodyHasRow = makeMarkColumn("_in_body_has_row");
      NodeCP semi = rewrite(makeSemiLeg(
          input,
          body,
          std::move(filter),
          bodyHasRow,
          /*inLhs=*/nullptr,
          /*inBodyKey=*/nullptr));
      return projectApplyMark(
          apply,
          semi,
          exprFactory_.makeIf(
              bodyHasRow, comparison, builder().makeBoolean(false)));
    }

    SemiJoinChainHead chain =
        makeSemiJoinChainHead(input, body, std::move(filter));
    ApplyCP leftApply = chain.leftApply->as<Apply>();
    ExprVector leftOutputs;
    appendAll(leftOutputs, leftApply->outputColumns());
    return collapseToInMark(
        apply,
        rewrite(chain.leftApply),
        chain.outerRowId,
        chain.leftIncludeMarker,
        exprFactory_.substitute(
            comparison, leftApply->sourceColumns(), leftOutputs));
  }

  // Creates a fresh BIGINT column intended to hold a per-row distinct
  // value (AssignUniqueId output, Window row_number output, ...). NDV
  // is set to max to convey "unique"; the planner treats this as
  // each-row-distinct.
  static ColumnCP makeIdColumn(std::string_view name = "__rownum") {
    Value value(toType(velox::BIGINT()), std::numeric_limits<float>::max());
    return Column::create(name, value);
  }

  // Creates a fresh `_include` BOOLEAN column for an Apply's
  // includeMarker. See `Apply::Key::includeMarker`.
  static ColumnCP makeIncludeColumn() {
    return Column::createBoolean("_include");
  }

  // Creates the input identity for a join's null-extended marker under the
  // output marker's emitted name.
  static ColumnCP makeIncludeSource(ColumnCP output) {
    return Column::createForSymbol(
        toName(output->outputName()),
        Value(toType(velox::BOOLEAN()), /*cardinality=*/2));
  }

  // Wraps `input` in an `EnforceDistinct` that asserts at most one row
  // per `perOuterId`, raising SQL's "scalar subquery returned multiple
  // rows" error otherwise.
  NodeCP enforceScalarSingleRow(NodeCP input, ColumnCP perOuterId) {
    return builder().make<EnforceDistinct>({
        input,
        ExprVector{perOuterId},
        toName("Scalar sub-query has returned multiple rows"),
    });
  }

  // Constructs an `arbitrary(arg)` aggregate. Used for outer-column
  // carry-through in the Aggregate peel: each outer column contributes
  // a constant value within an `rowId` group (one row per outer), so
  // `arbitrary` picks that value. Output type matches the argument's
  // type; intermediate accumulator type same; output NDV (number of
  // distinct values) inherits the argument's NDV — `arbitrary(x)`
  // ranges over x's distinct values, not a single value.
  const optimizer::Aggregate* makeArbitrary(ExprCP argument) {
    const auto& arbitraryName = queryCtx()->functionRegistry().arbitrary();
    VELOX_USER_CHECK(
        arbitraryName.has_value(),
        "Decorrelate outer-column carry-through requires arbitrary "
        "registered via FunctionRegistry::registerArbitrary");
    const std::string& nameStr = *arbitraryName;

    ExprVector arguments{argument};
    Name aggregateName = toName(nameStr);
    // Output value mirrors the argument: same type, same NDV.
    Value value(argument->value().type, argument->value().cardinality);

    const auto& metadata = velox::exec::getAggregateFunctionMetadata(nameStr);
    FunctionSet functions;
    if (metadata.ignoreDuplicates) {
      functions = functions | FunctionSet::kIgnoreDuplicatesAggregate;
    }
    if (metadata.orderSensitive) {
      functions = functions | FunctionSet::kOrderSensitiveAggregate;
    }
    // For `arbitrary`, intermediate accumulator type equals the input
    // type (it just holds one value).
    TypeCP intermediateType = argument->value().type;

    return builder().makeAggregate(
        aggregateName,
        value,
        std::move(arguments),
        functions,
        /*isDistinct=*/false,
        /*condition=*/nullptr,
        intermediateType,
        /*orderKeys=*/{},
        /*orderTypes=*/{});
  }

  ExprFactory exprFactory_;
  ExprSimplifier simplifier_;
  NodeSimplifier nodeSimplifier_;
};

} // namespace

NodeCP DecorrelatePass::run(
    NodeCP root,
    Builder& builder,
    velox::core::ExpressionEvaluator& evaluator) {
  Decorrelator rewriter(builder, evaluator);
  return rewriter.rewrite(root);
}

} // namespace facebook::axiom::optimizer
