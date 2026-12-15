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

#include "axiom/optimizer/PushdownAndPrunePass.h"

#include "axiom/optimizer/PrecomputeProjections.h"
#include "axiom/optimizer/ProjectionPlacement.h"

#include "axiom/optimizer/ColumnAccess.h"
#include "axiom/optimizer/JoinPredicatePlacement.h"
#include "axiom/optimizer/MarkFilterFusion.h"
#include "axiom/optimizer/OuterJoinReduction.h"
#include "axiom/optimizer/PlanSubstitutions.h"
#include "axiom/optimizer/ToSubfield.h"

#include "axiom/optimizer/TableAccessHandle.h"
#include "axiom/optimizer/VectorIndexSearch.h"

#include <limits>
#include <optional>

#include "axiom/optimizer/AppendAll.h"
#include "axiom/optimizer/ExprFactory.h"
#include "axiom/optimizer/ExprSimplifier.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/ImpliedFilters.h"
#include "axiom/optimizer/NodeRewriter.h"
#include "axiom/optimizer/NodeSimplifier.h"
#include "axiom/optimizer/PlanUtils.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {
namespace {

// Per-call state for the pushdown visitor.
struct PushdownContext {
  // In collection mode, the visitor records predicates guaranteed by this
  // subtree without changing the plan or consulting a connector.
  bool collectingFilters{false};
  PlanObjectSet requestedFilterColumns;
  ExprVector collectedFilters;

  // True if replacing multiple rows that are identical after pruning with one
  // cannot affect consumers above. Distinct emitted rows and the difference
  // between zero and one row remain significant.
  bool mayDropDuplicates{false};

  // Conjuncts collected from the path above this node that the visitor
  // will try to push further down.
  ExprVector pending;

  // Columns the consumer above this node actually reads. Used to narrow
  // each node's `outputColumns` (and to drop unused exprs / aggregates
  // / window functions / leg columns). Seeded at the root with
  // `root->outputColumns()` so the root's output schema is preserved.
  // Includes columns referenced by `pending` (they must survive to where
  // a conjunct lands).
  PlanObjectSet required;

  // Columns that consumers strictly above this node read, not counting the
  // conjuncts in `pending`. A conjunct in `pending` that ends up in a Filter
  // above this node reads its rows too; `blockAt` adds those columns back for
  // its callback. Paths that do not refine this set default to `required`,
  // which can keep a mark, a Sort, a TopN or a column that is not needed but
  // never drops one that is.
  PlanObjectSet requiredAbove;

  // Per-partition row cap implied by a `Limit` or `TopN` directly above a
  // ranking `Window`: it keeps at most `offset + count` rows overall, so no
  // partition can contribute more than that many. Set only for that immediate
  // parent-child pair.
  std::optional<int32_t> rankLimit;

  // Set when the consumer lists its own output columns, so a `Scan` below may
  // leave the columns only a refused conjunct reads in its output rather than
  // adding a `Project` to drop them.
  bool consumerDropsExtraColumns{false};

  // `Column*`s for which an ancestor drops every row holding NULL (derived
  // from default-null-behavior equi-keys of an ancestor inner join). A node
  // passes a column to its input only when removing the input rows where it
  // is NULL removes only output rows where it is NULL and leaves the other
  // output rows unchanged. A TopN or a Window over all rows fails this: its
  // other output rows read the removed rows. Never inserted into the plan.
  PlanObjectSet nonNullColumns;

  // Maps expressions to equivalent replacements established in this subtree.
  // Parents apply these while rebuilding. Each replacement must be evaluable
  // from the rewritten subtree's output columns.
  PlanSubstitutions outputSubstitutions;

  // Columns computed below this node for a consumer above, minted here
  // because the node keeps its rows. Each is computed from the node's input
  // columns, so reading one reads the node's rows. Set by the rewrite wrapper
  // for the node this context is handed to.
  PlanObjectSet mintedColumns;
};

// Applies a column-to-column substitution. Other substitutions cannot appear
// in a ColumnVector and leave the column unchanged.
ColumnCP rewriteColumn(
    ExprFactory& exprs,
    ColumnCP column,
    const PlanSubstitutions& substitutions) {
  ExprCP rewritten = substitutions.apply(column, exprs);
  return rewritten->isColumn() ? rewritten->as<Column>() : column;
}

// Replaces columns according to `substitutions`.
PlanObjectSet rewriteColumnSet(
    ExprFactory& exprs,
    const PlanObjectSet& columns,
    const PlanSubstitutions& substitutions) {
  PlanObjectSet result;
  columns.forEach<Column>([&](ColumnCP column) {
    result.add(rewriteColumn(exprs, column, substitutions));
  });
  return result;
}

// Returns the columns that reading 'columns' needs once 'substitutions' replace
// them: a column replaced by an expression needs the expression's columns.
PlanObjectSet rewriteRequiredColumns(
    ExprFactory& exprs,
    const PlanObjectSet& columns,
    const PlanSubstitutions& substitutions) {
  PlanObjectSet result;
  columns.forEach<Column>([&](ColumnCP column) {
    result.unionColumns(substitutions.apply(column, exprs));
  });
  return result;
}

// Splits `expressions` by whether each one's column set overlaps
// `columns`. Returns `{noOverlap, overlap}`.
std::pair<ExprVector, ExprVector> partition(
    const ExprVector& expressions,
    const PlanObjectSet& columns) {
  ExprVector noOverlap;
  ExprVector overlap;
  for (ExprCP expression : expressions) {
    if (expression->columns().hasIntersection(columns)) {
      overlap.push_back(expression);
    } else {
      noOverlap.push_back(expression);
    }
  }
  return {std::move(noOverlap), std::move(overlap)};
}

// A nondeterministic conjunct may not cross a node whose output row count
// differs from its input's: one evaluation on either side of the node stands
// in for a different number of evaluations on the other, which admits a
// different set of rows.
void blockNondeterministic(ExprVector& pushable, ExprVector& blocked) {
  std::erase_if(pushable, [&](ExprCP conjunct) {
    if (!conjunct->containsNonDeterministic()) {
      return false;
    }
    blocked.push_back(conjunct);
    return true;
  });
}

// A single-ranking-function `Window` that a specialized ranking node can
// replace, with the per-partition row cap that applies to it.
struct RankFusion {
  // The conjunct consumed as the cap, or null when the cap came from a bound
  // above the Window or there is no cap.
  ExprCP consumedPredicate;
  // The part of a consumed predicate that does not constrain the upper bound.
  ExprCP remainingPredicate;
  // The window function's output column (the rank value).
  ColumnCP rankColumn;
  velox::core::TopNRowNumberNode::RankFunction rankFunction;
  // Per-partition row cap; absent only for an unordered row_number with no
  // bound.
  std::optional<int32_t> limit;
};

std::optional<RankFusion> rankFusionFromPredicate(
    ExprCP predicate,
    ColumnCP rankColumn,
    velox::core::TopNRowNumberNode::RankFunction rankFunction,
    const FunctionNames& names,
    ExprFactory& exprs) {
  if (!predicate->is(PlanType::kCallExpr)) {
    return std::nullopt;
  }
  const Call* comparison = predicate->as<Call>();
  const Name name = comparison->name();
  if (name != names.lte && name != names.lt && name != names.equality &&
      name != names.between) {
    return std::nullopt;
  }

  const auto& args = comparison->args();
  if (args[0] != rankColumn) {
    return std::nullopt;
  }

  ExprCP remainingPredicate{nullptr};
  int64_t bound;
  if (name == names.between && args[1]->is(PlanType::kLiteralExpr) &&
      args[2]->is(PlanType::kLiteralExpr)) {
    const int64_t lower = integerValue(&args[1]->as<Literal>()->literal());
    bound = integerValue(&args[2]->as<Literal>()->literal());
    if (lower > 1) {
      remainingPredicate = exprs.makeGreaterThanOrEqual(rankColumn, args[1]);
    }
  } else if (name != names.between && args[1]->is(PlanType::kLiteralExpr)) {
    bound = integerValue(&args[1]->as<Literal>()->literal());
  } else {
    return std::nullopt;
  }

  int64_t limit;
  if ((name == names.lte || name == names.between) && bound > 0) {
    limit = bound;
  } else if (name == names.lt && bound > 1) {
    limit = bound - 1;
  } else if (name == names.equality && bound == 1) {
    limit = 1;
  } else {
    return std::nullopt;
  }
  if (limit > std::numeric_limits<int32_t>::max()) {
    return std::nullopt;
  }
  return RankFusion{
      predicate,
      remainingPredicate,
      rankColumn,
      rankFunction,
      static_cast<int32_t>(limit)};
}

// Returns the specialization for a single ranking function (row_number / rank /
// dense_rank), taking its cap from a 'pending' conjunct on the rank column or
// from 'rankLimit'.
std::optional<RankFusion> detectRankFusion(
    const Window* node,
    const ExprVector& pending,
    std::optional<int32_t> rankLimit,
    const FunctionNames& names,
    ExprFactory& exprs) {
  if (node->functions().size() != 1) {
    return std::nullopt;
  }
  const ExprCP call = node->functions()[0].call;
  if (!call->is(PlanType::kCallExpr)) {
    return std::nullopt;
  }
  const Name functionName = call->as<Call>()->name();
  velox::core::TopNRowNumberNode::RankFunction rankFunction;
  if (functionName == names.rowNumber) {
    rankFunction = velox::core::TopNRowNumberNode::RankFunction::kRowNumber;
  } else if (functionName == names.rank) {
    rankFunction = velox::core::TopNRowNumberNode::RankFunction::kRank;
  } else if (functionName == names.denseRank) {
    rankFunction = velox::core::TopNRowNumberNode::RankFunction::kDenseRank;
  } else {
    return std::nullopt;
  }

  const size_t numInputColumns = node->input()->outputColumns().size();
  const ColumnCP rankColumn = node->outputColumns()[numInputColumns];

  // An unordered rank / dense_rank ties every row of a partition at rank 1,
  // which no specialized node computes.
  const bool ordered = !node->orderKeys().empty();
  if (!ordered &&
      rankFunction !=
          velox::core::TopNRowNumberNode::RankFunction::kRowNumber) {
    return std::nullopt;
  }

  for (ExprCP conjunct : pending) {
    if (auto fusion = rankFusionFromPredicate(
            conjunct, rankColumn, rankFunction, names, exprs)) {
      return fusion;
    }
  }

  if (ordered) {
    // A `Limit` above bounds every partition just as a rank predicate would.
    if (rankLimit.has_value()) {
      return RankFusion{/*consumedPredicate=*/nullptr,
                        /*remainingPredicate=*/nullptr,
                        rankColumn,
                        rankFunction,
                        rankLimit};
    }
    // An unbounded ordered ranking still has to sort each partition.
    return std::nullopt;
  }
  // An unordered row_number numbers rows as they arrive, so it specializes with
  // or without a bound.
  return RankFusion{/*consumedPredicate=*/nullptr,
                    /*remainingPredicate=*/nullptr,
                    rankColumn,
                    rankFunction,
                    /*limit=*/std::nullopt};
}

// With no ORDER BY every row of a partition ties, so `rank` and `dense_rank`
// are 1 for every row. Returns that column when 'node' computes such a
// constant ranking, else null.
ColumnCP constantRankColumn(const Window* node, const FunctionNames& names) {
  if (!node->orderKeys().empty() || node->functions().size() != 1) {
    return nullptr;
  }
  const ExprCP call = node->functions()[0].call;
  if (!call->is(PlanType::kCallExpr)) {
    return nullptr;
  }
  const Name name = call->as<Call>()->name();
  if (name != names.rank && name != names.denseRank) {
    return nullptr;
  }
  return node->outputColumns()[node->input()->outputColumns().size()];
}

// True when 'conjunct' compares 'rankColumn' with a literal and holds for a
// rank of 1 — with the rank constant, the predicate selects every row. Only
// (column, literal) order is matched: `Builder` canonicalizes a reversible
// comparison to put the literal second.
bool holdsAtRankOne(
    ExprCP conjunct,
    ColumnCP rankColumn,
    const FunctionNames& names) {
  if (!conjunct->is(PlanType::kCallExpr)) {
    return false;
  }
  const Call* comparison = conjunct->as<Call>();
  const Name name = comparison->name();
  if (name != names.equality && name != names.lt && name != names.lte &&
      name != names.gt && name != names.gte) {
    return false;
  }

  if (comparison->args()[0] != rankColumn ||
      !comparison->args()[1]->is(PlanType::kLiteralExpr)) {
    return false;
  }

  const int64_t bound = integerValue(&comparison->literalAt(1));
  if (name == names.equality) {
    return bound == 1;
  }
  if (name == names.lt) {
    return 1 < bound;
  }
  if (name == names.lte) {
    return 1 <= bound;
  }
  if (name == names.gt) {
    return 1 > bound;
  }
  if (name == names.gte) {
    return 1 >= bound;
  }
  return false;
}

// Top-down filter pushdown visitor. Every node kind is overridden
// explicitly so each kind decides whether and how to propagate pending
// conjuncts.

class Pushdown : public NodeRewriter<PushdownContext> {
 public:
  Pushdown(
      Builder& builder,
      const Schema& schema,
      velox::core::ExpressionEvaluator& evaluator,
      const OptimizerSession& session,
      PushdownAndPrunePass::ConnectorPushdown connectorPushdown,
      const ColumnVector& outputColumns)
      : NodeRewriter(builder),
        schema_(schema),
        exprs_(builder),
        evaluator_(evaluator),
        session_(session),
        connectorPushdown_(connectorPushdown),
        simplifier_(builder, evaluator),
        nodeSimplifier_(builder, simplifier_) {
    // The query returns these, so they are read whole however narrowly an
    // expression below reads them.
    for (ColumnCP column : outputColumns) {
      access_.add(column);
    }
  }

  using NodeRewriter::rewrite;

  // Records what each node reads on the way down, so that a node producing a
  // column is reached after the consumers whose paths it extends, and a Scan
  // sees the finished access when it negotiates with its connector. Moves the
  // computation of expressions down as candidates.
  NodeCP rewrite(NodeCP node, PushdownContext& context) override {
    if (context.collectingFilters) {
      collectFilters(node, context);
      return node;
    }
    access_.add(*node);
    // A Filter dissolves into the pending conjuncts, so what reaches it
    // reaches its input.
    if (node->is(NodeType::kFilter)) {
      placement_.forwardToInput(node, context.required);
      return narrowed(NodeRewriter::rewrite(node, context), context);
    }
    // 'context' is also the parent's view of this edge; the changes below are
    // for this node's own rewrite.
    const PlanObjectSet parentRequired = context.required;
    const PlanObjectSet parentRequiredAbove = context.requiredAbove;
    ProjectionPlacement::Placement placed = placement_.place(
        node, passThroughOf(node, context), rewriteContext(context));
    context.mintedColumns = placed.minted;
    NodeCP rewritten = NodeRewriter::rewrite(node, context);
    // A rewrite that does not choose its outputs leaves what moved below the
    // node unread.
    placement_.takeMovedBelow(node);
    const auto outputs = placed.movedForConsumers.empty()
        ? PlanObjectSet{}
        : PlanObjectSet::fromObjects(rewritten->outputColumns());
    for (ExprCP expr : placed.movedForConsumers) {
      ExprCP rewrittenExpr = context.outputSubstitutions.apply(expr, exprs_);
      VELOX_CHECK(
          outputs.containsColumns(rewrittenExpr),
          "A node must output the columns an expression that moved below it reads: {}",
          rewrittenExpr->toString());
      placed.exposed.unionColumns(rewrittenExpr);
    }
    // What the parent reads of 'node' once its candidates are placed.
    context.required = parentRequired;
    context.requiredAbove = parentRequiredAbove;
    rewriteContext(context).require(placed.dropped, placed.exposed);
    NodeCP result = materializeStopping(
        rewritten, placed.stopping, context.required, context);
    return narrowed(result, context);
  }

 protected:
  // Predicates guaranteed by each join input and by the join output.
  struct CollectedJoinFilters {
    ExprVector leftInput;
    ExprVector rightInput;
    ExprVector output;
  };

  static void appendDistinct(
      ExprVector& destination,
      const ExprVector& source) {
    PlanObjectSet seen = PlanObjectSet::fromObjects(destination);
    for (ExprCP expression : source) {
      if (!seen.contains(expression)) {
        destination.push_back(expression);
        seen.add(expression);
      }
    }
  }

  static void appendDistinct(ExprVector& destination, ExprCP expression) {
    if (std::find(destination.begin(), destination.end(), expression) ==
        destination.end()) {
      destination.push_back(expression);
    }
  }

  // Runs one read-only collection walk and returns its response.
  ExprVector collectGuaranteedFilters(NodeCP node, PlanObjectSet requested) {
    PushdownContext context;
    context.collectingFilters = true;
    context.requestedFilterColumns = std::move(requested);
    rewrite(node, context);
    return std::move(context.collectedFilters);
  }

  void collectThroughInput(NodeCP input, PushdownContext& context) {
    PlanObjectSet requested;
    for (ColumnCP column : input->outputColumns()) {
      if (context.requestedFilterColumns.contains(column)) {
        requested.add(column);
      }
    }
    context.collectedFilters =
        collectGuaranteedFilters(input, std::move(requested));
  }

  // Produces every requested output-column combination for a filter whose
  // input columns may each have multiple aliases.
  static std::vector<ExprFactory::ExprSubstitution> aliasSubstitutions(
      ExprCP filter,
      const folly::F14FastMap<ColumnCP, ColumnVector>& outputAliases) {
    std::vector<ExprFactory::ExprSubstitution> substitutions(1);
    filter->columns().forEach<Column>([&](ColumnCP inputColumn) {
      const auto aliasIt = outputAliases.find(inputColumn);
      VELOX_DCHECK(aliasIt != outputAliases.end());

      auto partial = std::move(substitutions);
      substitutions.clear();
      substitutions.reserve(partial.size() * aliasIt->second.size());
      for (const auto& mapping : partial) {
        for (ColumnCP outputColumn : aliasIt->second) {
          auto extended = mapping;
          extended.emplace(inputColumn, outputColumn);
          substitutions.push_back(std::move(extended));
        }
      }
    });
    return substitutions;
  }

  // Maps predicates through direct column aliases. General expressions are
  // not invertible, so they form a conservative collection barrier.
  void collectThroughMapping(
      NodeCP input,
      const ExprVector& inputExpressions,
      const ColumnVector& outputColumns,
      PushdownContext& context) {
    folly::F14FastMap<ColumnCP, ColumnVector> outputAliases;
    PlanObjectSet requestedInputs;
    for (size_t i = 0; i < outputColumns.size(); ++i) {
      if (!context.requestedFilterColumns.contains(outputColumns[i]) ||
          !inputExpressions[i]->is(PlanType::kColumnExpr)) {
        continue;
      }
      ColumnCP inputColumn = inputExpressions[i]->as<Column>();
      requestedInputs.add(inputColumn);
      outputAliases[inputColumn].push_back(outputColumns[i]);
    }

    for (ExprCP filter :
         collectGuaranteedFilters(input, std::move(requestedInputs))) {
      for (const auto& mapping : aliasSubstitutions(filter, outputAliases)) {
        appendDistinct(
            context.collectedFilters, exprs_.replace(filter, mapping));
      }
    }
  }

  // Returns only predicates present on every union leg after mapping each
  // leg's columns to the union outputs.
  void collectFromUnion(const UnionAll* node, PushdownContext& context) {
    ExprVector common;
    bool firstInput{true};
    for (size_t i = 0; i < node->inputs().size(); ++i) {
      ExprVector inputExpressions(
          node->legColumns()[i].begin(), node->legColumns()[i].end());
      PushdownContext inputContext;
      inputContext.collectingFilters = true;
      inputContext.requestedFilterColumns = context.requestedFilterColumns;
      collectThroughMapping(
          node->inputs()[i],
          inputExpressions,
          node->outputColumns(),
          inputContext);
      if (firstInput) {
        common = std::move(inputContext.collectedFilters);
        firstInput = false;
      } else {
        const PlanObjectSet present =
            PlanObjectSet::fromObjects(inputContext.collectedFilters);
        std::erase_if(
            common, [&](ExprCP filter) { return !present.contains(filter); });
      }
    }
    context.collectedFilters = std::move(common);
  }

  // Collects, for each requested column of 'values', the values it holds:
  // 'column IN (values)', with 'column IS NULL OR' when it also holds NULL.
  void collectFromValues(const Values& values, PushdownContext& context) {
    if (values.rows() == nullptr) {
      return;
    }
    const auto& columns = values.outputColumns();
    for (size_t channel = 0; channel < columns.size(); ++channel) {
      ColumnCP column = columns[channel];
      if (!context.requestedFilterColumns.contains(column)) {
        continue;
      }
      std::vector<velox::Variant> nonNullValues;
      bool hasNull{false};
      for (size_t row = 0; row < values.cardinality(); ++row) {
        const velox::Variant& value = values.valueAt(row, channel);
        if (value.isNull()) {
          hasNull = true;
        } else {
          nonNullValues.push_back(value);
        }
      }
      ExprCP inValues = nonNullValues.empty()
          ? nullptr
          : exprs_.makeIn(column, std::move(nonNullValues));
      ExprCP isNull = hasNull ? exprs_.makeIsNull(column) : nullptr;
      if (inValues != nullptr || isNull != nullptr) {
        appendDistinct(
            context.collectedFilters,
            inValues == nullptr     ? isNull
                : isNull == nullptr ? inValues
                                    : exprs_.makeOr(isNull, inValues));
      }
    }
  }

  // Collects predicates guaranteed to hold for every row emitted by `node`.
  void collectFilters(NodeCP node, PushdownContext& context) {
    switch (node->nodeType()) {
      case NodeType::kScan:
      case NodeType::kIndexLookupJoin:
      case NodeType::kVectorSearch:
      case NodeType::kWorkingTable:
      case NodeType::kInvariantTable:
      case NodeType::kInvariantHashJoin:
        return;
      case NodeType::kValues:
        collectFromValues(*node->as<Values>(), context);
        return;
      case NodeType::kFilter: {
        const auto* filter = node->as<Filter>();
        collectThroughInput(filter->input(), context);
        for (ExprCP predicate : filter->predicates()) {
          ExprVector conjuncts;
          ExprFactory::flattenAnd(predicate, conjuncts);
          for (ExprCP conjunct : conjuncts) {
            if (!conjunct->containsNonDeterministic() &&
                !conjunct->columns().empty() &&
                conjunct->columns().isSubset(context.requestedFilterColumns)) {
              appendDistinct(context.collectedFilters, conjunct);
            }
          }
        }
        return;
      }
      case NodeType::kProject: {
        const auto* project = node->as<Project>();
        collectThroughMapping(
            project->input(),
            project->exprs(),
            project->outputColumns(),
            context);
        return;
      }
      case NodeType::kAggregate: {
        const auto* aggregate = node->as<Aggregation>();
        if (aggregate->producesRowOnEmptyInput()) {
          return;
        }
        const size_t numKeys = aggregate->groupingKeys().size();
        collectThroughMapping(
            aggregate->input(),
            aggregate->groupingKeys(),
            ColumnVector(
                aggregate->outputColumns().begin(),
                aggregate->outputColumns().begin() + numKeys),
            context);
        return;
      }
      case NodeType::kUnionAll:
        collectFromUnion(node->as<UnionAll>(), context);
        return;
      case NodeType::kJoin: {
        const auto& filters = joinFilters(node->as<Join>());
        context.collectedFilters = filters.output;
        std::erase_if(context.collectedFilters, [&](ExprCP filter) {
          return !filter->columns().isSubset(context.requestedFilterColumns);
        });
        return;
      }
      case NodeType::kLimit:
      case NodeType::kSort:
      case NodeType::kTopN:
      case NodeType::kMarkDistinct:
      case NodeType::kUnnest:
      case NodeType::kWindow:
      case NodeType::kInference:
      case NodeType::kPythonCall:
      case NodeType::kRowNumber:
      case NodeType::kTopNRowNumber:
      case NodeType::kAssignUniqueId:
      case NodeType::kEnforceDistinct:
      case NodeType::kObserve:
      case NodeType::kExchange:
        collectThroughInput(node->inputs().front(), context);
        return;
      case NodeType::kGroupId:
      case NodeType::kApply:
      case NodeType::kEnforceSingleRow:
      case NodeType::kTableWrite:
      case NodeType::kFixedPoint:
      case NodeType::kRepeat:
        return;
    }
    VELOX_UNREACHABLE();
  }

  // Places repeated source columns in separate maps so every equivalent
  // target receives a derived filter.
  static std::vector<ExprFactory::ExprSubstitution> makeSubstitutions(
      const ColumnVector& sources,
      const ColumnVector& targets) {
    std::vector<ExprFactory::ExprSubstitution> result;
    folly::F14FastMap<ColumnCP, size_t> nextSubstitution;
    for (size_t i = 0; i < sources.size(); ++i) {
      const size_t index = nextSubstitution[sources[i]]++;
      if (index == result.size()) {
        result.emplace_back();
      }
      result[index].emplace(sources[i], targets[i]);
    }
    return result;
  }

  // Adds the column keys of a join to 'nonNull'. Unless the join matches NULL
  // to NULL ('nullAsValue'), rows agree on a key only when it is not NULL.
  template <typename Keys>
  static void
  addNonNullKeys(const Keys& keys, bool nullAsValue, PlanObjectSet& nonNull) {
    if (nullAsValue) {
      return;
    }
    for (ExprCP key : keys) {
      if (key->isColumn()) {
        nonNull.add(key);
      }
    }
  }

  // Substitutes equivalent join-key columns into deterministic filters. Unless
  // the join matches NULL to NULL ('nullAsValue'), rows agree on a key only
  // when it is not NULL, so the targets are non-null in what a derived filter
  // is about. Returns true if a derived filter simplifies to false.
  bool deriveFilters(
      const ExprVector& filters,
      const ColumnVector& sources,
      const ColumnVector& targets,
      bool nullAsValue,
      ExprVector& derived) {
    const auto substitutions = makeSubstitutions(sources, targets);
    PlanObjectSet nonNullTargets;
    addNonNullKeys(targets, nullAsValue, nonNullTargets);
    for (ExprCP filter : filters) {
      for (const auto& mapping : substitutions) {
        if (deriveFilter(filter, mapping, nonNullTargets, derived)) {
          return true;
        }
      }
    }
    return false;
  }

  // Appends to 'derived' the conjuncts of 'filter' rewritten through
  // 'mapping', simplified with 'nonNullTargets' non-null. Appends nothing for
  // a non-deterministic filter or one 'mapping' leaves unchanged. Returns true
  // if the rewrite simplifies to false.
  bool deriveFilter(
      ExprCP filter,
      const ExprFactory::ExprSubstitution& mapping,
      const PlanObjectSet& nonNullTargets,
      ExprVector& derived) {
    if (filter->containsNonDeterministic()) {
      return false;
    }
    ExprCP substituted = exprs_.replace(filter, mapping);
    if (substituted == filter || isSelfEquality(substituted)) {
      return false;
    }
    return simplifier_.simplifyFilter(
        {simplifier_.simplify(substituted, nonNullTargets)}, derived);
  }

  // Appends derived filters that can be evaluated entirely by one input.
  void deriveForInput(
      const ExprVector& filters,
      const ColumnVector& sourceKeys,
      const ColumnVector& targetKeys,
      const PlanObjectSet& targetColumns,
      bool nullAsValue,
      ExprVector& targetFilters) {
    ExprVector derived;
    if (deriveFilters(filters, sourceKeys, targetKeys, nullAsValue, derived)) {
      appendDistinct(targetFilters, builder().makeBoolean(false));
      return;
    }
    std::erase_if(derived, [&](ExprCP filter) {
      return filter->columns().empty() ||
          !filter->columns().isSubset(targetColumns);
    });
    appendDistinct(targetFilters, derived);
  }

  // Caches predicates independently of a caller's requested columns. Map
  // presence records completion even when all three result vectors are empty.
  const CollectedJoinFilters& joinFilters(JoinCP node) {
    const auto found = collectedJoinFilters_.find(node);
    if (found != collectedJoinFilters_.end()) {
      return found->second;
    }

    const PlanObjectSet leftColumns =
        PlanObjectSet::fromObjects(node->left()->outputColumns());
    const PlanObjectSet rightColumns =
        PlanObjectSet::fromObjects(node->right()->outputColumns());
    auto [leftKeys, rightKeys] = JoinPredicatePlacement::equiColumnPairs(
        node, leftColumns, rightColumns, {});

    CollectedJoinFilters collected;
    collected.leftInput = collectGuaranteedFilters(node->left(), leftColumns);
    collected.rightInput =
        collectGuaranteedFilters(node->right(), rightColumns);

    const auto preserved = Join::preservedSides(node->joinType());
    if (preserved.left) {
      appendDistinct(collected.output, collected.leftInput);
    }
    if (preserved.right) {
      appendDistinct(collected.output, collected.rightInput);
    }
    if (JoinPredicatePlacement::filterPropagation(
            node->joinType(), node->nullAware())
            .emitsOnlyMatchedRows) {
      if (preserved.right) {
        deriveForInput(
            collected.leftInput,
            leftKeys,
            rightKeys,
            rightColumns,
            node->nullAsValue(),
            collected.output);
      }
      if (preserved.left) {
        deriveForInput(
            collected.rightInput,
            rightKeys,
            leftKeys,
            leftColumns,
            node->nullAsValue(),
            collected.output);
      }
      for (ExprCP filter : node->filter()) {
        if (!filter->containsNonDeterministic() && !filter->columns().empty()) {
          appendDistinct(collected.output, filter);
        }
      }
    }

    return collectedJoinFilters_.emplace(node, std::move(collected))
        .first->second;
  }

  static void appendInputFilters(
      const ExprVector& filters,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns,
      ExprVector& leftFilters,
      ExprVector& rightFilters) {
    for (ExprCP filter : filters) {
      if (filter->columns().empty()) {
        continue;
      }
      if (filter->columns().isSubset(leftColumns)) {
        appendDistinct(leftFilters, filter);
      } else if (filter->columns().isSubset(rightColumns)) {
        appendDistinct(rightFilters, filter);
      }
    }
  }

  // Returns 'input' if it scans a table that can only be read by key.
  static const Scan* FOLLY_NULLABLE lookupOnlyScan(NodeCP input) {
    if (!input->is(NodeType::kScan)) {
      return nullptr;
    }
    const auto* scan = input->as<Scan>();
    return scan->baseTable()->layout()->supportsScan() ? nullptr : scan;
  }

  // Propagates filters only toward an input whose rows the join may discard.
  void propagateAcrossJoin(
      JoinCP node,
      velox::core::JoinType joinType,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns,
      const ExprVector& pending,
      ExprVector& leftPending,
      ExprVector& rightPending) {
    auto propagation =
        JoinPredicatePlacement::filterPropagation(joinType, node->nullAware());
    // Nothing is copied onto a table read only by key: it yields only rows
    // whose keys equal a probe row's, so the probe's filters hold on them.
    propagation.leftToRight =
        propagation.leftToRight && lookupOnlyScan(node->right()) == nullptr;
    propagation.rightToLeft =
        propagation.rightToLeft && lookupOnlyScan(node->left()) == nullptr;
    if (!propagation.leftToRight && !propagation.rightToLeft) {
      return;
    }

    auto [leftKeys, rightKeys] = JoinPredicatePlacement::equiColumnPairs(
        node, leftColumns, rightColumns, pending);
    if (leftKeys.empty()) {
      return;
    }

    const auto& collected = joinFilters(node);
    ExprVector leftFilters = collected.leftInput;
    ExprVector rightFilters = collected.rightInput;
    if (joinType != velox::core::JoinType::kInner) {
      appendInputFilters(
          pending, leftColumns, rightColumns, leftFilters, rightFilters);
    }
    appendInputFilters(
        node->filter(), leftColumns, rightColumns, leftFilters, rightFilters);

    // A filter an input already guarantees is not added to it again.
    if (propagation.rightToLeft) {
      ExprVector derived;
      deriveForInput(
          rightFilters,
          rightKeys,
          leftKeys,
          leftColumns,
          node->nullAsValue(),
          derived);
      appendNotGuaranteed(derived, collected.leftInput, leftPending);
    }
    if (propagation.leftToRight) {
      ExprVector derived;
      deriveForInput(
          leftFilters,
          leftKeys,
          rightKeys,
          rightColumns,
          node->nullAsValue(),
          derived);
      appendNotGuaranteed(derived, collected.rightInput, rightPending);
    }
  }

  static void appendNotGuaranteed(
      const ExprVector& filters,
      const ExprVector& guaranteed,
      ExprVector& pending) {
    for (ExprCP filter : filters) {
      if (std::find(guaranteed.begin(), guaranteed.end(), filter) ==
          guaranteed.end()) {
        appendDistinct(pending, filter);
      }
    }
  }

  // Adds the `Project` that `Node::emitsInputColumns` describes, here rather
  // than at the root, so the column stays out of everything in between.
  NodeCP narrowed(NodeCP node, PushdownContext& context) {
    if (!node->emitsInputColumns()) {
      return node;
    }
    // A required column may have been replaced below; the parent reads its
    // replacement instead.
    PlanObjectSet required = context.required;
    rewriteRequiredColumns(
        exprs_, context.required, context.outputSubstitutions)
        .forEach<Column>([&](ColumnCP column) { required.add(column); });
    ColumnVector keep;
    for (ColumnCP column : node->outputColumns()) {
      if (required.contains(column)) {
        keep.push_back(column);
      }
    }
    // Nothing required reads this node, so the rows themselves are what a
    // consumer wants -- a semijoin's existence check, say. Narrowing to no
    // columns at all is not a plan Velox can run.
    if (keep.empty() || keep.size() == node->outputColumns().size()) {
      return node;
    }
    ExprVector exprs(keep.begin(), keep.end());
    NodeCP narrowedNode = PrecomputeProjections::makeProject(
        node, std::move(exprs), keep, builder(), simplifier_);
    context.outputSubstitutions.retainVisible(
        narrowedNode->outputColumns(), exprs_);
    return narrowedNode;
  }

  NodeCP finishSimplifiedNode(
      NodeSimplifier::SimplifiedNode simplified,
      ExprVector blocked,
      PushdownContext& context) {
    if (simplified.empty()) {
      context.outputSubstitutions.clear();
      return nodeSimplifier_.materialize(simplified);
    }
    blocked = simplified.substitutions.apply(blocked, exprs_);
    NodeCP result = maybeWrapFilter(simplified.node, std::move(blocked));
    simplified.substitutions.retainVisible(result->outputColumns(), exprs_);
    context.outputSubstitutions = std::move(simplified.substitutions);
    return result;
  }

  // Filter conjuncts (flattened across AND trees) join `pending`; the
  // Filter node itself is dropped.
  NodeCP rewriteFilter(const Filter* node, PushdownContext& context) override {
    for (ExprCP predicate : node->predicates()) {
      ExprFactory::flattenAnd(predicate, context.pending);
    }
    // Forwards 'context' unchanged: this Filter dissolves into 'pending', so
    // whatever consumes the result is the consumer this node had.
    return rewrite(node->input(), context);
  }

  static bool isRowConstructor(ExprCP expr) {
    return expr->is(PlanType::kCallExpr) &&
        expr->as<Call>()->isRowConstructor();
  }

  // Keeps the arguments of a ROW constructor at the fields 'paths' reads, and
  // replaces the others with NULLs of their types. If a path reads the whole
  // row, every argument is kept. A kept argument that is itself a ROW
  // constructor is narrowed the same way.
  ExprCP narrowedRow(ExprCP expr, const PathSet& paths) {
    if (!isRowConstructor(expr)) {
      return expr;
    }
    const auto* call = expr->as<Call>();
    const auto byField =
        ColumnAccess::pathsByField(paths, call->value().type->asRow());
    if (!byField.has_value()) {
      return expr;
    }
    ExprVector args;
    args.reserve(call->args().size());
    bool changed = false;
    for (int32_t i = 0; i < call->args().size(); ++i) {
      ExprCP arg = call->args()[i];
      const auto it = byField->find(i);
      args.push_back(
          it == byField->end() ? builder().makeNull(arg->value().type)
                               : narrowedRow(arg, it->second));
      changed = changed || args.back() != arg;
    }
    if (!changed) {
      return expr;
    }
    // Reuses the call's value, so the row keeps its type and estimates. Its
    // flags, such as being nondeterministic, follow the kept arguments.
    return exprs_.makeCall(
        call->name(), call->value(), std::move(args), /*specialForm=*/true);
  }

  // Project: substitute pending output-column references through aliases
  // whose backing expression is deterministic. Conjuncts that reference a
  // non-deterministic output are blocked above the Project.
  NodeCP rewriteProject(const Project* node, PushdownContext& context)
      override {
    auto [substitutable, blocked] = splitAtProject(*node, context.pending);
    ExprVector substituted;
    substituted.reserve(substitutable.size());
    for (ExprCP conjunct : substitutable) {
      substituted.push_back(
          exprs_.substitute(conjunct, node->outputColumns(), node->exprs()));
    }
    ExprVector pushable;
    if (simplifier_.simplifyFilter(substituted, pushable)) {
      return makeEmptyValues(node);
    }

    // A conjunct pushed below this Project reads the expressions it was
    // substituted into, and the projection producing them may not survive.
    access_.addAll(pushable);

    PlanObjectSet outputsKept = context.requiredAbove;
    outputsKept.unionColumns(blocked);
    ExprVector survivingExprs;
    ColumnVector survivingOutputs;
    survivingExprs.reserve(node->exprs().size());
    survivingOutputs.reserve(node->outputColumns().size());
    for (size_t i = 0; i < node->exprs().size(); ++i) {
      if (outputsKept.contains(node->outputColumns()[i])) {
        survivingExprs.push_back(node->exprs()[i]);
        survivingOutputs.push_back(node->outputColumns()[i]);
      }
    }

    PlanSubstitutions constants;
    for (ExprCP predicate : pushable) {
      if (const auto equality = exprs_.literalEquality(predicate)) {
        constants.set(equality->first, equality->second);
      }
    }
    for (ExprCP& expression : survivingExprs) {
      expression = simplifier_.simplify(constants.apply(expression, exprs_));
    }

    // Narrows each ROW constructor to the fields its readers take. This runs
    // before the Project records the paths and columns it reads.
    for (size_t i = 0; i < survivingExprs.size(); ++i) {
      if (!isRowConstructor(survivingExprs[i])) {
        continue;
      }
      if (const auto paths = access_.recordedPaths(survivingOutputs[i])) {
        survivingExprs[i] = narrowedRow(survivingExprs[i], *paths);
      }
    }

    // Recorded here, not on the way down: an expression this pass prunes must
    // not contribute the paths it reads.
    for (size_t i = 0; i < survivingExprs.size(); ++i) {
      access_.addProducing(survivingExprs[i], survivingOutputs[i]);
    }

    PushdownContext childContext;
    childContext.pending = std::move(pushable);
    childContext.required.unionColumns(survivingExprs);
    // Demand from above the child excludes the conjuncts pushed into
    // `pending`; it is exactly what the surviving projections read.
    childContext.requiredAbove = childContext.required;
    childContext.required.unionColumns(childContext.pending);
    childContext.nonNullColumns = context.nonNullColumns;
    childContext.consumerDropsExtraColumns = true;
    childContext.mayDropDuplicates = context.mayDropDuplicates;
    for (ExprCP expr : survivingExprs) {
      if (expr->containsNonDeterministic()) {
        childContext.mayDropDuplicates = false;
        break;
      }
    }
    NodeCP newInput = rewrite(node->input(), childContext);
    const PlanSubstitutions settledExpressions = settleMovedBelow(
        node,
        childContext.outputSubstitutions,
        blocked,
        survivingExprs,
        survivingOutputs);
    auto simplified = nodeSimplifier_.make(
        Project::Key{
            newInput, std::move(survivingExprs), std::move(survivingOutputs)},
        {newInput, std::move(childContext.outputSubstitutions)});
    simplified.substitutions.setAll(settledExpressions);
    return finishSimplifiedNode(
        std::move(simplified), std::move(blocked), context);
  }

  // True when 'rewritten', an expression that moved below a node once the
  // node's input is rewritten, reads a column minted below. Only then does
  // the expression count as rewritten; otherwise it reads what it read.
  bool readsMinted(ExprCP rewritten) const {
    return rewritten->columns().hasIntersection(placement_.minted());
  }

  // An expression that moved below 'project' may have been rewritten below
  // it, as the column it was computed as, or with its parts replaced by
  // theirs. Maps each, as the node above reads it, to what it became, and
  // passes through the columns that reads. Keeps the outputs something above
  // still reads: directly, through a conjunct that stays above, or through an
  // expression that moved below it and was not rewritten. An expression counts
  // as rewritten only when it reads a column minted below; it then reads what
  // the Project computes and passes through the rest of what it reads. Returns
  // the mappings.
  PlanSubstitutions settleMovedBelow(
      const Project* project,
      const PlanSubstitutions& inputSubstitutions,
      const ExprVector& blocked,
      ExprVector& exprs,
      ColumnVector& outputs) {
    PlanSubstitutions settled;
    const auto moved = placement_.takeMovedBelow(project);
    if (!moved.has_value()) {
      return settled;
    }
    // Maps each expression the Project computes, over its rewritten input, to
    // its output.
    PlanSubstitutions computed;
    for (size_t i = 0; i < exprs.size(); ++i) {
      ExprCP expr = inputSubstitutions.apply(exprs[i], exprs_);
      if (!expr->isColumn()) {
        computed.addIfAbsent(expr, outputs[i]);
      }
    }
    const auto projectOutputs = PlanObjectSet::fromObjects(outputs);
    PlanObjectSet read = moved->readAbove;
    PlanObjectSet passed;
    for (const auto& expression : moved->expressions) {
      const ExprCP above = expression.above;
      const ExprCP below = expression.below.front();
      ExprCP rewritten = inputSubstitutions.apply(below, exprs_);
      rewritten =
          readsMinted(rewritten) ? computed.apply(rewritten, exprs_) : below;
      if (rewritten == below || rewritten == above) {
        read.unionColumns(above);
        continue;
      }
      settled.set(above, rewritten);
      rewritten->columns().forEach<Column>([&](ColumnCP column) {
        if (projectOutputs.contains(column)) {
          read.add(column);
        } else {
          passed.add(column);
        }
      });
    }
    read.unionColumns(settled.apply(blocked, exprs_));
    for (size_t i = 0; i < exprs.size();) {
      if (read.contains(outputs[i])) {
        passed.erase(outputs[i]);
        ++i;
      } else {
        exprs.erase(exprs.begin() + i);
        outputs.erase(outputs.begin() + i);
      }
    }
    passed.forEach<Column>([&](ColumnCP column) {
      exprs.push_back(column);
      outputs.push_back(column);
    });
    return settled;
  }

  // Aggregate: pushes the conjuncts Aggregation::canFilterBelow admits,
  // substituted to the grouping-key expressions; the rest stay above as a
  // HAVING-equivalent Filter. A predicate on a key that GroupId NULLs for some
  // set is handled by the GroupId barrier (see rewriteGroupId), not here.
  //
  // Grouping keys stay; dropping one would re-shape the groups.
  NodeCP rewriteAggregate(const Aggregation* node, PushdownContext& context)
      override {
    if (node->producesRowOnEmptyInput()) {
      for (const auto* aggregate : node->aggregates()) {
        access_.add(aggregate);
      }

      PushdownContext childContext;
      childContext.required = context.required;
      childContext.required.unionColumns(context.pending);
      childContext.required.unionColumns(node->groupingKeys());
      for (const auto* aggregate : node->aggregates()) {
        childContext.required.unionColumns(aggregate);
      }
      childContext.requiredAbove = childContext.required;
      childContext.nonNullColumns = context.nonNullColumns;
      NodeCP newInput = rewrite(node->input(), childContext);
      auto simplified = nodeSimplifier_.make(
          Aggregation::Key{
              newInput,
              node->groupingKeys(),
              node->aggregates(),
              node->outputColumns(),
              node->step(),
              node->groupId(),
              node->globalGroupingSets()},
          {newInput, std::move(childContext.outputSubstitutions)});
      return finishSimplifiedNode(
          std::move(simplified), std::move(context.pending), context);
    }

    const size_t numKeys = node->groupingKeys().size();
    ColumnVector groupingKeyOutputs(
        node->outputColumns().begin(), node->outputColumns().begin() + numKeys);
    ExprVector substitutable;
    ExprVector blocked;
    for (ExprCP conjunct : context.pending) {
      (node->canFilterBelow(conjunct) ? substitutable : blocked)
          .push_back(conjunct);
    }

    ExprVector substituted;
    substituted.reserve(substitutable.size());
    for (ExprCP conjunct : substitutable) {
      substituted.push_back(exprs_.substitute(
          conjunct, groupingKeyOutputs, node->groupingKeys()));
    }
    ExprVector pushable;
    if (simplifier_.simplifyFilter(substituted, pushable)) {
      return makeEmptyValues(node);
    }

    PlanObjectSet outputsKept = context.requiredAbove;
    outputsKept.unionColumns(blocked);
    AggregateCallVector survivingAggregates;
    ColumnVector survivingOutputs(groupingKeyOutputs);
    survivingAggregates.reserve(node->aggregates().size());
    survivingOutputs.reserve(node->outputColumns().size());
    for (size_t i = 0; i < node->aggregates().size(); ++i) {
      const ColumnCP outputColumn = node->outputColumns()[numKeys + i];
      if (outputsKept.contains(outputColumn)) {
        survivingAggregates.push_back(node->aggregates()[i]);
        survivingOutputs.push_back(outputColumn);
      }
    }

    for (const auto* aggregate : survivingAggregates) {
      access_.add(aggregate);
    }

    PushdownContext childContext;
    childContext.pending = std::move(pushable);
    childContext.required.unionColumns(node->groupingKeys());
    for (const auto* aggregate : survivingAggregates) {
      childContext.required.unionColumns(aggregate);
    }
    childContext.requiredAbove = childContext.required;
    childContext.required.unionColumns(childContext.pending);
    childContext.nonNullColumns = context.nonNullColumns;
    NodeCP newInput = rewrite(node->input(), childContext);
    auto simplified = nodeSimplifier_.make(
        Aggregation::Key{
            newInput,
            node->groupingKeys(),
            std::move(survivingAggregates),
            std::move(survivingOutputs),
            node->step(),
            node->groupId(),
            node->globalGroupingSets()},
        {newInput, std::move(childContext.outputSubstitutions)});
    return finishSimplifiedNode(
        std::move(simplified), std::move(blocked), context);
  }

  // True if 'conjuncts' are statically false, so no row passes.
  bool neverMatches(const ExprVector& conjuncts) {
    ExprVector kept;
    return simplifier_.simplifyFilter(conjuncts, kept);
  }

  // A join condition no row satisfies decides the join's answer without a
  // join: an inner join produces nothing, and an outer join produces its
  // preserved side with the other side's columns NULL.
  //
  // Only a written ON clause reaches here as a false condition. A subquery
  // whose body is empty is a different shape, still joined against.
  NodeCP simplifyNeverMatchingJoin(const Join* node, PushdownContext& context) {
    if (!neverMatches(node->filter())) {
      return nullptr;
    }

    bool leftContributesNoRows{false};
    switch (node->joinType()) {
      case velox::core::JoinType::kInner:
        return makeEmptyValues(node);
      case velox::core::JoinType::kLeft:
        break;
      case velox::core::JoinType::kRight:
        leftContributesNoRows = true;
        break;
      default:
        // kFull preserves both sides, which is a union rather than one node.
        // A written ON clause reaches the semi and anti kinds as the body of
        // a subquery rather than as a join condition, so a false one does not
        // arrive here.
        return nullptr;
    }
    NodeCP remaining = leftContributesNoRows ? node->right() : node->left();
    auto expressions = builder().paddedExpressions(
        remaining->outputColumns(),
        node->outputColumns(),
        /*falsePadding=*/false);
    return rewrite(
        builder().make<Project>(
            {remaining, std::move(expressions), node->outputColumns()}),
        context);
  }

  // True if nothing reads 'mark': neither a consumer above nor a conjunct
  // still looking for a home here.
  static bool markIsDead(ColumnCP mark, const PushdownContext& context) {
    if (context.requiredAbove.contains(mark)) {
      return false;
    }
    return std::none_of(
        context.pending.begin(), context.pending.end(), [&](ExprCP conjunct) {
          return conjunct->columns().contains(mark);
        });
  }

  // Builds the context for one join input from the columns and predicates the
  // join requires from that input.
  static PushdownContext makeJoinInputContext(
      ExprVector pending,
      const PlanObjectSet& required,
      PlanObjectSet nonNullColumns) {
    PushdownContext context;
    context.pending = std::move(pending);
    context.required = required;
    context.requiredAbove = required;
    context.required.unionColumns(context.pending);
    context.nonNullColumns = std::move(nonNullColumns);
    return context;
  }

  // Allows the non-output side of a filtering join to drop duplicates when
  // every join expression is deterministic.
  static void allowJoinInputDeduplication(
      velox::core::JoinType joinType,
      const ExprVector& leftKeys,
      const ExprVector& rightKeys,
      const ExprVector& filter,
      PushdownContext& leftContext,
      PushdownContext& rightContext) {
    const auto allDeterministic = [](const ExprVector& expressions) {
      return std::ranges::none_of(expressions, [](ExprCP expression) {
        return expression->containsNonDeterministic();
      });
    };
    if (!allDeterministic(leftKeys) || !allDeterministic(rightKeys) ||
        !allDeterministic(filter)) {
      return;
    }
    switch (joinType) {
      case velox::core::JoinType::kLeftSemiFilter:
      case velox::core::JoinType::kLeftSemiProject:
      case velox::core::JoinType::kAnti:
        rightContext.mayDropDuplicates = true;
        break;
      case velox::core::JoinType::kRightSemiFilter:
      case velox::core::JoinType::kRightSemiProject:
      case velox::core::JoinType::kRightAnti:
        leftContext.mayDropDuplicates = true;
        break;
      default:
        break;
    }
  }

  // Holds rewritten join inputs and their output substitutions.
  struct RewrittenJoinInputs {
    NodeCP left;
    NodeCP right;
    ExprVector leftKeys;
    ExprVector rightKeys;
    ExprVector filter;
    PlanSubstitutions leftSubstitutions;
    PlanSubstitutions rightSubstitutions;
    PlanSubstitutions outputSubstitutions;
  };

  // Rewrites both inputs and leaves boundary simplification to NodeSimplifier.
  RewrittenJoinInputs rewriteJoinInputNodes(
      const Join* node,
      PushdownContext& leftContext,
      PushdownContext& rightContext,
      ExprVector leftKeys,
      ExprVector rightKeys,
      ExprVector filter) {
    RewrittenJoinInputs result{
        .left = rewrite(node->left(), leftContext),
        .right = rewrite(node->right(), rightContext),
        .leftKeys = std::move(leftKeys),
        .rightKeys = std::move(rightKeys),
        .filter = std::move(filter),
        .leftSubstitutions = std::move(leftContext.outputSubstitutions),
        .rightSubstitutions = std::move(rightContext.outputSubstitutions),
    };
    return result;
  }

  // Holds the join semantics selected before predicates are routed.
  struct PreparedJoin {
    velox::core::JoinType joinType;
    ColumnCP fusedMark{nullptr};
    bool fusedNullAware{false};
    PlanSubstitutions reductionSubstitutions;
  };

  // Applies mark fusion or outer-join reduction and updates pending predicates
  // for the selected join semantics.
  PreparedJoin prepareJoin(
      const Join* node,
      PushdownContext& context,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns) {
    PreparedJoin result{.joinType = node->joinType()};
    if (auto fusion = MarkFilterFusion::fuse(
            node, context.pending, context.requiredAbove)) {
      result.joinType = fusion->joinType;
      result.fusedMark = node->markColumn();
      // A filtering semi join is never null-aware. An anti join retains the
      // null-aware semantics of NOT IN.
      result.fusedNullAware =
          result.joinType == velox::core::JoinType::kAnti && node->nullAware();
      ExprVector remaining;
      remaining.reserve(context.pending.size() - 1);
      for (ExprCP conjunct : context.pending) {
        if (conjunct != fusion->conjunct) {
          remaining.push_back(conjunct);
        }
      }
      context.pending = std::move(remaining);
      return result;
    }

    const auto sourceSubstitutions = OuterJoinReduction::outputSources(node);
    result.joinType = OuterJoinReduction::reduce(
        node->joinType(),
        sourceSubstitutions.apply(context.pending, exprs_),
        rewriteColumnSet(exprs_, context.nonNullColumns, sourceSubstitutions),
        leftColumns,
        rightColumns);
    result.reductionSubstitutions = OuterJoinReduction::reducedOutputs(
        node, result.joinType, leftColumns, rightColumns);
    if (!result.reductionSubstitutions.empty()) {
      context.pending =
          result.reductionSubstitutions.apply(context.pending, exprs_);
    }
    if (result.joinType == velox::core::JoinType::kInner &&
        node->joinType() != velox::core::JoinType::kInner) {
      canonicalizeThroughKeys(node, context.pending);
    }
    return result;
  }

  // Rewrites 'pending' over a join reduced to inner into the form conjuncts
  // above a written inner join have: each right key reads as its left key, and
  // the conjuncts are simplified again with the key columns non-null, as
  // deriveFilters simplifies its copies.
  void canonicalizeThroughKeys(const Join* node, ExprVector& pending) {
    // The join is inner once reduced, so kInner gives the rewrite of each
    // right key column to its left key.
    PlanSubstitutions keys;
    nodeSimplifier_.addJoinKeySubstitutions(
        velox::core::JoinType::kInner,
        node->leftKeys(),
        node->rightKeys(),
        keys);
    PlanObjectSet nonNullKeys;
    addNonNullKeys(node->leftKeys(), node->nullAsValue(), nonNullKeys);
    addNonNullKeys(node->rightKeys(), node->nullAsValue(), nonNullKeys);
    ExprVector conjuncts = keys.apply(pending, exprs_);
    for (ExprCP& conjunct : conjuncts) {
      conjunct = simplifier_.simplify(conjunct, nonNullKeys);
    }
    ExprVector simplified;
    if (simplifier_.simplifyFilter(conjuncts, simplified)) {
      pending = {builder().makeBoolean(false)};
      return;
    }
    pending = std::move(simplified);
  }

  // Holds the join boundary that remains after output pruning.
  struct PrunedJoin {
    ExprVector above;
    ColumnVector outputColumns;
    ColumnVector sourceColumns;
  };

  // Keeps outputs demanded by consumers and by predicates that remain above
  // the join. Join keys and filter columns are demanded only of the children.
  PrunedJoin pruneJoin(
      const Join* node,
      const PushdownContext& context,
      const PreparedJoin& prepared,
      JoinPredicatePlacement::Routed& routed) {
    PrunedJoin result{.above = std::move(routed.aboveJoinPredicates)};
    PlanObjectSet outputsKept = context.requiredAbove;
    outputsKept.unionColumns(result.above);
    result.outputColumns.reserve(node->outputColumns().size());
    result.sourceColumns.reserve(node->sourceColumns().size());
    for (size_t i = 0; i < node->outputColumns().size(); ++i) {
      const ColumnCP column = node->outputColumns()[i];
      // Consumers above name the original output, while the predicates kept
      // above, rewritten by prepareJoin, name the rewritten one.
      const ColumnCP rewritten =
          rewriteColumn(exprs_, column, prepared.reductionSubstitutions);
      // The fused conjunct was the mark's only consumer.
      if (column != prepared.fusedMark &&
          (outputsKept.contains(column) || outputsKept.contains(rewritten))) {
        result.outputColumns.push_back(rewritten);
        result.sourceColumns.push_back(node->sourceColumns()[i]);
      }
    }
    return result;
  }

  struct IndexLookupSides {
    NodeCP probeInput;
    const Scan* lookupScan;
    ExprVector probeKeys;
    ExprVector lookupKeyExpressions;
    ExprVector probePredicates;
    ExprVector lookupPredicates;
  };

  std::optional<IndexLookupSides> selectIndexLookupSides(
      const Join* node,
      const PreparedJoin& prepared,
      JoinPredicatePlacement::Routed& routed) {
    // An index lookup does not match NULL keys.
    if ((prepared.joinType != velox::core::JoinType::kInner &&
         prepared.joinType != velox::core::JoinType::kLeft) ||
        routed.leftKeys.empty() || routed.nullAsValue) {
      return std::nullopt;
    }

    const Scan* rightLookup = lookupOnlyScan(node->right());
    const Scan* leftLookup = lookupOnlyScan(node->left());
    VELOX_USER_CHECK(
        rightLookup == nullptr || leftLookup == nullptr,
        "Joining two lookup-only tables is unsupported");
    const bool lookupOnRight = rightLookup != nullptr;
    const Scan* lookupScan = lookupOnRight ? rightLookup : leftLookup;
    if (lookupScan == nullptr ||
        (!lookupOnRight &&
         prepared.joinType != velox::core::JoinType::kInner)) {
      return std::nullopt;
    }

    const ExprVector& lookupKeyExpressions =
        lookupOnRight ? routed.rightKeys : routed.leftKeys;
    if (std::ranges::any_of(lookupKeyExpressions, [](ExprCP key) {
          return !key->isColumn();
        })) {
      return std::nullopt;
    }

    return IndexLookupSides{
        .probeInput = lookupOnRight ? node->left() : node->right(),
        .lookupScan = lookupScan,
        .probeKeys = lookupOnRight ? std::move(routed.leftKeys)
                                   : std::move(routed.rightKeys),
        .lookupKeyExpressions = lookupOnRight ? std::move(routed.rightKeys)
                                              : std::move(routed.leftKeys),
        .probePredicates = lookupOnRight
            ? std::move(routed.leftInputPredicates)
            : std::move(routed.rightInputPredicates),
        .lookupPredicates = lookupOnRight
            ? std::move(routed.rightInputPredicates)
            : std::move(routed.leftInputPredicates),
    };
  }

  void deduplicateLookupKeys(
      velox::core::JoinType joinType,
      IndexLookupSides& sides,
      ExprVector& joinPredicates) {
    folly::F14FastMap<ColumnCP, ExprCP> firstProbeKey;
    ExprVector uniqueProbeKeys;
    ExprVector uniqueLookupKeyExpressions;
    uniqueProbeKeys.reserve(sides.probeKeys.size());
    uniqueLookupKeyExpressions.reserve(sides.lookupKeyExpressions.size());
    for (size_t i = 0; i < sides.lookupKeyExpressions.size(); ++i) {
      ColumnCP lookupKey = sides.lookupKeyExpressions[i]->as<Column>();
      auto [it, inserted] =
          firstProbeKey.try_emplace(lookupKey, sides.probeKeys[i]);
      if (inserted) {
        uniqueProbeKeys.push_back(sides.probeKeys[i]);
        uniqueLookupKeyExpressions.push_back(lookupKey);
      } else if (joinType == velox::core::JoinType::kInner) {
        sides.probePredicates.push_back(
            exprs_.makeEq(sides.probeKeys[i], it->second));
      } else {
        joinPredicates.push_back(exprs_.makeEq(sides.probeKeys[i], it->second));
      }
    }
    sides.probeKeys = std::move(uniqueProbeKeys);
    sides.lookupKeyExpressions = std::move(uniqueLookupKeyExpressions);
  }

  struct OrderedLookupKeys {
    ColumnGroupCP index;
    ColumnVector lookupKeys;
  };

  OrderedLookupKeys orderLookupKeysForIndex(IndexLookupSides& sides) {
    ColumnVector lookupKeys;
    lookupKeys.reserve(sides.lookupKeyExpressions.size());
    for (ExprCP key : sides.lookupKeyExpressions) {
      lookupKeys.push_back(key->as<Column>());
    }
    const auto* schemaTable = sides.lookupScan->baseTable()->schemaTable;
    // TODO: Choose the layout whose lookup keys cover the lookup's keys.
    VELOX_NYI_CHECK_EQ(
        schemaTable->columnGroups.size(),
        1,
        "Index lookup into a table with several layouts is not supported yet: {}",
        schemaTable->name().toString());
    const ColumnGroupCP index = schemaTable->primaryColumnGroup();
    VELOX_USER_CHECK(
        index->distribution.partitionKeys().empty(),
        "Partitioned index lookup is unsupported: {}",
        index->layout->label());
    const auto& layoutKeys = index->layout->lookupKeys();
    VELOX_USER_CHECK_LE(
        lookupKeys.size(),
        layoutKeys.size(),
        "Lookup has more equality keys than the index: {}",
        index->layout->label());

    ExprVector orderedProbeKeys;
    ExprVector orderedLookupKeyExpressions;
    ColumnVector orderedLookupKeys;
    orderedProbeKeys.reserve(lookupKeys.size());
    orderedLookupKeyExpressions.reserve(lookupKeys.size());
    orderedLookupKeys.reserve(lookupKeys.size());
    for (size_t i = 0; i < lookupKeys.size(); ++i) {
      const auto key = std::ranges::find_if(lookupKeys, [&](ColumnCP column) {
        return column->schemaName() == layoutKeys[i]->name();
      });
      VELOX_USER_CHECK(
          key != lookupKeys.end(),
          "Lookup equality keys must cover an index prefix: {}",
          index->layout->label());
      const size_t queryPosition = key - lookupKeys.begin();
      orderedProbeKeys.push_back(sides.probeKeys[queryPosition]);
      orderedLookupKeyExpressions.push_back(
          sides.lookupKeyExpressions[queryPosition]);
      orderedLookupKeys.push_back(*key);
    }
    sides.probeKeys = std::move(orderedProbeKeys);
    sides.lookupKeyExpressions = std::move(orderedLookupKeyExpressions);
    return {index, std::move(orderedLookupKeys)};
  }

  NodeCP tryRewriteIndexLookupJoin(
      const Join* node,
      PushdownContext& context,
      PreparedJoin& prepared,
      JoinPredicatePlacement::Routed& routed,
      PrunedJoin& pruned) {
    auto sides = selectIndexLookupSides(node, prepared, routed);
    if (!sides.has_value()) {
      return nullptr;
    }
    deduplicateLookupKeys(prepared.joinType, *sides, routed.joinPredicates);
    auto [index, lookupKeys] = orderLookupKeysForIndex(*sides);

    PlanObjectSet sideRequired =
        PlanObjectSet::fromObjects(pruned.sourceColumns);
    sideRequired.unionColumns(sides->probeKeys);
    sideRequired.unionColumns(sides->lookupKeyExpressions);
    sideRequired.unionColumns(routed.joinPredicates);

    PlanObjectSet childNonNullColumns = rewriteColumnSet(
        exprs_, context.nonNullColumns, prepared.reductionSubstitutions);
    if (prepared.joinType == velox::core::JoinType::kInner) {
      for (ExprCP probeKey : sides->probeKeys) {
        if (!probeKey->containsNonDefaultNullBehavior()) {
          childNonNullColumns.unionColumns(probeKey);
        }
      }
    }
    PushdownContext probeContext = makeJoinInputContext(
        std::move(sides->probePredicates),
        sideRequired,
        std::move(childNonNullColumns));
    NodeCP probe = rewrite(sides->probeInput, probeContext);

    ColumnVector lookupOutputs;
    for (ColumnCP column : sides->lookupScan->outputColumns()) {
      if (sideRequired.contains(column)) {
        lookupOutputs.push_back(column);
      }
    }
    ExprVector rejected;
    const TableAccessHandle* handle = builder().takeTableAccessHandle(
        TableAccessHandle::buildIndexLookup(
            *sides->lookupScan->baseTable(),
            lookupOutputs,
            sides->lookupPredicates,
            lookupKeys,
            [this](ColumnCP column) {
              return toSubfields(
                  column->schemaName(),
                  access_.subfieldsOf(column),
                  /*mapKeysAsFields=*/false);
            },
            session_,
            evaluator_,
            rejected));
    // A conjunct of the join's filter decides only which lookup matches a
    // probe row keeps. For an inner or a left join, that is the same as
    // filtering the lookup table.
    appendAll(routed.joinPredicates, rejected);
    const PlanObjectSet rejectedColumns = PlanObjectSet::columnsOf(rejected);
    for (ColumnCP column : sides->lookupScan->outputColumns()) {
      if (rejectedColumns.contains(column) && !sideRequired.contains(column)) {
        lookupOutputs.push_back(column);
      }
    }

    RewrittenJoinInputs rewritten{
        .left = probe,
        .right = sides->lookupScan,
        .leftKeys = std::move(sides->probeKeys),
        .rightKeys = std::move(sides->lookupKeyExpressions),
        .filter = std::move(routed.joinPredicates),
    };
    rewritten.outputSubstitutions.merge(prepared.reductionSubstitutions);
    const PlanObjectSet lookupOutputSet =
        PlanObjectSet::fromObjects(lookupOutputs);
    // Lookup columns originate at this node, so their source identities also
    // represent the values the join produces, including NULL-padded values.
    for (size_t i = 0; i < pruned.outputColumns.size(); ++i) {
      if (lookupOutputSet.contains(pruned.sourceColumns[i]) &&
          pruned.outputColumns[i] != pruned.sourceColumns[i]) {
        rewritten.outputSubstitutions.add(
            pruned.outputColumns[i], pruned.sourceColumns[i]);
        pruned.outputColumns[i] = pruned.sourceColumns[i];
      }
    }
    auto simplified = nodeSimplifier_.make(
        IndexLookupJoin::Key{
            probe,
            sides->lookupScan->baseTable(),
            index,
            std::move(lookupOutputs),
            handle,
            prepared.joinType,
            std::move(rewritten.leftKeys),
            std::move(lookupKeys),
            std::move(rewritten.filter),
            std::move(pruned.outputColumns),
            std::move(pruned.sourceColumns)},
        {probe,
         std::move(probeContext.outputSubstitutions),
         sides->probeInput->outputColumns()});
    NodeCP replacement = nodeSimplifier_.materialize(simplified);
    rewritten.outputSubstitutions.merge(simplified.substitutions);
    pruned.above = rewritten.outputSubstitutions.apply(pruned.above, exprs_);
    return finishJoin(replacement, rewritten, pruned, context);
  }

  // Rewrites both join inputs with the requirements established by routing
  // and pruning, then simplifies the rewritten join keys.
  RewrittenJoinInputs rewriteJoinChildren(
      const Join* node,
      const PushdownContext& context,
      PreparedJoin& prepared,
      JoinPredicatePlacement::Routed routed,
      const PrunedJoin& pruned) {
    PlanObjectSet sideRequired =
        PlanObjectSet::fromObjects(pruned.sourceColumns);
    sideRequired.unionColumns(routed.leftKeys);
    sideRequired.unionColumns(routed.rightKeys);
    sideRequired.unionColumns(routed.joinPredicates);

    // Equi-keys of an inner join prove their default-null-behavior inputs
    // non-NULL, which may let a descendant outer join become inner.
    PlanObjectSet childNonNullColumns = rewriteColumnSet(
        exprs_, context.nonNullColumns, prepared.reductionSubstitutions);
    if (prepared.joinType == velox::core::JoinType::kInner) {
      auto addIfDefaultNull = [&](ExprCP key) {
        if (!key->containsNonDefaultNullBehavior()) {
          childNonNullColumns.unionColumns(key);
        }
      };
      for (size_t i = 0; i < routed.leftKeys.size(); ++i) {
        addIfDefaultNull(routed.leftKeys[i]);
        addIfDefaultNull(routed.rightKeys[i]);
      }
    }

    PushdownContext leftContext = makeJoinInputContext(
        std::move(routed.leftInputPredicates),
        sideRequired,
        childNonNullColumns);
    PushdownContext rightContext = makeJoinInputContext(
        std::move(routed.rightInputPredicates),
        sideRequired,
        std::move(childNonNullColumns));
    allowJoinInputDeduplication(
        prepared.joinType,
        routed.leftKeys,
        routed.rightKeys,
        routed.joinPredicates,
        leftContext,
        rightContext);

    return rewriteJoinInputNodes(
        node,
        leftContext,
        rightContext,
        std::move(routed.leftKeys),
        std::move(routed.rightKeys),
        std::move(routed.joinPredicates));
  }

  // Restores predicates above the replacement and publishes its visible
  // output substitutions to the parent.
  NodeCP finishJoin(
      NodeCP replacement,
      RewrittenJoinInputs& rewritten,
      PrunedJoin& pruned,
      PushdownContext& context) {
    NodeCP result = maybeWrapFilter(replacement, std::move(pruned.above));
    rewritten.outputSubstitutions.retainVisible(
        result->outputColumns(), exprs_);
    context.outputSubstitutions = std::move(rewritten.outputSubstitutions);
    return result;
  }

  // Join: reduce outer to inner when possible, then route each pending
  // conjunct to one of: left input, right input, join filter, or
  // stay-above. The join's own filter conjuncts move according to the join
  // kind's match semantics. Neither path moves a nondeterministic conjunct
  // into an input, which would evaluate it once for rows the join multiplies.
  NodeCP rewriteJoin(const Join* node, PushdownContext& context) override {
    if (node->joinType() != velox::core::JoinType::kInner &&
        node->joinType() != velox::core::JoinType::kLeft &&
        node->joinType() != velox::core::JoinType::kRight &&
        node->joinType() != velox::core::JoinType::kFull &&
        node->joinType() != velox::core::JoinType::kLeftSemiFilter &&
        node->joinType() != velox::core::JoinType::kRightSemiFilter &&
        node->joinType() != velox::core::JoinType::kLeftSemiProject &&
        node->joinType() != velox::core::JoinType::kRightSemiProject &&
        node->joinType() != velox::core::JoinType::kAnti &&
        node->joinType() != velox::core::JoinType::kRightAnti &&
        node->joinType() != velox::core::JoinType::kCountingLeftSemiFilter &&
        node->joinType() != velox::core::JoinType::kCountingAnti) {
      if (NodeCP simplified = simplifyNeverMatchingJoin(node, context)) {
        return simplified;
      }
    }

    // A kLeftSemiProject keeps every left row and adds a mark, so with the
    // mark read by nobody the join has no effect and its left input stands in
    // its place.
    if (velox::core::isLeftSemiProjectJoin(node->joinType()) &&
        markIsDead(node->markColumn(), context)) {
      return rewrite(node->left(), context);
    }

    const PlanObjectSet leftColumns =
        PlanObjectSet::fromObjects(node->left()->outputColumns());
    const PlanObjectSet rightColumns =
        PlanObjectSet::fromObjects(node->right()->outputColumns());

    auto prepared = prepareJoin(node, context, leftColumns, rightColumns);

    ExprVector leftPending;
    ExprVector rightPending;

    propagateAcrossJoin(
        node,
        prepared.joinType,
        leftColumns,
        rightColumns,
        context.pending,
        leftPending,
        rightPending);

    if (prepared.joinType == velox::core::JoinType::kInner) {
      // Inner-join equi-key pairs let pending conjuncts cross to the
      // other side. If derivation produces a literal-false conjunct, the
      // join can't yield any rows.
      if (deriveTransitive(node, leftColumns, rightColumns, context.pending)) {
        return makeEmptyValues(node);
      }
    }

    const bool nullAware = prepared.fusedMark != nullptr
        ? prepared.fusedNullAware
        : node->nullAware();
    auto routed = JoinPredicatePlacement::route(
        node,
        prepared.joinType,
        nullAware,
        leftColumns,
        rightColumns,
        context.pending,
        std::move(leftPending),
        std::move(rightPending),
        builder());
    context.pending.clear();
    const bool nullAsValue = routed.nullAsValue;
    auto pruned = pruneJoin(node, context, prepared, routed);
    if (NodeCP lookup = tryRewriteIndexLookupJoin(
            node, context, prepared, routed, pruned)) {
      return lookup;
    }
    auto rewritten =
        rewriteJoinChildren(node, context, prepared, std::move(routed), pruned);
    auto simplified = nodeSimplifier_.make(
        Join::Key{
            rewritten.left,
            rewritten.right,
            prepared.joinType,
            std::move(rewritten.leftKeys),
            std::move(rewritten.rightKeys),
            std::move(rewritten.filter),
            nullAware,
            nullAsValue,
            std::move(pruned.outputColumns),
            std::move(pruned.sourceColumns),
            node->keyShipping()},
        {rewritten.left,
         std::move(rewritten.leftSubstitutions),
         node->left()->outputColumns()},
        {rewritten.right,
         std::move(rewritten.rightSubstitutions),
         node->right()->outputColumns()});
    NodeCP replacement = nodeSimplifier_.materialize(simplified);
    rewritten.outputSubstitutions = std::move(prepared.reductionSubstitutions);
    rewritten.outputSubstitutions.merge(simplified.substitutions);
    pruned.above = rewritten.outputSubstitutions.apply(pruned.above, exprs_);
    return finishJoin(replacement, rewritten, pruned, context);
  }

  // Conjuncts above a VectorSearch, by where they go.
  struct SearchPending {
    ExprVector probe;
    ExprVector build;
    ExprVector above;
  };

  // Splits 'pending', the conjuncts above 'node': a deterministic conjunct on
  // probe columns goes to the probe side, and on build columns to the build
  // side if 'toBuild'. The rest stay above, including a nondeterministic
  // conjunct: below, it would decide once for all the rows of a probe row.
  static SearchPending splitSearchPending(
      const VectorSearch& node,
      const ExprVector& pending,
      bool toBuild) {
    const PlanObjectSet probeColumns =
        PlanObjectSet::fromObjects(node.left()->outputColumns());
    const PlanObjectSet buildColumns =
        PlanObjectSet::fromObjects(node.right()->outputColumns());
    SearchPending split;
    for (ExprCP conjunct : pending) {
      if (conjunct->containsNonDeterministic()) {
        split.above.push_back(conjunct);
      } else if (conjunct->columns().isSubset(probeColumns)) {
        split.probe.push_back(conjunct);
      } else if (toBuild && conjunct->columns().isSubset(buildColumns)) {
        split.build.push_back(conjunct);
      } else {
        split.above.push_back(conjunct);
      }
    }
    return split;
  }

  // Returns the columns of 'input', an input of a search, that the search
  // reads: those 'keys' read, 'searchColumn', and 'sources'. Keeps the
  // input's column order.
  static ColumnVector searchReadColumns(
      NodeCP input,
      const ExprVector& keys,
      ColumnCP searchColumn,
      const ColumnVector& sources) {
    auto read = PlanObjectSet::columnsOf(keys);
    read.add(searchColumn);
    for (ColumnCP source : sources) {
      read.add(source);
    }
    ColumnVector columns;
    for (ColumnCP column : input->outputColumns()) {
      if (read.contains(column)) {
        columns.push_back(column);
      }
    }
    return columns;
  }

  // VectorSearch: a deterministic conjunct on probe columns pushes to the
  // probe side, and on build columns to the build side of an inner search. A
  // conjunct on the id or score, on the null-extended build columns of a left
  // search, or on both sides stays above, as does a nondeterministic one (see
  // splitSearchPending).
  NodeCP rewriteVectorSearch(const VectorSearch* node, PushdownContext& context)
      override {
    if (!node->searchesIndexes()) {
      // A deterministic filter on the queries' columns applies to the queries
      // before the search.
      auto split =
          splitSearchPending(*node, context.pending, /*toBuild=*/false);
      context.pending = std::move(split.above);
      NodeCP probe = split.probe.empty()
          ? node->left()
          : builder().make<Filter>({node->left(), std::move(split.probe)});

      // The build side, a table under filters and projections, is
      // pushed down and pruned as any input is, then expanded into searches of
      // the index's storage tables. A filter above the search stays above:
      // filtering the candidates is not filtering the k nearest.
      const ColumnVector buildRead = searchReadColumns(
          node->right(),
          node->rightKeys(),
          node->index(),
          node->sourceColumns());
      const std::function<void(NodeCP)> recordSearched = [&](NodeCP input) {
        if (input->is(NodeType::kScan)) {
          searchedTables_.insert(input->as<Scan>()->baseTable()->id());
        }
        for (NodeCP child : input->inputs()) {
          recordSearched(child);
        }
      };
      recordSearched(node->right());
      PushdownContext buildContext = makeChildContext({}, context);
      buildContext.required = PlanObjectSet::fromObjects(buildRead);
      buildContext.requiredAbove = buildContext.required;
      NodeCP build = rewrite(node->right(), buildContext);
      NodeSimplifier::SimplifiedNode search = nodeSimplifier_.make(
          node->key(),
          {probe, {}, {}},
          {build, std::move(buildContext.outputSubstitutions), buildRead});
      if (search.empty() || !search.node->is(NodeType::kVectorSearch)) {
        return finishSimplifiedNode(std::move(search), {}, context);
      }
      NodeCP plan = VectorIndexSearch::plan(
          *search.node->as<VectorSearch>(),
          probe,
          builder(),
          schema_,
          session_,
          evaluator_);
      return rewrite(plan, context);
    }

    auto split = splitSearchPending(
        *node,
        context.pending,
        /*toBuild=*/node->joinType() == velox::core::JoinType::kInner);
    context.pending.clear();
    ExprVector blocked = std::move(split.above);

    PlanObjectSet requiredOutputs = context.required;
    requiredOutputs.unionColumns(blocked);
    ColumnVector outputColumns;
    ColumnVector sourceColumns;
    for (size_t i = 0; i < node->outputColumns().size(); ++i) {
      if (requiredOutputs.contains(node->outputColumns()[i])) {
        outputColumns.push_back(node->outputColumns()[i]);
        sourceColumns.push_back(node->sourceColumns()[i]);
      }
    }

    // Each input supplies what the search reads from it and the outputs it
    // sources.
    ColumnVector probeRead = searchReadColumns(
        node->left(), node->leftKeys(), node->embedding(), sourceColumns);
    ColumnVector buildRead = searchReadColumns(
        node->right(), node->rightKeys(), node->index(), sourceColumns);

    auto rewriteSide =
        [&](NodeCP input, ExprVector pending, const ColumnVector& read) {
          PushdownContext child = makeChildContext(std::move(pending), context);
          child.required = PlanObjectSet::fromObjects(read);
          child.required.unionColumns(child.pending);
          child.requiredAbove = PlanObjectSet::fromObjects(read);
          NodeCP rewritten = rewrite(input, child);
          return NodeSimplifier::SimplifiedNode{
              rewritten, std::move(child.outputSubstitutions), read};
        };
    NodeSimplifier::SimplifiedNode probe =
        rewriteSide(node->left(), std::move(split.probe), probeRead);
    NodeSimplifier::SimplifiedNode build =
        rewriteSide(node->right(), std::move(split.build), buildRead);

    VectorSearch::Key key = node->key();
    key.left = probe.node;
    key.right = build.node;
    key.outputColumns = std::move(outputColumns);
    key.sourceColumns = std::move(sourceColumns);
    NodeSimplifier::SimplifiedNode simplified = nodeSimplifier_.make(
        std::move(key), std::move(probe), std::move(build));
    return finishSimplifiedNode(
        std::move(simplified), std::move(blocked), context);
  }

  // Scan: pending conjuncts reach the table, and the connector decides which
  // of them it will evaluate. The ones it rejects become a Filter over the
  // Scan, and the columns they read join the Scan's output.
  NodeCP rewriteScan(const Scan* node, PushdownContext& context) override {
    ExprVector filters = std::move(context.pending);
    context.pending.clear();
    if (std::any_of(filters.begin(), filters.end(), isConstantFalse)) {
      return makeEmptyValues(node);
    }
    PlanObjectSet impliedFilterSet;
    if (connectorPushdown_ == PushdownAndPrunePass::ConnectorPushdown::kOffer) {
      ExprVector impliedFilters;
      for (ExprCP derivedFilter :
           ImpliedFilters::deriveForColumns(filters, exprs_)) {
        if (simplifier_.simplifyFilter({derivedFilter}, impliedFilters)) {
          return makeEmptyValues(node);
        }
      }

      PlanObjectSet offeredFilterSet = PlanObjectSet::fromObjects(filters);
      std::erase_if(impliedFilters, [&](ExprCP filter) {
        if (offeredFilterSet.contains(filter)) {
          return true;
        }
        offeredFilterSet.add(filter);
        return false;
      });
      impliedFilterSet.unionObjects(impliedFilters);
      appendAll(filters, impliedFilters);
    }

    ColumnVector survivingOutputs;
    survivingOutputs.reserve(node->outputColumns().size());
    for (ColumnCP column : node->outputColumns()) {
      if (context.requiredAbove.contains(column)) {
        survivingOutputs.push_back(column);
      }
    }

    ExprVector rejected;
    const TableAccessHandle* handle =
        negotiate(*node->baseTable(), survivingOutputs, filters, rejected);
    // Implied filters are optional pushdown opportunities because the
    // original filters that imply them remain in the plan.
    std::erase_if(rejected, [&](ExprCP filter) {
      return impliedFilterSet.contains(filter);
    });
    if (rejected.empty()) {
      return nodeSimplifier_
          .make(
              Scan::Key{node->baseTable(), std::move(survivingOutputs), handle})
          .node;
    }

    // The rejected conjuncts are evaluated above the scan, so the scan must
    // read what they reference.
    const auto rejectedColumns = PlanObjectSet::columnsOf(rejected);
    ColumnVector scanOutputs = survivingOutputs;
    for (ColumnCP column : node->baseTable()->columns) {
      if (rejectedColumns.contains(column) &&
          std::find(scanOutputs.begin(), scanOutputs.end(), column) ==
              scanOutputs.end()) {
        scanOutputs.push_back(column);
      }
    }
    // The Filter this rewrite puts above the scan reads only columns the scan
    // produces.
    const PlanObjectSet scanOutputSet = PlanObjectSet::fromObjects(scanOutputs);
    rejectedColumns.forEach<Column>([&](ColumnCP column) {
      VELOX_CHECK(
          scanOutputSet.contains(column),
          "A rejected filter reads a column the scan does not produce: {}",
          column->name());
    });

    const bool readsExtraColumns = scanOutputs.size() > survivingOutputs.size();
    NodeCP scan =
        nodeSimplifier_
            .make(Scan::Key{node->baseTable(), std::move(scanOutputs), handle})
            .node;
    NodeCP filter = builder().make<Filter>({scan, std::move(rejected)});
    if (!readsExtraColumns || context.consumerDropsExtraColumns) {
      return filter;
    }
    // The columns only the rejected conjuncts read stop here: nothing above
    // asked for them, and carrying them would widen every operator between
    // this scan and the query's output.
    ExprVector passThrough(survivingOutputs.begin(), survivingOutputs.end());
    return builder().make<Project>(
        {filter, std::move(passThrough), std::move(survivingOutputs)});
  }

  // Offers 'filters' to the connector for 'baseTable' read as 'outputColumns'
  // and returns the resulting handle, appending the conjuncts the connector
  // rejected to 'rejected'. Returns null, rejecting everything, when the
  // caller asked for no connector pushdown, and for a table a vector search
  // reads (see VectorIndexSearch): the search reads the index's storage tables
  // in its place.
  const TableAccessHandle* negotiate(
      const BaseTable& baseTable,
      const ColumnVector& outputColumns,
      const ExprVector& filters,
      ExprVector& rejected) {
    if (searchedTables_.contains(baseTable.id())) {
      appendAll(rejected, filters);
      return nullptr;
    }
    if (connectorPushdown_ == PushdownAndPrunePass::ConnectorPushdown::kSkip) {
      appendAll(rejected, filters);
      return nullptr;
    }
    const auto it = negotiatedByBaseTableId_.find(baseTable.id());
    if (it != negotiatedByBaseTableId_.end()) {
      // A rewrite that duplicated a subtree can present one Scan twice. The
      // connector is asked once, so the second visit must be offering the same
      // predicates and reading no more columns; otherwise its predicates would
      // be silently dropped or it would read a column with no handle. The
      // paths are not compared: access accumulates as the walk descends, so
      // the second visit legitimately sees a superset of what the handle was
      // built for.
      VELOX_CHECK(
          it->second.filters == filters,
          "Two reads of one table offer the connector different filters: {}",
          baseTable.schemaTable->name());
      for (ColumnCP column : outputColumns) {
        VELOX_CHECK(
            it->second.handle->columnHandles.contains(column),
            "Two reads of one table read different columns: {}.{}",
            baseTable.schemaTable->name(),
            column->name());
      }
      appendAll(rejected, it->second.rejected);
      return it->second.handle;
    }
    ExprVector rejectedHere;
    const TableAccessHandle* handle = builder().takeTableAccessHandle(
        TableAccessHandle::buildScan(
            baseTable,
            outputColumns,
            filters,
            [this](ColumnCP column) {
              return toSubfields(
                  column->schemaName(),
                  access_.subfieldsOf(column),
                  /*mapKeysAsFields=*/false);
            },
            session_,
            evaluator_,
            rejectedHere));
    appendAll(rejected, rejectedHere);
    negotiatedByBaseTableId_.emplace(
        baseTable.id(), Negotiated{handle, filters, std::move(rejectedHere)});
    return handle;
  }

  NodeCP rewriteValues(const Values* node, PushdownContext& context) override {
    // Keep every column the output needs (`required`) plus every column a
    // pending conjunct reads: maybeWrapFilter re-materializes those conjuncts
    // as a Filter over this Values, so their columns must survive.
    PlanObjectSet keep = context.required;
    keep.unionColumns(context.pending);

    ColumnVector survivingOutputs;
    QGVector<velox::column_index_t> survivingChannels;
    const auto& outputColumns = node->outputColumns();
    const auto& channels = node->channels();
    for (size_t i = 0; i < outputColumns.size(); ++i) {
      if (keep.contains(outputColumns[i])) {
        survivingOutputs.push_back(outputColumns[i]);
        survivingChannels.push_back(channels[i]);
      }
    }

    auto simplified = nodeSimplifier_.make(
        Values::Key{
            node->source(),
            node->rows(),
            survivingOutputs,
            std::move(survivingChannels)});
    if (!simplified.empty()) {
      simplified.originalColumns = std::move(survivingOutputs);
    }
    NodeCP valuesNode = simplified.node;
    simplified = nodeSimplifier_.make(
        Filter::Key{valuesNode, std::move(context.pending)},
        std::move(simplified));
    if (simplified.empty()) {
      context.outputSubstitutions.clear();
      return nodeSimplifier_.materialize(simplified);
    }
    context.outputSubstitutions = std::move(simplified.substitutions);
    return simplified.node;
  }

  // Internal nodes — recurse with empty pending via `blockAt`:
  NodeCP rewriteLimit(const Limit* node, PushdownContext& context) override {
    return blockAt(context, [&](PushdownContext& empty) -> NodeCP {
      const int64_t cap = node->offsetPlusCount();
      if (node->input()->is(NodeType::kWindow) &&
          cap <= std::numeric_limits<int32_t>::max()) {
        empty.rankLimit = static_cast<int32_t>(cap);
      }
      NodeCP newInput = rewrite(node->input(), empty);

      // A row_number over one partition, capped at the same count, already
      // emits exactly the rows this limit would keep.
      if (node->offset() == 0 && newInput->is(NodeType::kTopNRowNumber)) {
        const auto* ranking = newInput->as<TopNRowNumber>();
        if (ranking->partitionKeys().empty() &&
            ranking->limit() == node->count() &&
            ranking->rankFunction() ==
                velox::core::TopNRowNumberNode::RankFunction::kRowNumber) {
          return newInput;
        }
      }

      auto simplified = nodeSimplifier_.make(
          Limit::Key{newInput, node->offset(), node->count()},
          {newInput,
           std::move(empty.outputSubstitutions),
           node->input()->outputColumns()});
      empty.outputSubstitutions = std::move(simplified.substitutions);
      return nodeSimplifier_.materialize(simplified);
    });
  }

  // Sort: pending passes through unchanged — order has no row-set
  // effect. The sort keys must survive in the child's outputs.
  NodeCP rewriteSort(const Sort* node, PushdownContext& context) override {
    // With no column of this node read above, its rows are indistinguishable
    // and their order cannot be observed: `SELECT 1 FROM t ORDER BY x` is
    // `SELECT 1 FROM t`. Dropping the Sort also frees its keys to be pruned.
    if (!context.requiredAbove.containsAny(node->outputColumns()) &&
        !context.requiredAbove.hasIntersection(context.mintedColumns)) {
      return rewrite(node->input(), context);
    }
    context.required.unionColumns(node->orderKeys());
    context.requiredAbove.unionColumns(node->orderKeys());
    // A Sort outputs its input's columns, so it is not the consumer the flag
    // describes.
    context.consumerDropsExtraColumns = false;
    NodeCP newInput = rewrite(node->input(), context);
    auto simplified = nodeSimplifier_.make(
        Sort::Key{newInput, node->orderKeys(), node->orderTypes()},
        {newInput, std::move(context.outputSubstitutions)});
    context.outputSubstitutions = std::move(simplified.substitutions);
    return simplified.node;
  }

  // Returns true when 'node' already emits rows in the order 'keys' / 'types'
  // ask for. A Window over a single partition sorts its output, and a
  // pass-through Project above it keeps that order. Pass a rewritten node: a
  // Window specialized into a ranking node does not order its output.
  bool emitsInOrder(
      NodeCP node,
      const ExprVector& keys,
      const OrderTypeVector& types) {
    ExprVector mapped(keys);
    while (node->is(NodeType::kProject)) {
      const auto* project = node->as<Project>();
      const auto& outputs = project->outputColumns();
      for (ExprCP& key : mapped) {
        const auto it = std::find(outputs.begin(), outputs.end(), key);
        if (it == outputs.end()) {
          return false;
        }
        key = project->exprs()[it - outputs.begin()];
      }
      node = project->input();
    }

    if (!node->is(NodeType::kWindow)) {
      return false;
    }
    const auto* window = node->as<Window>();
    return window->partitionKeys().empty() &&
        window->orderKeys().size() >= mapped.size() &&
        std::equal(mapped.begin(), mapped.end(), window->orderKeys().begin()) &&
        std::equal(types.begin(), types.end(), window->orderTypes().begin());
  }

  // TopN: a filter barrier like Limit (its bound depends on the row set), and
  // its order keys must survive in the child like Sort.
  NodeCP rewriteTopN(const TopN* node, PushdownContext& context) override {
    return blockAt(context, [&](PushdownContext& empty) -> NodeCP {
      // With no column read above, only the row count the TopN keeps is
      // observable, which a Limit keeps as well. The conjuncts blocked here
      // filter the rows the TopN keeps, so `empty.requiredAbove` includes the
      // columns they read.
      if (!empty.requiredAbove.containsAny(node->outputColumns())) {
        NodeCP newInput = rewrite(node->input(), empty);
        return nodeSimplifier_.materialize(nodeSimplifier_.make(
            Limit::Key{newInput, node->offset(), node->count()},
            {newInput, {}, {}}));
      }
      empty.required.unionColumns(node->orderKeys());
      empty.requiredAbove.unionColumns(node->orderKeys());

      // Sorting by what the window below ranks on means a row past rank
      // 'offset + count' in its partition has that many rows before it here
      // too, so it cannot survive this TopN: the window can cap partitions
      // there.
      const int64_t cap = node->offsetPlusCount();
      const bool ordersAgree = node->input()->is(NodeType::kWindow) &&
          node->orderKeys() == node->input()->as<Window>()->orderKeys() &&
          node->orderTypes() == node->input()->as<Window>()->orderTypes();
      if (ordersAgree && cap <= std::numeric_limits<int32_t>::max()) {
        empty.rankLimit = static_cast<int32_t>(cap);
      }

      NodeCP newInput = rewrite(node->input(), empty);
      auto simplified = nodeSimplifier_.make(
          TopN::Key{
              newInput,
              node->orderKeys(),
              node->orderTypes(),
              node->offset(),
              node->count()},
          {newInput,
           std::move(empty.outputSubstitutions),
           node->input()->outputColumns()});
      empty.outputSubstitutions = std::move(simplified.substitutions);
      if (simplified.empty()) {
        return nodeSimplifier_.materialize(simplified);
      }

      // A Window over a single partition emits its rows in order-key order, so
      // a TopN asking for that same order only has to count rows.
      if (simplified.node->is(NodeType::kTopN) &&
          emitsInOrder(
              newInput,
              simplified.node->as<TopN>()->orderKeys(),
              simplified.node->as<TopN>()->orderTypes())) {
        return builder().make<Limit>({newInput, node->offset(), node->count()});
      }

      // The cap only reduces the rows the TopN sees; the TopN itself stays,
      // because a ranking node emits each partition greatest-rank first rather
      // than in order-key order. It can go once
      // https://github.com/facebookincubator/velox/issues/18494 makes a ranking
      // node's output order match a Window's.
      return simplified.node;
    });
  }

  // GroupId is a barrier: a conjunct on a key GroupId NULLs for some set can't
  // push below it. The input must supply the key expressions GroupId replicates
  // on and the aggregation inputs read above, which GroupId passes through.
  // When expressions moved below the GroupId, it also passes through what each
  // reads once rewritten below.
  NodeCP rewriteGroupId(const GroupId* node, PushdownContext& context)
      override {
    const auto moved = placement_.takeMovedBelow(node);
    PlanObjectSet readAbove =
        moved.has_value() ? moved->readAbove : context.requiredAbove;
    readAbove.unionColumns(context.pending);
    return blockAt(context, [&](PushdownContext& empty) -> NodeCP {
      ExprVector aggregationInputs;
      for (ExprCP input : node->aggregationInputs()) {
        if (readAbove.contains(input)) {
          aggregationInputs.push_back(input);
        }
      }
      empty.required.unionColumns(node->groupingKeys());
      empty.required.unionColumns(aggregationInputs);
      empty.requiredAbove.unionColumns(node->groupingKeys());
      empty.requiredAbove.unionColumns(aggregationInputs);
      NodeCP newInput = rewrite(node->input(), empty);
      if (moved.has_value()) {
        const auto passedThrough =
            PlanObjectSet::fromObjects(aggregationInputs);
        movedReads(*moved, empty.outputSubstitutions)
            .forEach<Column>([&](ColumnCP column) {
              if (!passedThrough.contains(column)) {
                aggregationInputs.push_back(column);
              }
            });
      }
      ColumnVector outputColumns = node->groupingKeyColumns();
      for (ExprCP input : aggregationInputs) {
        outputColumns.push_back(input->as<Column>());
      }
      outputColumns.push_back(node->groupId());
      auto simplified = nodeSimplifier_.make(
          GroupId::Key{
              newInput,
              node->groupingKeys(),
              std::move(aggregationInputs),
              node->groupingSets(),
              node->groupingKeyColumns(),
              node->groupId(),
              std::move(outputColumns)},
          {newInput, std::move(empty.outputSubstitutions)});
      empty.outputSubstitutions = std::move(simplified.substitutions);
      return nodeSimplifier_.materialize(simplified);
    });
  }

  NodeCP rewriteMarkDistinct(
      const MarkDistinct* /*node*/,
      PushdownContext& /*context*/) override {
    VELOX_FAIL("MarkDistinct is added by physical planning, after pushdown");
  }

  // Unnest: conjuncts referencing only replicated (pre-unnest) columns
  // push below. Conjuncts that touch any unnest-produced column or the
  // ordinality column stay above — those don't exist on the input. So do
  // nondeterministic conjuncts, since one input row yields many output rows.
  NodeCP rewriteUnnest(const Unnest* node, PushdownContext& context) override {
    const PlanObjectSet outputOnlyColumns = unnestProducedColumns(*node);
    auto [pushable, blocked] = splitAtUnnest(*node, context.pending);

    // Columns this Unnest must still produce: those the consumer requires plus
    // the columns read by conjuncts that stay above. When expressions moved
    // below the Unnest, the consumer requires what is read above other than
    // through them, and what each reads once rewritten below. The marker keeps
    // the rows of an empty unnested value rather than carrying a value of its
    // own, so dropping it would drop those rows; keep it whether or not it is
    // read.
    const auto moved = placement_.takeMovedBelow(node);
    PlanObjectSet outputsKept =
        moved.has_value() ? moved->readAbove : context.requiredAbove;
    outputsKept.unionColumns(blocked);
    if (node->isOuter()) {
      outputsKept.add(node->markerColumn());
    }

    // Drop the replicated (pass-through) columns and ordinality column the
    // consumer no longer needs. These must leave the replicated/ordinality
    // fields and the output set together: Unnest requires both to appear in
    // outputColumns. Columns still read by pushed-down conjuncts remain
    // required of the input via 'pushable'.
    const auto replicatedKept = [&]() {
      ColumnVector kept;
      kept.reserve(node->replicatedColumns().size());
      for (ColumnCP column : node->replicatedColumns()) {
        if (outputsKept.contains(column)) {
          kept.push_back(column);
        }
      }
      return kept;
    };
    ColumnVector survivingReplicated = replicatedKept();
    ColumnCP survivingOrdinality = node->ordinalityColumn() != nullptr &&
            outputsKept.contains(node->ordinalityColumn())
        ? node->ordinalityColumn()
        : nullptr;

    ColumnCP survivingMarker = node->markerColumn();

    const bool collapseDuplicates = context.mayDropDuplicates &&
        builder().functionNames().cardinality != nullptr &&
        builder().functionNames().lte != nullptr && !node->isOuter() &&
        blocked.empty() && !outputsKept.hasIntersection(outputOnlyColumns);

    PushdownContext childContext =
        makeChildContext(std::move(pushable), context);
    // Unnest computes the output rows of each input row from that row alone.
    childContext.nonNullColumns = context.nonNullColumns;
    childContext.required.unionColumns(node->unnestExpressions());
    childContext.required.unionObjects(survivingReplicated);
    childContext.required.unionColumns(blocked);
    childContext.requiredAbove = childContext.required;
    childContext.mayDropDuplicates = collapseDuplicates;
    // This collapse still evaluates the collection once per input row. A
    // child collapse could remove input rows and change its evaluation count.
    for (ExprCP expr : node->unnestExpressions()) {
      if (expr->containsNonDeterministic()) {
        childContext.mayDropDuplicates = false;
        break;
      }
    }
    NodeCP newInput = rewrite(node->input(), childContext);
    ExprVector unnestExpressions = node->unnestExpressions();
    if (moved.has_value()) {
      outputsKept.unionSet(
          movedReads(*moved, childContext.outputSubstitutions));
      survivingReplicated = replicatedKept();
    }

    // A column computed below this Unnest for a consumer above, which it
    // repeats in place of the columns the computation reads.
    ColumnVector computedBelow;
    {
      const auto replicated =
          PlanObjectSet::fromObjects(node->replicatedColumns());
      for (ColumnCP column : newInput->outputColumns()) {
        if (outputsKept.contains(column) && !replicated.contains(column) &&
            !outputOnlyColumns.contains(column)) {
          computedBelow.push_back(column);
        }
      }
    }
    appendAll(survivingReplicated, computedBelow);

    if (collapseDuplicates) {
      applyOutputSubstitutions(childContext, unnestExpressions, blocked);
      const auto* one = builder().makeLiteral(
          velox::Variant(int64_t{1}), toType(velox::BIGINT()));
      ExprVector nonEmpty;
      nonEmpty.reserve(unnestExpressions.size());
      // UNNEST pads shorter collections to the longest one, so an input row
      // produces output exactly when at least one collection is non-empty.
      for (ExprCP expression : unnestExpressions) {
        nonEmpty.push_back(exprs_.makeLessThanOrEqual(
            one, exprs_.makeCardinality(expression)));
      }
      NodeCP filtered = nodeSimplifier_.materialize(nodeSimplifier_.make(
          Filter::Key{newInput, ExprVector{exprs_.orAll(nonEmpty)}},
          {newInput, {}, {}}));
      return finishSimplifiedNode(
          {narrowed(filtered, context),
           std::move(childContext.outputSubstitutions)},
          {},
          context);
    }

    // Unnest accepts a subset of structured-field outputs as
    // `outputColumns`; drop entries the consumer doesn't need.
    ColumnVector survivingOutputs;
    survivingOutputs.reserve(node->outputColumns().size());
    for (ColumnCP column : node->outputColumns()) {
      if (outputsKept.contains(column)) {
        survivingOutputs.push_back(column);
      }
    }
    appendAll(survivingOutputs, computedBelow);
    auto simplified = nodeSimplifier_.make(
        Unnest::Key{
            newInput,
            std::move(unnestExpressions),
            std::move(survivingReplicated),
            node->unnestColumns(),
            survivingOrdinality,
            survivingMarker,
            std::move(survivingOutputs)},
        {newInput, std::move(childContext.outputSubstitutions)});
    return finishSimplifiedNode(
        std::move(simplified), std::move(blocked), context);
  }

  // The positions of the columns in 'columns' that 'set' contains.
  static std::vector<size_t> positionsIn(
      const ColumnVector& columns,
      const PlanObjectSet& set) {
    std::vector<size_t> positions;
    for (size_t i = 0; i < columns.size(); ++i) {
      if (set.contains(columns[i])) {
        positions.push_back(i);
      }
    }
    return positions;
  }

  // The columns at 'positions' in 'columns'.
  static ColumnVector columnsAt(
      const ColumnVector& columns,
      const std::vector<size_t>& positions) {
    ColumnVector selected;
    selected.reserve(positions.size());
    for (size_t i : positions) {
      selected.push_back(columns[i]);
    }
    return selected;
  }

  // UnionAll: each leg receives the same conjuncts rewritten in terms of that
  // leg's input columns. The UnionAll produces the columns its consumers read
  // for the expressions that moved into its legs; see 'settleIntoLegs'.
  NodeCP rewriteUnionAll(const UnionAll* node, PushdownContext& context)
      override {
    const auto moved = placement_.takeMovedBelow(node);
    std::vector<NodeSimplifier::SimplifiedNode> legs =
        rewriteLegs(node, moved, context);
    UnionAllSettled settled = settleIntoLegs(
        moved, moved.has_value() ? moved->readAbove : context.required, legs);

    const std::vector<size_t> positions =
        positionsIn(node->outputColumns(), settled.keptOutputs);
    ColumnVector outputColumns = columnsAt(node->outputColumns(), positions);
    appendAll(outputColumns, settled.newOutputs);
    NodeVector newInputs;
    QGVector<ColumnVector> newLegColumns;
    for (size_t legIndex = 0; legIndex < legs.size(); ++legIndex) {
      newLegColumns.push_back(feedLeg(
          legs[legIndex],
          columnsAt(node->legColumns()[legIndex], positions),
          settled.legFeeds[legIndex]));
      newInputs.push_back(legs[legIndex].node);
    }
    auto simplified = nodeSimplifier_.make(
        UnionAll::Key{
            std::move(newInputs),
            std::move(newLegColumns),
            std::move(outputColumns)},
        std::move(legs));
    simplified.substitutions.setAll(settled.substitutions);
    context.outputSubstitutions = std::move(simplified.substitutions);
    return nodeSimplifier_.materialize(simplified);
  }

  // Rewrites each leg of 'node' with the pending conjuncts in terms of its
  // columns. Each leg outputs the columns for the outputs 'context' requires,
  // and the columns each expression in 'moved' reads in it, which the
  // UnionAll may compute the expression from.
  std::vector<NodeSimplifier::SimplifiedNode> rewriteLegs(
      const UnionAll* node,
      const std::optional<ProjectionPlacement::MovedBelow>& moved,
      PushdownContext& context) {
    PlanObjectSet required = context.required;
    if (moved.has_value()) {
      for (const auto& expression : moved->expressions) {
        required.unionColumns(expression.above);
      }
    }
    const std::vector<size_t> requiredPositions =
        positionsIn(node->outputColumns(), required);
    std::vector<NodeSimplifier::SimplifiedNode> legs;
    legs.reserve(node->inputs().size());
    for (size_t legIndex = 0; legIndex < node->inputs().size(); ++legIndex) {
      const ColumnVector& legColumns = node->legColumns()[legIndex];
      PushdownContext legContext;
      legContext.pending = exprs_.substitute(
          context.pending, node->outputColumns(), toExprs(legColumns));
      legContext.required.unionObjects(
          columnsAt(legColumns, requiredPositions));
      legContext.required.unionColumns(legContext.pending);
      legContext.requiredAbove = legContext.required;
      legContext.nonNullColumns = context.nonNullColumns;
      NodeCP newLeg = rewrite(node->inputs()[legIndex], legContext);
      legs.push_back({newLeg, std::move(legContext.outputSubstitutions)});
    }
    context.pending.clear();
    return legs;
  }

  // What a UnionAll outputs once the expressions that moved into its legs are
  // settled.
  struct UnionAllSettled {
    // The UnionAll's existing outputs to keep.
    PlanObjectSet keptOutputs;
    // The column the UnionAll produces for each expression its consumers read
    // through a column.
    ColumnVector newOutputs;
    // Per leg, the expression that feeds each of 'newOutputs'.
    std::vector<ExprVector> legFeeds;
    // Maps each such expression, as the node above reads it, to its column.
    PlanSubstitutions substitutions;
  };

  // Settles the expressions in 'moved' over the rewritten 'legs' of a
  // UnionAll. 'readAbove' are the outputs read other than through them. The
  // UnionAll produces a column for an expression:
  // - minted above it: the expression's column;
  // - that a leg rewrites to read a column minted in at least one leg: a new
  // minted
  //   column.
  // Each leg feeds that column with the expression as it rewrote it. Any other
  // expression keeps the outputs it reads.
  UnionAllSettled settleIntoLegs(
      const std::optional<ProjectionPlacement::MovedBelow>& moved,
      PlanObjectSet readAbove,
      const std::vector<NodeSimplifier::SimplifiedNode>& legs) {
    UnionAllSettled settled{
        .keptOutputs = std::move(readAbove),
        .legFeeds = std::vector<ExprVector>(legs.size())};
    if (!moved.has_value()) {
      return settled;
    }
    for (const auto& expression : moved->expressions) {
      ExprVector feeds;
      bool minted = false;
      for (size_t legIndex = 0; legIndex < legs.size(); ++legIndex) {
        ExprCP feed = legs[legIndex].substitutions.apply(
            expression.below[legIndex], exprs_);
        minted |= readsMinted(feed);
        feeds.push_back(feed);
      }
      if (expression.column == nullptr && !minted) {
        settled.keptOutputs.unionColumns(expression.above);
        continue;
      }
      ColumnCP output = expression.column != nullptr
          ? expression.column
          : placement_.newMintedColumn(expression.above);
      settled.newOutputs.push_back(output);
      for (size_t legIndex = 0; legIndex < legs.size(); ++legIndex) {
        settled.legFeeds[legIndex].push_back(feeds[legIndex]);
      }
      settled.substitutions.set(expression.above, output);
    }
    return settled;
  }

  // Returns 'legColumns' followed by a column of 'leg' for each of 'feeds'. A
  // feed that is not a column of the leg is computed in a Project over it,
  // once however many of 'feeds' it is.
  ColumnVector feedLeg(
      NodeSimplifier::SimplifiedNode& leg,
      ColumnVector legColumns,
      const ExprVector& feeds) {
    PlanObjectSet passed = PlanObjectSet::fromObjects(legColumns);
    ExprVector computed;
    ColumnVector computedColumns;
    folly::F14FastMap<ExprCP, ColumnCP> computedAs;
    for (ExprCP feed : feeds) {
      if (feed->isColumn()) {
        legColumns.push_back(feed->as<Column>());
        passed.add(feed->as<Column>());
        continue;
      }
      auto [it, inserted] = computedAs.emplace(feed, nullptr);
      if (inserted) {
        it->second = Column::create("__p", feed->value());
        computed.push_back(feed);
        computedColumns.push_back(it->second);
      }
      legColumns.push_back(it->second);
    }
    if (!computed.empty()) {
      leg = projectOver(
          std::move(leg),
          passed.toObjects<Column>(),
          std::move(computed),
          std::move(computedColumns));
    }
    return legColumns;
  }

  // Inference: conjuncts that read the call's result stay above; the others,
  // including nondeterministic ones, push below, so the call runs only on the
  // rows they keep.
  NodeCP rewriteInference(const Inference* node, PushdownContext& context)
      override {
    PlanObjectSet callColumns;
    callColumns.unionColumns(node->call());
    return rewritePerRowNode(
        node->input(),
        perRowProducedColumns(node),
        callColumns,
        context,
        [&](NodeCP newInput,
            PlanSubstitutions substitutions,
            bool /*producedColumnsRead*/) {
          ColumnVector outputColumns = newInput->outputColumns();
          outputColumns.push_back(node->result());
          return nodeSimplifier_.make(
              Inference::Key{
                  newInput,
                  node->call(),
                  node->result(),
                  std::move(outputColumns)},
              {newInput, std::move(substitutions)});
        });
  }

  // PythonCall: conjuncts that read a call's result stay above; the others,
  // including nondeterministic ones, push below, so the calls run only on the
  // rows they keep. A call is kept while something above or a later kept call
  // reads its result; with none kept, the node is dropped.
  NodeCP rewritePythonCall(const PythonCall* node, PushdownContext& context)
      override {
    const PlanObjectSet results = perRowProducedColumns(node);
    PlanObjectSet readAbove = context.requiredAbove;
    readAbove.unionColumns(context.pending);

    QGVector<PythonCall::Call> kept;
    PlanObjectSet needed = readAbove;
    for (auto it = node->calls().rbegin(); it != node->calls().rend(); ++it) {
      if (needed.contains(it->result)) {
        kept.push_back(*it);
        needed.unionColumns(it->args);
      }
    }
    std::ranges::reverse(kept);

    PlanObjectSet readColumns;
    for (const auto& call : kept) {
      readColumns.unionColumns(call.args);
    }
    readColumns.except(results);

    return rewritePerRowNode(
        node->input(),
        results,
        readColumns,
        context,
        [&](NodeCP newInput,
            PlanSubstitutions substitutions,
            bool /*producedColumnsRead*/) -> NodeSimplifier::SimplifiedNode {
          if (kept.empty()) {
            return {newInput, std::move(substitutions)};
          }
          // The output keeps only the input columns and results read above,
          // including a column computed below for a consumer above.
          return nodeSimplifier_.make(
              PythonCall::Key{
                  newInput,
                  kept,
                  PythonCall::outputColumnsIn(newInput, kept, readAbove)},
              {newInput, std::move(substitutions)});
        });
  }

  // How 'node' treats the conjuncts pending above it: the node a ranking
  // Window specializes into, and the conjuncts that push below it and that
  // stay above.
  struct WindowSplit {
    std::optional<RankFusion> fusion;
    ExprVector pushable;
    ExprVector blocked;
    // The partition keys that are columns. A conjunct reading only these
    // pushes below.
    PlanObjectSet partitionKeyColumns;
  };

  // Conjuncts referencing only partition keys push below; the rest stay above
  // (or, for a bound the ranking node absorbs, are consumed).
  WindowSplit splitAtWindow(
      const Window* node,
      const ExprVector& pending,
      std::optional<int32_t> rankLimit) {
    WindowSplit split{
        .fusion = detectRankFusion(
            node, pending, rankLimit, builder().functionNames(), exprs_)};
    for (ExprCP key : node->partitionKeys()) {
      if (key->is(PlanType::kColumnExpr)) {
        split.partitionKeyColumns.add(key->as<Column>());
      }
    }

    const ColumnCP constantRank =
        constantRankColumn(node, builder().functionNames());
    for (ExprCP conjunct : pending) {
      if (split.fusion && conjunct == split.fusion->consumedPredicate) {
        if (split.fusion->remainingPredicate != nullptr) {
          split.blocked.push_back(split.fusion->remainingPredicate);
        }
        continue;
      }
      // A predicate that every row satisfies selects nothing away.
      if (constantRank != nullptr &&
          holdsAtRankOne(conjunct, constantRank, builder().functionNames())) {
        continue;
      }
      const auto& columns = conjunct->columns();
      // Exclude constant predicates: `isSubset` is vacuously true on an
      // empty set, so without `!empty()` a constant would push.
      if (!columns.empty() && columns.isSubset(split.partitionKeyColumns)) {
        split.pushable.push_back(conjunct);
      } else {
        split.blocked.push_back(conjunct);
      }
    }
    blockNondeterministic(split.pushable, split.blocked);
    return split;
  }

  // Window: conjuncts whose columns are all direct partition-key
  // columns push below — within a partition those values are
  // constant, so a deterministic conjunct keeps or drops the partition whole.
  // All others stay above, as do nondeterministic conjuncts, which would
  // instead thin a partition and change what the window functions read.
  // Non-NULL hints from above pass below only for partition-key columns.
  // A single ranking function then specializes into the cheapest node
  // that computes it; anything else stays a Window with unread functions
  // pruned.
  NodeCP rewriteWindow(const Window* node, PushdownContext& context) override {
    auto [fusion, pushable, blocked, partitionKeyColumns] =
        splitAtWindow(node, context.pending, context.rankLimit);

    PlanObjectSet outputsKept = context.requiredAbove;
    outputsKept.unionColumns(blocked);

    PushdownContext childContext;
    childContext.pending = std::move(pushable);
    childContext.required = context.required;
    childContext.required.unionColumns(node->partitionKeys());
    childContext.required.unionColumns(node->orderKeys());
    childContext.required.unionColumns(blocked);
    // Rows with a NULL partition key form partitions of their own, and every
    // output row of those partitions holds that NULL.
    childContext.nonNullColumns = context.nonNullColumns;
    childContext.nonNullColumns.intersect(partitionKeyColumns);

    NodeCP result;
    if (fusion) {
      result = specializeRanking(
          node, *fusion, childContext, outputsKept, std::move(blocked));
    } else {
      result = pruneWindowFunctions(
          node, childContext, outputsKept, std::move(blocked));
    }
    return finishSimplifiedNode(
        {result, std::move(childContext.outputSubstitutions)}, {}, context);
  }

  // Replaces a single-ranking-function Window with the node that computes it
  // most cheaply: RowNumber when the rows need no ordering, TopNRowNumber when
  // an ordered ranking is bounded by a per-partition limit.
  NodeCP specializeRanking(
      const Window* node,
      const RankFusion& fusion,
      PushdownContext& childContext,
      const PlanObjectSet& outputsKept,
      ExprVector blocked) {
    childContext.required.unionColumns(childContext.pending);
    childContext.requiredAbove = childContext.required;
    NodeCP newInput = rewrite(node->input(), childContext);
    const PlanObjectSet rewrittenRequired = rewriteRequiredColumns(
        exprs_, childContext.required, childContext.outputSubstitutions);
    newInput = dropColumnsForWindow(
        newInput, rewrittenRequired, childContext.outputSubstitutions);
    applyOutputSubstitutions(childContext, blocked);

    // Emit the rank column only when a consumer above still needs it.
    const ColumnCP rankColumn =
        outputsKept.contains(fusion.rankColumn) ? fusion.rankColumn : nullptr;
    ColumnVector newOutputColumns;
    appendAll(newOutputColumns, newInput->outputColumns());
    if (rankColumn != nullptr) {
      newOutputColumns.push_back(rankColumn);
    }

    // With no rank column to emit and no limit, the node would pass its input
    // through unchanged.
    if (node->orderKeys().empty() && rankColumn == nullptr &&
        !fusion.limit.has_value()) {
      return maybeWrapFilter(newInput, std::move(blocked));
    }

    auto simplified = fusion.limit.has_value()
        ? nodeSimplifier_.make(
              TopNRowNumber::Key{
                  newInput,
                  fusion.rankFunction,
                  node->partitionKeys(),
                  node->orderKeys(),
                  node->orderTypes(),
                  *fusion.limit,
                  rankColumn,
                  std::move(newOutputColumns)},
              {newInput, std::move(childContext.outputSubstitutions)})
        : nodeSimplifier_.make(
              RowNumber::Key{
                  newInput,
                  node->partitionKeys(),
                  std::nullopt,
                  rankColumn,
                  std::move(newOutputColumns)},
              {newInput, std::move(childContext.outputSubstitutions)});
    return finishSimplifiedNode(
        std::move(simplified), std::move(blocked), childContext);
  }

  // Velox's window operators pass every input column through, so a column
  // that only an operator below the window reads would ride through it. Adds
  // a Project that keeps just 'required' when the input has more.
  NodeCP dropColumnsForWindow(
      NodeCP input,
      const PlanObjectSet& required,
      PlanSubstitutions& substitutions) {
    ExprVector exprs;
    ColumnVector columns;
    for (ColumnCP column : input->outputColumns()) {
      if (required.contains(column)) {
        exprs.push_back(column);
        columns.push_back(column);
      }
    }

    if (columns.size() == input->outputColumns().size()) {
      return input;
    }

    NodeCP output = nodeSimplifier_.materialize(nodeSimplifier_.make(
        Project::Key{input, std::move(exprs), std::move(columns)},
        {input, {}, {}}));
    substitutions.retainVisible(output->outputColumns(), exprs_);
    return output;
  }

  // Keeps the Window, dropping the functions no consumer reads.
  NodeCP pruneWindowFunctions(
      const Window* node,
      PushdownContext& childContext,
      const PlanObjectSet& outputsKept,
      ExprVector blocked) {
    const size_t numInputColumns = node->input()->outputColumns().size();

    Window::Functions survivingFunctions;
    ColumnVector survivingFunctionOutputs;
    for (size_t i = 0; i < node->functions().size(); ++i) {
      const ColumnCP funcOutput = node->outputColumns()[numInputColumns + i];
      if (outputsKept.contains(funcOutput)) {
        survivingFunctions.push_back(node->functions()[i]);
        survivingFunctionOutputs.push_back(funcOutput);
      }
    }
    for (const auto& function : survivingFunctions) {
      childContext.required.unionColumns(function.call);
      if (function.frame.startValue != nullptr) {
        childContext.required.unionColumns(function.frame.startValue);
      }
      if (function.frame.endValue != nullptr) {
        childContext.required.unionColumns(function.frame.endValue);
      }
    }
    childContext.required.unionColumns(childContext.pending);
    childContext.requiredAbove = childContext.required;
    NodeCP newInput = rewrite(node->input(), childContext);
    const PlanObjectSet rewrittenRequired = rewriteRequiredColumns(
        exprs_, childContext.required, childContext.outputSubstitutions);
    newInput = dropColumnsForWindow(
        newInput, rewrittenRequired, childContext.outputSubstitutions);

    // With every function pruned the node computes nothing and emits its
    // input's columns.
    if (survivingFunctions.empty()) {
      applyOutputSubstitutions(childContext, blocked);
      return maybeWrapFilter(newInput, std::move(blocked));
    }

    ColumnVector newOutputColumns;
    newOutputColumns.reserve(numInputColumns + survivingFunctions.size());
    appendAll(newOutputColumns, newInput->outputColumns());
    appendAll(newOutputColumns, survivingFunctionOutputs);

    auto simplified = nodeSimplifier_.make(
        Window::Key{
            newInput,
            std::move(survivingFunctions),
            node->partitionKeys(),
            node->orderKeys(),
            node->orderTypes(),
            std::move(newOutputColumns)},
        {newInput, std::move(childContext.outputSubstitutions)});
    return finishSimplifiedNode(
        std::move(simplified), std::move(blocked), childContext);
  }

  NodeCP rewriteApply(const Apply* /*node*/, PushdownContext& /*context*/)
      override {
    VELOX_FAIL("Apply must be removed by decorrelate before pushdown");
  }

  NodeCP rewriteEnforceSingleRow(
      const EnforceSingleRow* node,
      PushdownContext& context) override {
    return blockAt(context, [&](PushdownContext& empty) {
      ColumnVector outputColumns;
      ColumnVector sourceColumns;
      for (size_t i = 0; i < node->outputColumns().size(); ++i) {
        if (empty.required.contains(node->outputColumns()[i])) {
          outputColumns.push_back(node->outputColumns()[i]);
          sourceColumns.push_back(node->sourceColumns()[i]);
        }
      }

      empty.required = PlanObjectSet::fromObjects(sourceColumns);
      empty.requiredAbove = empty.required;
      NodeCP newInput = rewrite(node->input(), empty);
      auto simplified = nodeSimplifier_.make(
          EnforceSingleRow::Key{newInput, std::move(outputColumns)},
          {newInput,
           std::move(empty.outputSubstitutions),
           std::move(sourceColumns)});
      empty.outputSubstitutions = std::move(simplified.substitutions);
      return simplified.node;
    });
  }

  NodeCP rewriteRowNumber(
      const RowNumber* /*node*/,
      PushdownContext& /*context*/) override {
    // This pass specializes a Window into a RowNumber; the passes before it
    // create none.
    VELOX_UNREACHABLE("A RowNumber cannot reach this pass");
  }

  // AssignUniqueId: conjuncts on input columns push freely — the id
  // sequence regenerates over the surviving rows. Conjuncts on the id
  // column stay above. If no consumer reads the id, drop the node.
  NodeCP rewriteAssignUniqueId(
      const AssignUniqueId* node,
      PushdownContext& context) override {
    return rewritePerRowNode(
        node->input(),
        perRowProducedColumns(node),
        PlanObjectSet{},
        context,
        [&](NodeCP newInput,
            PlanSubstitutions substitutions,
            bool producedColumnsRead) -> NodeSimplifier::SimplifiedNode {
          if (!producedColumnsRead) {
            return {newInput, std::move(substitutions)};
          }
          return nodeSimplifier_.make(
              AssignUniqueId::Key{newInput, node->idColumn()},
              {newInput, std::move(substitutions)});
        });
  }

  NodeCP rewriteEnforceDistinct(
      const EnforceDistinct* node,
      PushdownContext& context) override {
    // Non-NULL hints stay above: a row they would drop can be the duplicate
    // this node must fail on.
    PushdownContext childContext;
    childContext.required = context.required;
    childContext.required.unionColumns(context.pending);
    childContext.required.unionColumns(node->distinctKeys());
    childContext.requiredAbove = childContext.required;
    NodeCP newInput = rewrite(node->input(), childContext);
    ExprVector pending = std::move(context.pending);
    auto simplified = nodeSimplifier_.make(
        EnforceDistinct::Key{
            newInput, node->distinctKeys(), node->errorMessage()},
        {newInput, std::move(childContext.outputSubstitutions)});
    return finishSimplifiedNode(
        std::move(simplified), std::move(pending), context);
  }

  // The columns the expressions in 'moved' read once the node's input is
  // rewritten with 'substitutions'.
  PlanObjectSet movedReads(
      const ProjectionPlacement::MovedBelow& moved,
      const PlanSubstitutions& substitutions) {
    PlanObjectSet columns;
    for (const auto& expression : moved.expressions) {
      columns.unionColumns(
          substitutions.apply(expression.below.front(), exprs_));
    }
    return columns;
  }

  // Conditions above stay above: the observation sees every row its input
  // produces. The output keeps only the columns read above.
  NodeCP rewriteObserve(const Observe* node, PushdownContext& context)
      override {
    // When expressions moved below the Observe, the consumer reads what is
    // read above other than through them, and what each reads once rewritten
    // below.
    const auto moved = placement_.takeMovedBelow(node);
    PlanObjectSet readAbove =
        moved.has_value() ? moved->readAbove : context.requiredAbove;
    readAbove.unionColumns(context.pending);

    PushdownContext childContext;
    childContext.required = readAbove;
    for (const auto* aggregate : node->aggregates()) {
      childContext.required.unionColumns(aggregate);
    }
    childContext.requiredAbove = childContext.required;
    NodeCP newInput = rewrite(node->input(), childContext);
    ExprVector pending = std::move(context.pending);
    if (moved.has_value()) {
      readAbove.unionSet(movedReads(*moved, childContext.outputSubstitutions));
    }

    auto key = node->key();
    key.outputColumns.clear();
    for (ColumnCP column : newInput->outputColumns()) {
      if (readAbove.contains(column)) {
        key.outputColumns.push_back(column);
      }
    }
    auto simplified = nodeSimplifier_.make(
        std::move(key),
        {newInput, std::move(childContext.outputSubstitutions)});
    return finishSimplifiedNode(
        std::move(simplified), std::move(pending), context);
  }

  // A write is the plan root: nothing consumes its row-count output, so the
  // only demand on its input is what the write itself reads. Recurse with
  // exactly that required, or the input scan gets pruned to nothing. There is
  // no pending predicate to route — a root carries none.
  NodeCP rewriteTableWrite(const TableWrite* node, PushdownContext& context)
      override {
    VELOX_DCHECK(context.pending.empty());
    PushdownContext child;
    child.required.unionColumns(node->columnExprs());
    for (const auto column : node->rowIdColumns()) {
      child.required.add(column);
    }
    const bool isDelete = node->kind() == connector::WriteKind::kDelete;
    child.requiredAbove = child.required;
    child.nonNullColumns = context.nonNullColumns;
    // An insert writes its input columns, so only a delete can take a wider
    // input than it writes.
    child.consumerDropsExtraColumns = isDelete;
    NodeCP newInput = rewrite(node->input(), child);
    auto simplified = nodeSimplifier_.make(
        TableWrite::Key{
            newInput,
            node->table(),
            node->kind(),
            node->columnExprs(),
            node->rowIdColumns(),
            node->deleteTarget(),
            node->deleteLayout()},
        {newInput, std::move(child.outputSubstitutions)},
        node->outputColumns());
    context.outputSubstitutions = std::move(simplified.substitutions);
    return simplified.node;
  }

  // Pending predicates must remain above the fixed point because pushing them
  // into either branch can change the rows accumulated across iterations.
  // TODO: Push iteration-invariant predicates into the anchor and step.
  NodeCP rewriteFixedPoint(const FixedPoint* node, PushdownContext& context)
      override {
    // Filtering seed rows is sound only when `p(step(x))` implies `p(x)`;
    // otherwise, a rejected seed can still produce matching descendants.
    // Record the step's paths before the anchor's scan negotiates; the
    // descent reaches them only afterwards.
    //
    // Nothing composes the state's paths onto the step's outputs, so each
    // output is read whole. The exception is an output that passes a state
    // column through at its own position: the state's paths already reach the
    // anchor.
    PlanObjectSet passedThrough;
    WorkingTable::forEachRead(
        node->step(), node->name(), [&](const WorkingTable& read) {
          for (size_t i = 0; i < read.outputColumns().size(); ++i) {
            const auto position =
                std::ranges::find(
                    read.stateColumns(), read.presentedColumns()[i]) -
                read.stateColumns().begin();
            if (read.outputColumns()[i] ==
                node->step()->outputColumns()[position]) {
              passedThrough.add(read.outputColumns()[i]);
            }
          }
        });
    for (ColumnCP output : node->step()->outputColumns()) {
      if (!passedThrough.contains(output)) {
        access_.add(output);
      }
    }
    access_.addSubtree(*node->step());
    if (node->convergence() != nullptr) {
      access_.addSubtree(*node->convergence());
    }
    for (size_t i = 0; i < node->outputColumns().size(); ++i) {
      access_.addProducing(node->sourceColumns()[i], node->outputColumns()[i]);
    }

    PushdownContext anchorContext;
    anchorContext.required.unionObjects(node->sourceColumns());
    anchorContext.requiredAbove = anchorContext.required;
    NodeCP newAnchor = rewrite(node->anchor(), anchorContext);

    // Required columns use step output identities because they may differ from
    // anchor output identities. The working table carries no outer null
    // guarantees, so `nonNullColumns` remains empty.
    PushdownContext stepContext;
    stepContext.required.unionObjects(node->step()->outputColumns());
    stepContext.requiredAbove = stepContext.required;
    NodeCP newStep = rewrite(node->step(), stepContext);

    NodeSimplifier::SimplifiedNode newConvergence;
    if (node->convergence() != nullptr) {
      PushdownContext convergenceContext;
      convergenceContext.required.unionObjects(
          node->convergence()->outputColumns());
      convergenceContext.requiredAbove = convergenceContext.required;
      newConvergence = {
          rewrite(node->convergence(), convergenceContext),
          std::move(convergenceContext.outputSubstitutions)};
    }

    FixedPoint::Key key = node->key();
    // A filter that lands above a read reads no state either, so it becomes
    // part of the input and runs once.
    FixedPoint::Key withInputs = key;
    withInputs.step = newStep;
    withInputs.convergence =
        node->convergence() != nullptr ? newConvergence.node : nullptr;
    withInputs =
        FixedPoint::withInvariantInputs(std::move(withInputs), builder());
    newConvergence.node = withInputs.convergence;
    key.invariantInputs = pruneInputs(withInputs);

    auto simplified = nodeSimplifier_.make(
        key,
        {newAnchor, std::move(anchorContext.outputSubstitutions)},
        {withInputs.step, std::move(stepContext.outputSubstitutions)},
        std::move(newConvergence));
    return finishSimplifiedNode(
        std::move(simplified), std::move(context.pending), context);
  }

  // Returns the inputs of 'loop', each producing only the columns its use in
  // the step or the convergence reads.
  QGVector<FixedPoint::InvariantInput> pruneInputs(
      const FixedPoint::Key& loop) {
    QGVector<FixedPoint::InvariantInput> inputs;
    for (const auto& input : loop.invariantInputs) {
      const StateRead* use = nullptr;
      for (NodeCP branch : {loop.step, loop.convergence}) {
        if (branch != nullptr) {
          const auto& uses = branch->requiredInputs();
          if (const auto it = uses.find(input.name); it != uses.end()) {
            use = &it->second;
          }
        }
      }
      PushdownContext inputContext;
      inputContext.required.unionObjects(use->columns);
      inputContext.requiredAbove = inputContext.required;
      NodeCP pruned = rewrite(input.node, inputContext);
      inputs.push_back(
          {input.name,
           nodeSimplifier_.restoreLayout(
               {pruned, std::move(inputContext.outputSubstitutions), {}},
               use->columns)});
    }
    return inputs;
  }

  // A Repeat row carries its start row's and end row's columns unchanged, so a
  // conjunct that reads only one side filters that side. The hop needs only
  // its keys.
  // A column the Repeat computes from the hops -- a hop value, an array of
  // them, or the hop count -- depends on the walk, so a conjunct that reads it
  // stays above.
  NodeCP rewriteRepeat(const Repeat* node, PushdownContext& context) override {
    const auto& sources = node->effectiveSourceColumns();
    const auto startColumns =
        PlanObjectSet::fromObjects(node->start()->outputColumns());
    const auto endColumns = node->end() != nullptr
        ? PlanObjectSet::fromObjects(node->end()->outputColumns())
        : PlanObjectSet{};
    ExprVector startPending;
    ExprVector endPending;
    ExprVector blocked;
    for (ExprCP conjunct : context.pending) {
      const auto& columns = conjunct->columns();
      if (conjunct->containsNonDeterministic() || columns.empty()) {
        blocked.push_back(conjunct);
      } else if (columns.isSubset(startColumns)) {
        startPending.push_back(conjunct);
      } else if (node->end() != nullptr && columns.isSubset(endColumns)) {
        endPending.push_back(conjunct);
      } else {
        blocked.push_back(conjunct);
      }
    }

    // A side keeps the columns the conjuncts left here read and its keys read.
    const auto sideContext =
        [&](ExprVector pending, std::initializer_list<const ExprVector*> keys) {
          PushdownContext sideContext =
              makeChildContext(std::move(pending), context);
          sideContext.required.unionColumns(blocked);
          for (const ExprVector* sideKeys : keys) {
            sideContext.required.unionColumns(*sideKeys);
          }
          sideContext.requiredAbove = sideContext.required;
          return sideContext;
        };

    const ExprVector& excluded = node->excluded();
    PushdownContext startContext = node->end() != nullptr
        ? sideContext(startPending, {&node->startKeys(), &excluded})
        : sideContext(
              startPending, {&node->startKeys(), &node->endKeys(), &excluded});
    NodeCP newStart = rewrite(node->start(), startContext);

    // Outputs the columns read above and by the conjuncts left here.
    PlanObjectSet read = context.required;
    read.unionColumns(blocked);
    ColumnVector outputColumns;
    ColumnVector sourceColumns;
    for (size_t i = 0; i < sources.size(); ++i) {
      if (read.contains(node->outputColumns()[i])) {
        outputColumns.push_back(node->outputColumns()[i]);
        sourceColumns.push_back(sources[i]);
      }
    }
    if (node->sourceColumns().empty()) {
      sourceColumns.clear();
    }
    ColumnCP hopCount =
        node->hopCount() != nullptr && read.contains(node->hopCount())
        ? node->hopCount()
        : nullptr;
    auto distinct = node->distinct();
    if (distinct.has_value() && distinct->visited != nullptr &&
        !read.contains(distinct->visited)) {
      distinct->visited = nullptr;
    }

    PushdownContext hopContext;
    hopContext.required.unionColumns(node->hopSourceKeys());
    hopContext.required.unionColumns(node->hopDestinationKeys());
    if (distinct.has_value()) {
      hopContext.required.unionColumns(distinct->hopElements);
    }
    const auto hopColumns =
        PlanObjectSet::fromObjects(node->hop()->outputColumns());
    for (ColumnCP source : sourceColumns) {
      if (hopColumns.contains(source)) {
        hopContext.required.add(source);
      }
    }
    hopContext.requiredAbove = hopContext.required;
    NodeCP newHop = rewrite(node->hop(), hopContext);

    std::optional<NodeSimplifier::SimplifiedNode> end;
    if (node->end() != nullptr) {
      PushdownContext endContext = sideContext(endPending, {&node->endKeys()});
      NodeCP newEnd = rewrite(node->end(), endContext);
      end = NodeSimplifier::SimplifiedNode{
          newEnd, std::move(endContext.outputSubstitutions)};
    }

    auto key = node->key();
    key.outputColumns = std::move(outputColumns);
    key.sourceColumns = std::move(sourceColumns);
    key.hopCount = hopCount;
    key.distinct = std::move(distinct);
    auto simplified = nodeSimplifier_.make(
        std::move(key),
        {newStart, std::move(startContext.outputSubstitutions)},
        {newHop, std::move(hopContext.outputSubstitutions)},
        std::move(end));
    return finishSimplifiedNode(
        std::move(simplified), std::move(blocked), context);
  }

  NodeCP rewriteWorkingTable(const WorkingTable* node, PushdownContext& context)
      override {
    return pruneRead(node, context, [&](const std::vector<size_t>& kept) {
      auto key = node->key();
      key.presentedColumns.clear();
      key.outputColumns.clear();
      for (size_t i : kept) {
        key.presentedColumns.push_back(node->presentedColumns()[i]);
        key.outputColumns.push_back(node->outputColumns()[i]);
      }
      return builder().make<WorkingTable>(std::move(key));
    });
  }

  NodeCP rewriteInvariantTable(
      const InvariantTable* node,
      PushdownContext& context) override {
    return pruneRead(node, context, [&](const std::vector<size_t>& kept) {
      ColumnVector columns;
      for (size_t i : kept) {
        columns.push_back(node->outputColumns()[i]);
      }
      return builder().make<InvariantTable>(
          {.name = node->name(),
           .outputColumns = std::move(columns),
           .partitioning = node->partitioning(),
           .placement = node->placement()});
    });
  }

 private:
  // The columns 'node' produces: its unnested values, ordinality and marker.
  static PlanObjectSet unnestProducedColumns(const Unnest& node) {
    PlanObjectSet produced;
    for (const ColumnVector& perExpression : node.unnestColumns()) {
      produced.unionObjects(perExpression);
    }
    if (node.ordinalityColumn() != nullptr) {
      produced.add(node.ordinalityColumn());
    }
    if (node.isOuter()) {
      produced.add(node.markerColumn());
    }
    return produced;
  }

  // Splits 'pending' at 'node' into the conjuncts that push below it and
  // those that stay above. A conjunct reading a column the Unnest produces
  // stays, as does a nondeterministic one, since one input row yields many
  // output rows.
  static std::pair<ExprVector, ExprVector> splitAtUnnest(
      const Unnest& node,
      const ExprVector& pending) {
    auto [pushable, blocked] = partition(pending, unnestProducedColumns(node));
    blockNondeterministic(pushable, blocked);
    return {std::move(pushable), std::move(blocked)};
  }

  // The columns 'node' adds to its input's, for a node that evaluates once
  // per input row: an AssignUniqueId's id, the results of an Inference's or a
  // PythonCall's calls. A conjunct that reads one stays above the node.
  static PlanObjectSet perRowProducedColumns(NodeCP node) {
    switch (node->nodeType()) {
      case NodeType::kAssignUniqueId:
        return PlanObjectSet::single(node->as<AssignUniqueId>()->idColumn());
      case NodeType::kInference:
        return PlanObjectSet::single(node->as<Inference>()->result());
      case NodeType::kPythonCall: {
        PlanObjectSet results;
        for (const auto& call : node->as<PythonCall>()->calls()) {
          results.add(call.result);
        }
        return results;
      }
      default:
        VELOX_UNREACHABLE("Not a per-row node: {}", node->nodeTypeName());
    }
  }

  // The outputs of 'project' computed by non-deterministic expressions.
  static PlanObjectSet nondeterministicOutputs(const Project& project) {
    PlanObjectSet outputs;
    for (size_t i = 0; i < project.exprs().size(); ++i) {
      if (project.exprs()[i]->functions().contains(
              FunctionSet::kNonDeterministic)) {
        outputs.add(project.outputColumns()[i]);
      }
    }
    return outputs;
  }

  // Splits 'pending' at 'project' into the conjuncts that substitute through
  // it and those that stay above: a conjunct reading a non-deterministic
  // output reads the value computed for its row.
  static std::pair<ExprVector, ExprVector> splitAtProject(
      const Project& project,
      const ExprVector& pending) {
    return partition(pending, nondeterministicOutputs(project));
  }

  // The parts of 'context' that placing candidates reads and updates.
  static ProjectionPlacement::RewriteContext rewriteContext(
      PushdownContext& context) {
    return {
        .required = context.required,
        .requiredAbove = context.requiredAbove,
        .pending = context.pending};
  }

  // Returns what 'node' passes through, or nullopt when nothing moves below
  // it: an expression computed below it may run more often than above
  // it, or the node changes a column a candidate may read.
  //
  // Candidates move below an Unnest because an expression over the columns it
  // repeats runs below it once per input row instead of once per output row.
  // Without OUTER, it also drops a row whose arrays are all empty, and such an
  // expression runs on that row too. That is a move across an operator, which
  // keeps only deterministic expressions (see docs/ExpressionEvaluation.md);
  // one that can fail may fail on that row.
  //
  // Candidates move below a GroupId for the same reason: an expression over
  // its aggregation inputs runs below it once per input row instead of once
  // per grouping set, so only deterministic expressions move.
  std::optional<ProjectionPlacement::PassThrough> passThroughOf(
      NodeCP node,
      const PushdownContext& context) {
    const auto inputColumns = [&]() {
      return PlanObjectSet::fromObjects(node->inputs()[0]->outputColumns());
    };
    switch (node->nodeType()) {
      case NodeType::kSort:
        return ProjectionPlacement::PassThrough{
            .columns = inputColumns(), .holds = true};
      case NodeType::kWindow: {
        auto split = splitAtWindow(
            node->as<Window>(), context.pending, context.rankLimit);
        // A TopNRowNumber keeps the top rows of each partition only.
        if (split.fusion && split.fusion->limit.has_value()) {
          return std::nullopt;
        }
        // A Window buffers its partitions; a RowNumber streams its rows.
        return ProjectionPlacement::PassThrough{
            .columns = inputColumns(),
            .holds = !split.fusion.has_value(),
            .stoppedConjuncts = std::move(split.blocked)};
      }
      case NodeType::kUnnest: {
        const auto* unnest = node->as<Unnest>();
        auto [pushable, blocked] = splitAtUnnest(*unnest, context.pending);
        return ProjectionPlacement::PassThrough{
            .columns = PlanObjectSet::fromObjects(unnest->replicatedColumns()),
            .holds = true,
            .stoppedConjuncts = std::move(blocked)};
      }
      case NodeType::kGroupId:
        // A GroupId keeps its input batch while it emits a row per grouping
        // set, and every conjunct stays above it.
        return ProjectionPlacement::PassThrough{
            .columns = PlanObjectSet::fromObjects(
                node->as<GroupId>()->aggregationInputs()),
            .holds = true,
            .stoppedConjuncts = context.pending};
      case NodeType::kAssignUniqueId:
      case NodeType::kInference:
      case NodeType::kPythonCall:
        return ProjectionPlacement::PassThrough{
            .columns = inputColumns(),
            // Inference and PythonCall hold each input batch while their
            // calls run; an AssignUniqueId streams.
            .holds = !node->is(NodeType::kAssignUniqueId),
            .stoppedConjuncts =
                partition(context.pending, perRowProducedColumns(node)).second};
      case NodeType::kObserve:
        // An Observe streams its rows, and its observation covers the rows
        // that reach it, so every conjunct stays above it.
        return ProjectionPlacement::PassThrough{
            .columns = PlanObjectSet::fromObjects(node->outputColumns()),
            .holds = false,
            .stoppedConjuncts = context.pending};
      case NodeType::kEnforceDistinct:
        // An EnforceDistinct streams its rows. The exchange that physical
        // planning adds below it on several workers is costed separately.
        return ProjectionPlacement::PassThrough{
            .columns = inputColumns(),
            .holds = false,
            .stoppedConjuncts = context.pending};
      case NodeType::kProject: {
        const auto* project = node->as<Project>();
        PlanObjectSet columns =
            PlanObjectSet::fromObjects(project->outputColumns());
        columns.except(nondeterministicOutputs(*project));
        return ProjectionPlacement::PassThrough{
            .columns = std::move(columns),
            .holds = false,
            .stoppedConjuncts =
                splitAtProject(*project, context.pending).second,
            .outputs = project->outputColumns(),
            .inputExprs = {project->exprs()}};
      }
      case NodeType::kUnionAll: {
        // A UnionAll streams its legs' rows, and every conjunct moves into
        // each leg.
        const auto* unionAll = node->as<UnionAll>();
        std::vector<ExprVector> inputExprs;
        for (const ColumnVector& legColumns : unionAll->legColumns()) {
          inputExprs.push_back(toExprs(legColumns));
        }
        return ProjectionPlacement::PassThrough{
            .columns = PlanObjectSet::fromObjects(unionAll->outputColumns()),
            .holds = false,
            .outputs = unionAll->outputColumns(),
            .inputExprs = std::move(inputExprs)};
      }
      default:
        return std::nullopt;
    }
  }

  // A Project over 'input' that passes 'passed' through and computes 'exprs'
  // as 'columns'.
  NodeSimplifier::SimplifiedNode projectOver(
      NodeSimplifier::SimplifiedNode input,
      ColumnVector passed,
      ExprVector exprs,
      ColumnVector columns) {
    ExprVector projectExprs = toExprs(passed);
    appendAll(projectExprs, exprs);
    appendAll(passed, columns);
    NodeCP inputNode = input.node;
    return nodeSimplifier_.make(
        Project::Key{inputNode, std::move(projectExprs), std::move(passed)},
        std::move(input));
  }

  // Computes the minted candidates that stopped at 'node' in a Project over
  // 'result', its rewrite, and returns that Project. It outputs the columns
  // in 'parentRequired', what the parent reads of 'node', and the minted
  // columns. The node above reads each through the substitution of its column
  // for the expression.
  NodeCP materializeStopping(
      NodeCP result,
      const std::vector<ProjectionPlacement::Candidate>& stopping,
      const PlanObjectSet& parentRequired,
      PushdownContext& context) {
    if (stopping.empty()) {
      return result;
    }
    ColumnVector passed;
    for (ColumnCP column : result->outputColumns()) {
      if (parentRequired.contains(column)) {
        passed.push_back(column);
      }
    }
    ExprVector exprs;
    ColumnVector columns;
    for (const ProjectionPlacement::Candidate& candidate : stopping) {
      exprs.push_back(candidate.expr);
      columns.push_back(candidate.column);
    }
    auto simplified = projectOver(
        {result, std::move(context.outputSubstitutions)},
        std::move(passed),
        std::move(exprs),
        std::move(columns));
    NodeCP project = nodeSimplifier_.materialize(simplified);
    for (const ProjectionPlacement::Candidate& candidate : stopping) {
      simplified.substitutions.set(candidate.original, candidate.column);
    }
    simplified.substitutions.retainVisible(project->outputColumns(), exprs_);
    context.outputSubstitutions = std::move(simplified.substitutions);
    return project;
  }

  // Rewrites a read of stored rows, 'node', to keep the output columns that
  // consumers above it and the pending conjuncts read. The conjuncts land
  // above it. 'withColumns' builds the read of the kept columns, given their
  // positions among the node's output columns.
  template <typename WithColumns>
  NodeCP pruneRead(
      NodeCP node,
      PushdownContext& context,
      const WithColumns& withColumns) {
    PlanObjectSet required = context.requiredAbove;
    required.unionColumns(context.pending);
    const std::vector<size_t> kept =
        positionsIn(node->outputColumns(), required);
    NodeCP read =
        kept.size() == node->outputColumns().size() ? node : withColumns(kept);
    return maybeWrapFilter(read, std::move(context.pending));
  }

  // Builds a child `PushdownContext` whose required column set is
  // `parent.required` plus the columns referenced by any conjunct in
  // `pending`. Callers augment the result with the node's own column
  // reads before recursing. Non-NULL hints stay above; a caller whose node
  // computes the output rows of each input row from that row alone passes them
  // on.
  PushdownContext makeChildContext(
      ExprVector pending,
      const PushdownContext& parent) {
    PushdownContext child;
    child.pending = std::move(pending);
    child.required = parent.required;
    child.required.unionColumns(child.pending);
    // Conservative: callers that push a fusable mark down refine this.
    child.requiredAbove = parent.required;
    return child;
  }

  void applyOutputSubstitutions(
      const PlanSubstitutions& substitutions,
      ExprCP& expression) {
    expression = substitutions.apply(expression, exprs_);
  }

  void applyOutputSubstitutions(
      const PlanSubstitutions& substitutions,
      ExprVector& expressions) {
    expressions = substitutions.apply(expressions, exprs_);
  }

  void applyOutputSubstitutions(
      const PlanSubstitutions& substitutions,
      AggregateCallVector& aggregates) {
    aggregates = substitutions.apply(aggregates, exprs_, builder());
  }

  void applyOutputSubstitutions(
      const PlanSubstitutions& substitutions,
      Window::Functions& functions) {
    for (auto& function : functions) {
      applyOutputSubstitutions(substitutions, function.call);
      applyOutputSubstitutions(substitutions, function.frame.startValue);
      applyOutputSubstitutions(substitutions, function.frame.endValue);
    }
  }

  template <typename... Rewritable>
  void applyOutputSubstitutions(
      const PushdownContext& child,
      Rewritable&... expressions) {
    if (child.outputSubstitutions.empty()) {
      return;
    }
    (applyOutputSubstitutions(child.outputSubstitutions, expressions), ...);
  }

  // Invokes `recurse` with an empty-pending context — letting the
  // subtree rewrite under its own clean pending state, while still
  // propagating `required` — then wraps the caller's `context.pending`
  // as a Filter above the recursed result. Non-NULL hints stay above as
  // well.
  template <typename Recurse>
  NodeCP blockAt(PushdownContext& context, Recurse recurse) {
    PushdownContext empty;
    empty.required = context.required;
    empty.required.unionColumns(context.pending);
    // Blocked conjuncts wrap as a Filter above the recursed subtree, so
    // everything is "above" it.
    empty.requiredAbove = empty.required;
    NodeCP recursed = recurse(empty);
    ExprVector blocked = std::move(context.pending);
    applyOutputSubstitutions(empty, blocked);
    return finishSimplifiedNode(
        {maybeWrapFilter(recursed, std::move(blocked)),
         std::move(empty.outputSubstitutions)},
        {},
        context);
  }

  // Rewrites a node that computes each output row from its input row alone.
  // Conjuncts that read 'producedColumns', the columns the node adds, stay
  // above it; the others push into 'input', with the non-NULL hints.
  // 'readColumns' are the input columns the node itself reads. 'make' returns
  // the node's replacement over the rewritten input, which may be that input
  // alone. It receives the input's output substitutions and whether anything
  // above, a consumer or a conjunct kept above, reads 'producedColumns'.
  template <typename Make>
  NodeCP rewritePerRowNode(
      NodeCP input,
      const PlanObjectSet& producedColumns,
      const PlanObjectSet& readColumns,
      PushdownContext& context,
      Make make) {
    auto [pushable, blocked] = partition(context.pending, producedColumns);
    const bool producedColumnsRead = !blocked.empty() ||
        context.requiredAbove.hasIntersection(producedColumns);
    PushdownContext childContext =
        makeChildContext(std::move(pushable), context);
    childContext.nonNullColumns = context.nonNullColumns;
    childContext.required.unionSet(readColumns);
    childContext.required.unionColumns(blocked);
    childContext.requiredAbove = childContext.required;
    NodeCP newInput = rewrite(input, childContext);
    return finishSimplifiedNode(
        make(
            newInput,
            std::move(childContext.outputSubstitutions),
            producedColumnsRead),
        std::move(blocked),
        context);
  }

  NodeCP maybeWrapFilter(NodeCP body, ExprVector conjuncts) {
    if (conjuncts.empty()) {
      return body;
    }
    return nodeSimplifier_.materialize(nodeSimplifier_.make(
        Filter::Key{body, std::move(conjuncts)}, {body, {}, {}}));
  }

  // Builds an empty `Values` node with the same output schema as `node`.
  // Used to short-circuit a subtree when pushdown discovers a predicate
  // that folds to literal `false`.
  NodeCP makeEmptyValues(NodeCP node) {
    return builder().makeEmptyValues(node->outputColumns());
  }

  // Substituting a cross-side equality by the join's own equi-pair maps both
  // of its arguments to the same expression, e.g. `t.x = u.x` becomes
  // `t.x = t.x`. That says only that the key is not null, which an equi-join
  // already guarantees, so it adds nothing.
  bool isSelfEquality(ExprCP expr) {
    const auto sides = ExprFactory::equality(expr);
    return sides.has_value() && sides->first == sides->second;
  }

  // Derives new pending conjuncts via each cross-side
  // `Column == Column` equi-pair: a conjunct that references one side
  // gets duplicated with that side's column substituted for the other
  // side's equivalent column, exposing a push to the other side.
  // Returns true if any derived conjunct simplifies to literal `false`,
  // signalling the caller to short-circuit the join to an empty result.
  bool deriveTransitive(
      JoinCP node,
      const PlanObjectSet& leftColumns,
      const PlanObjectSet& rightColumns,
      ExprVector& pending) {
    auto [leftKeys, rightKeys] = JoinPredicatePlacement::equiColumnPairs(
        node, leftColumns, rightColumns, {});
    if (leftKeys.empty()) {
      return false;
    }

    // Inside the join the keys are equal, so a conjunct rewritten through the
    // keys is equivalent to it, and so is the AND of the copies the rewrite
    // simplifies to. A copy helps only when it reads one input. A conjunct
    // that reads both inputs is redundant when every copy of one rewrite reads
    // one input. A table read only by key yields only rows whose keys equal a
    // probe row's, so what the probe enforces holds on them: a conjunct that
    // reads only that table is redundant the same way, and a conjunct that
    // stays is not copied onto it.
    auto readsOneInput = [&](ExprCP conjunct) {
      const auto& columns = conjunct->columns();
      return !columns.empty() &&
          (columns.isSubset(leftColumns) || columns.isSubset(rightColumns));
    };
    PlanObjectSet lookupColumns;
    if (lookupOnlyScan(node->left()) != nullptr) {
      lookupColumns = leftColumns;
    } else if (lookupOnlyScan(node->right()) != nullptr) {
      lookupColumns = rightColumns;
    }
    auto readsLookup = [&](ExprCP expr) {
      return !expr->columns().empty() &&
          expr->columns().isSubset(lookupColumns);
    };
    const auto toLeft = makeSubstitutions(rightKeys, leftKeys);
    const auto toRight = makeSubstitutions(leftKeys, rightKeys);
    PlanObjectSet nonNullLeft;
    addNonNullKeys(leftKeys, node->nullAsValue(), nonNullLeft);
    PlanObjectSet nonNullRight;
    addNonNullKeys(rightKeys, node->nullAsValue(), nonNullRight);

    ExprVector kept;
    ExprVector derived;
    for (ExprCP conjunct : pending) {
      ExprVector copies;
      bool covered{false};
      for (const auto& [substitutions, nonNullTargets] :
           {std::pair{&toLeft, &nonNullLeft},
            std::pair{&toRight, &nonNullRight}}) {
        for (const auto& mapping : *substitutions) {
          const size_t begin = copies.size();
          if (deriveFilter(conjunct, mapping, *nonNullTargets, copies)) {
            return true;
          }
          covered = covered ||
              (copies.size() > begin &&
               std::all_of(
                   copies.begin() + begin, copies.end(), readsOneInput));
        }
      }

      const bool keep =
          !covered || (readsOneInput(conjunct) && !readsLookup(conjunct));
      if (keep) {
        kept.push_back(conjunct);
      }

      std::copy_if(
          copies.begin(),
          copies.end(),
          std::back_inserter(derived),
          [&](ExprCP copy) {
            return readsOneInput(copy) && !(keep && readsLookup(copy));
          });
    }
    pending = std::move(kept);
    appendDistinct(pending, derived);
    return false;
  }

  folly::F14FastMap<JoinCP, CollectedJoinFilters> collectedJoinFilters_;

  const Schema& schema_;
  ExprFactory exprs_;
  // Carries each node's per-row expressions down to where they are computed.
  ProjectionPlacement placement_{builder(), exprs_};
  velox::core::ExpressionEvaluator& evaluator_;
  const OptimizerSession& session_;
  const PushdownAndPrunePass::ConnectorPushdown connectorPushdown_;

  // Which parts of each column the plan reads, accumulated as the rewrite
  // descends.
  ColumnAccess access_;

  ExprSimplifier simplifier_;
  NodeSimplifier nodeSimplifier_;

  // Outcome of one negotiation with the connector.
  struct Negotiated {
    const TableAccessHandle* handle;
    // The conjuncts offered, and of those the ones the connector rejected,
    // which the plan applies itself.
    ExprVector filters;
    ExprVector rejected;
  };

  // One negotiation per base table, by base-table id.
  folly::F14FastMap<int32_t, Negotiated> negotiatedByBaseTableId_;

  // The tables the build sides of searches of embeddings read. Each search
  // reads its table through one of the table's vector indexes.
  folly::F14FastSet<int32_t> searchedTables_;
};

} // namespace

PushdownAndPrunePass::Result PushdownAndPrunePass::run(
    NodeCP root,
    const ColumnVector& outputColumns,
    Builder& builder,
    const Schema& schema,
    velox::core::ExpressionEvaluator& evaluator,
    const OptimizerSession& session,
    ConnectorPushdown connectorPushdown) {
  Pushdown pass{
      builder, schema, evaluator, session, connectorPushdown, outputColumns};
  PushdownContext context;
  context.required = PlanObjectSet::fromObjects(outputColumns);
  context.requiredAbove = context.required;
  NodeCP result = pass.rewrite(root, context);

  ExprSimplifier simplifier{builder, evaluator};
  NodeSimplifier nodeSimplifier{builder, simplifier};
  ColumnVector rewrittenOutputs = outputColumns;
  nodeSimplifier.restoreOutputLayout(
      result, rewrittenOutputs, context.outputSubstitutions);
  return {result, std::move(rewrittenOutputs)};
}

} // namespace facebook::axiom::optimizer
