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

#pragma once

#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "axiom/common/CatalogSchemaTableName.h"
#include "axiom/connectors/SchemaResolver.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/optimizer/Builder.h"
#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/optimizer/ExplainIo.h"
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "axiom/optimizer/OptimizerSession.h"
#include "axiom/optimizer/PlanAndStats.h"
#include "axiom/optimizer/PushdownAndPrunePass.h"
#include "axiom/optimizer/Schema.h"
#include "velox/core/Expressions.h"
#include "velox/core/QueryCtx.h"
#include "velox/type/Variant.h"

namespace facebook::axiom::optimizer {

/// Estimated statistics for one output column of the query estimate behind
/// SHOW STATS FOR (<query>). `type`, `min`, and `max` reference optimizer-owned
/// memory that is valid only while the QueryGraphContext the `Optimizer` ran
/// under is alive.
struct QueryColumnStats {
  std::string name;
  const velox::Type* type;
  /// Fraction of null values; nullopt when unknown.
  std::optional<float> nullFraction;
  /// Estimated number of distinct values; nullopt when unknown.
  std::optional<float> distinctCount;
  /// Average size of a variable-width value per row in bytes; nullopt when
  /// unknown and for fixed-width types.
  std::optional<float> avgSizeInBytes;
  /// Min/max bounds, or nullptr when no bound is known.
  const velox::Variant* min;
  const velox::Variant* max;
};

/// Estimated result statistics of a query under the v2 optimizer.
/// `cardinality` is the estimated output row count (nullopt when unknown);
/// `columns` is aligned 1:1 with the query's output columns.
struct QueryStats {
  std::optional<float> cardinality;
  std::vector<QueryColumnStats> columns;
};

/// Runs the v2 optimizer over a single logical plan. Construct with the plan
/// and its resolution context, then call one entry point. Must be constructed,
/// used and destroyed with an active QueryGraphContext.
class Optimizer {
 public:
  Optimizer(
      const logical_plan::LogicalPlanNode& plan,
      const connector::SchemaResolver& schemaResolver,
      const OptimizerSession& session,
      velox::core::ExpressionEvaluator& evaluator,
      std::shared_ptr<velox::core::QueryCtx> queryCtx)
      : Optimizer{
            plan,
            /*placeholderValues=*/{},
            schemaResolver,
            session,
            evaluator,
            std::move(queryCtx)} {}

  /// @param placeholderValues The values of the plan's placeholders, in
  /// order of position (see logical_plan::PlaceholderExpr).
  Optimizer(
      const logical_plan::LogicalPlanNode& plan,
      std::vector<velox::Variant> placeholderValues,
      const connector::SchemaResolver& schemaResolver,
      const OptimizerSession& session,
      velox::core::ExpressionEvaluator& evaluator,
      std::shared_ptr<velox::core::QueryCtx> queryCtx)
      : plan_{plan},
        placeholderValues_{std::move(placeholderValues)},
        schemaResolver_{schemaResolver},
        session_{session},
        evaluator_{evaluator},
        queryCtx_{std::move(queryCtx)},
        schema_{schemaResolver_, session_.statsWriter()} {}

  /// Records the query's plan-object count and arena size into the session's
  /// stat writer (OptimizerMetrics::kPlanObjects, kArenaBytes) if an entry
  /// point ran, whether planning succeeded or failed.
  ~Optimizer();

  /// Lowers the plan to a distributed Velox execution plan (a
  /// `MultiFragmentPlan` of one or more fragments).
  ///
  /// Passes over a tree IR:
  ///   - Translate — build the tree IR from the logical plan;
  ///   - Decorrelate — rewrite correlated subqueries as joins;
  ///   - LimitAndOrder — fold limits into ordering operators;
  ///   - PushdownAndPrune — push predicates down, prune unused columns;
  ///   - FoldMetadataAggregate — replace supported aggregates with metadata
  ///     results;
  ///   - ConnectorPushdown — negotiate native connector subtrees;
  ///   - EstimateLeafStats — populate base-table cardinalities from the
  ///   connector;
  ///   - PlanPhysical — cost-based join order and distribution, materializing
  ///     compound expressions where Velox needs a column;
  ///   - Emit — lower to Velox `PlanNode`s.
  ///
  /// `options.maxRemotePartitions` / `options.maxLocalPartitions` (each >= 1)
  /// are the target task and per-task driver counts; at
  /// `maxRemotePartitions > 1` the plan is distributed across fragments with
  /// remote exchanges.
  ///
  /// Output column names are guaranteed to match the query only when the plan
  /// is rooted in an `OutputNode`, whose field names pin the result names. For
  /// a bare plan (no OutputNode) the optimizer may elide pure-rename
  /// projections and carry a column under a source or disambiguated name, so
  /// the result column names are unspecified — do not depend on them.
  PlanAndStats optimize(const MultiFragmentPlan::Options& options);

  /// Produces the EXPLAIN (TYPE IO) JSON. Runs the pipeline only through
  /// PushdownAndPrunePass (predicate pushdown into scans) — join ordering and
  /// Emit are skipped — then extracts per-table column domains from the scan
  /// filters. 'outputTable' is included for INSERT/CTAS.
  ///
  /// With 'estimates', each input table also gets the connector's estimate of
  /// what its scans read, and the root their total. The estimate needs the
  /// filters offered to the connector, so the query is planned a second time,
  /// and each scan calls the connector's metadata service for its statistics
  /// and summary.
  std::string explainIo(
      std::optional<CatalogSchemaTableName> outputTable = std::nullopt,
      bool estimates = false);

  /// Estimates the result statistics of the plan (the estimate behind
  /// SHOW STATS FOR (<query>)). Runs the pipeline through EstimateLeafStats —
  /// join ordering and Emit are skipped — then reads the root estimate via
  /// EstimateProvider, the v2 analogue of v1 reading the root DerivedTable
  /// after logical optimization. The returned pointers are valid only for the
  /// enclosing QueryGraphContext's lifetime.
  QueryStats estimateQueryStats();

  /// The passes run over the tree IR, in order. `Emit` is absent because it
  /// produces Velox nodes rather than IR.
  enum class Pass {
    kTranslate,
    kDecorrelate,
    kLimitAndOrder,
    kPushdownAndPrune,
    kFoldMetadataAggregate,

    /// Skipped when no connector in the plan supports pushdown.
    kConnectorPushdown,

    /// Annotates base tables with connector statistics rather than rewriting
    /// the tree, so the root it returns is the one the pass before produced.
    /// Skipped when `useFilteredTableStats` is unset.
    kEstimateLeafStats,

    /// Skipped when the plan holds no `Repeat`.
    kLowerRepeat,

    kPlanPhysical,
  };

  AXIOM_DECLARE_EMBEDDED_ENUM_NAME(Pass);

  /// Cardinality and column constraints for the nodes of a `DebugPlan`, read
  /// from the `EstimateProvider` physical planning shares, so a node planning
  /// estimated shows that same value.
  ///
  /// Empty for a pass before `kEstimateLeafStats`, where the base statistics
  /// have not been read yet. That is a position in the pipeline, not a
  /// statement that the pass ran: it is skipped when `useFilteredTableStats`
  /// is unset, and the estimates then fall back to the table's own statistics.
  using Estimates = std::function<Estimate(NodeCP)>;

  /// The IR at a pass boundary, and what is known about it.
  struct DebugPlan {
    NodeCP root;
    Estimates estimates;
  };

  /// Returns the IR as the pipeline leaves it: after `pass` when one is given,
  /// after the last pass otherwise, so a caller wanting the fully optimized IR
  /// does not name whichever pass currently comes last.
  ///
  /// The result is owned by this `Optimizer` and by the `QueryGraphContext` it
  /// runs under, and is valid while both are alive. That includes `estimates`,
  /// which reads through state this `Optimizer` holds.
  ///
  /// For debugging only, and not a stable API: the pass sequence is internal
  /// and `Pass` changes with it. Production code calls `optimize`.
  DebugPlan debugPlanTo(
      const MultiFragmentPlan::Options& options,
      std::optional<Pass> pass = std::nullopt);

  /// Called with each `Pass` that runs and the IR it produced. A skipped pass
  /// is not reported. The IR is valid while this `Optimizer` and its
  /// `QueryGraphContext` are alive; later passes may annotate the objects it
  /// shares with the IR they produce.
  using PassCallback = std::function<void(Pass, NodeCP)>;

  /// Same as `optimize(options)`, and calls `afterPass` after each `Pass` that
  /// runs. For debugging and tests only, and not a stable API: `Pass` changes
  /// with the pipeline.
  PlanAndStats optimize(
      const MultiFragmentPlan::Options& options,
      const PassCallback& afterPass);

 private:
  // Runs the pipeline up to and including `pass`, or all of it when `pass` is
  // unset, and returns the IR as the last pass run left it.
  // `connectorPushdown` is what PushdownAndPrunePass does with the filters it
  // lands on a scan. `options` may be null only for a `pass` earlier than
  // `kPlanPhysical`, the first one that reads them. `afterPass`, if set, is
  // called after each pass that runs.
  NodeCP planTo(
      std::optional<Pass> pass,
      PushdownAndPrunePass::ConnectorPushdown connectorPushdown,
      const MultiFragmentPlan::Options* options,
      const PassCallback& afterPass);

  // Estimates what each scan reads for EXPLAIN (TYPE IO). Runs the pipeline
  // through PushdownAndPrunePass with the filters offered to the connector,
  // then asks the connector for each scan's statistics and summary.
  std::vector<ScanIoEstimate> estimateScanIo();

  // One entry point per instance: the passes annotate shared IR objects and
  // the front end runs once, so a second call would plan over what the first
  // left behind.
  void markUsed() {
    VELOX_CHECK(!used_, "Optimizer is single use: construct one per query");
    used_ = true;
  }

  const logical_plan::LogicalPlanNode& plan_;
  const std::vector<velox::Variant> placeholderValues_;
  const connector::SchemaResolver& schemaResolver_;
  const OptimizerSession& session_;
  velox::core::ExpressionEvaluator& evaluator_;
  const std::shared_ptr<velox::core::QueryCtx> queryCtx_;

  // Own the schema and the node factory: the IR points into the schema's
  // table layouts, and callers of `debugPlanTo` read the IR after the call.
  Schema schema_;
  Builder builder_;

  bool used_{false};

  // Estimates shared by physical planning, Emit, `estimateQueryStats` and
  // `debugPlanTo`.
  EstimateProvider estimateProvider_;

  // The query's output columns and the names to emit them under, as the
  // translate pass resolved them.
  ColumnVector outputColumns_;
  std::vector<std::string> outputNames_;

  // The options physical planning ran under, with the worker count the
  // optimizer chose. `optimize` emits with these, so the plan and the fragment
  // count it was made for cannot disagree.
  MultiFragmentPlan::Options planOptions_;
};

} // namespace facebook::axiom::optimizer
