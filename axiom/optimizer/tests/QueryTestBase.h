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

#include <folly/CancellationToken.h>
#include <gflags/gflags.h>
#include "axiom/connectors/SchemaResolver.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/logical_plan/TableFunction.h"
#include "axiom/optimizer/Optimize.h"
#include "axiom/optimizer/OptimizerSession.h"
#include "axiom/optimizer/QueryGraphContext.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/v1/RelationOp.h"
#include "axiom/optimizer/v1/VeloxHistory.h"
#include "axiom/runner/LocalRunner.h"
#include "axiom/sql/presto/SqlStatement.h"
#include "velox/common/base/ConcurrentRuntimeStatWriter.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/tests/utils/HiveConnectorTestBase.h"
#include "velox/expression/ExprToSubfieldFilter.h"
#include "velox/type/tests/SubfieldFiltersBuilder.h"

DECLARE_string(history_save_path);

namespace facebook::axiom {
namespace logical_plan {
class LogicalPlanNode;
} // namespace logical_plan
namespace optimizer::v1 {
class Optimization;
} // namespace optimizer::v1
} // namespace facebook::axiom

namespace facebook::axiom::optimizer::test {

/// Owns an optimized test query and the contexts used to plan it. Inspect
/// 'plan', then pass the query to runFragmentedPlan once. For example:
/// `auto query = planVelox(plan); runFragmentedPlan(query);`.
struct PlannedQuery : optimizer::PlanAndStats {
  /// Velox context retained from planning through execution.
  std::shared_ptr<velox::core::QueryCtx> queryCtx;

  /// Connector sessions and state retained for the same query.
  connector::ConnectorContextPtr connectorContext;
};

struct TestResult {
  /// Runner that produced the results. Owns results.
  std::shared_ptr<runner::LocalRunner> runner;

  /// Results. Declare after runner because results are from a pool in the
  /// runner's cursor, so runner must destruct last.
  std::vector<velox::RowVectorPtr> results;

  /// Runtime stats retrieved from Velox tasks. One entry per fragment. See
  /// LocalRunner::stats() for details.
  std::vector<velox::exec::TaskStats> stats;

  /// The values of each observation of the plan: by observation name, then by
  /// value name.
  folly::F14FastMap<std::string, folly::F14FastMap<std::string, velox::Variant>>
      observations;

  /// Returns the value 'valueName' of the observation 'name'.
  const velox::Variant& observation(
      std::string_view name,
      std::string_view valueName) const {
    return observations.at(name).at(valueName);
  }

  /// Returns the non-null value 'valueName' of the observation 'name'.
  template <typename T>
  T observation(std::string_view name, std::string_view valueName) const {
    return observation(name, valueName).value<T>();
  }

  /// Return total number of rows in 'results'.
  size_t countRows() const {
    size_t numRows = 0;
    for (const auto& result : results) {
      numRows += result->size();
    }
    return numRows;
  }

  /// Return the only result. Throws if there are no results or more than one
  /// row or column.
  velox::Variant getOnlyResult() const {
    VELOX_CHECK_EQ(results.size(), 1);

    const auto& result = results[0];
    VELOX_CHECK_EQ(result->size(), 1);
    VELOX_CHECK_EQ(result->childrenSize(), 1);
    return result->childAt(0)->variantAt(0);
  }

  /// Typed accessor for the single scalar result. Throws if it is null.
  template <typename T>
  T getOnlyResult() const {
    return getOnlyResult().template value<T>();
  }

  /// Asserts that 'results' hold the rows of 'expected', in any order.
  void assertResults(const velox::RowVectorPtr& expected) const;

  /// Returns the stats of plan node 'nodeId', summed over the tasks of the
  /// stage that runs it. Throws if no stage runs the node.
  velox::exec::PlanNodeStats planNodeStats(
      const velox::core::PlanNodeId& nodeId) const;
};

class QueryTestBase : public velox::exec::test::HiveConnectorTestBase {
 protected:
  static constexpr auto kTestConnectorId = "test";
  static const inline std::string kDefaultSchema{
      connector::TestConnector::kDefaultSchema};

  /// Enables memory tracking and leak checking. Registers memory arbitrator,
  /// Presto scalar, aggregate, and window functions, Axiom function registry,
  /// and the thread pool executor used for query context creation.
  static void SetUpTestCase();

  /// Shuts down the async data cache, waits for all tasks to be deleted, and
  /// unregisters the memory arbitrator.
  static void TearDownTestCase();

  /// Registers local exchange source. Initializes the optimizer pool.
  void SetUp() override;

  /// Unregisters exchange sources.
  void TearDown() override;

  /// Populates 'testConnector_' before each test. The default registers the
  /// TPC-H tables without statistics. Override to register different tables or
  /// to attach statistics (e.g. via addTpchTables(scaleFactor)).
  virtual void configureTestConnector();

  /// Returns a PlanBuilder context that resolves unqualified table names in
  /// 'connectorId' and kDefaultSchema, and can look up tables.
  static logical_plan::PlanBuilder::Context makeContext(
      const std::string& connectorId = kTestConnectorId);

  /// Returns a PlanBuilder over makeContext().
  static logical_plan::PlanBuilder makePlanBuilder() {
    return logical_plan::PlanBuilder(makeContext());
  }

  /// Parses 'sql' using 'defaultConnectorId_' to resolve unqualified table
  /// names.
  logical_plan::LogicalPlanNodePtr parseSelect(std::string_view sql) {
    return parseSelect(sql, defaultConnectorId_);
  }

  logical_plan::LogicalPlanNodePtr parseSelect(
      std::string_view sql,
      const std::string& defaultConnectorId,
      const std::string& defaultSchema = "default");

  /// Parses a DELETE using 'defaultConnectorId_' to resolve its table name.
  logical_plan::LogicalPlanNodePtr parseDelete(std::string_view sql);

  /// Parses a REFRESH VECTOR INDEX using 'defaultConnectorId_' to resolve its
  /// table name, and returns its plans.
  ::axiom::sql::presto::RefreshVectorIndexStatement::Plans parseRefresh(
      std::string_view sql);

  /// Begins a write of the index that 'refresh' refreshes and runs its train
  /// plan, which writes codecs. Returns the write.
  connector::VectorIndexWriteHandlePtr trainVectorIndex(
      const ::axiom::sql::presto::RefreshVectorIndexStatement& refresh);

  /// Runs the refresh 'refresh'. Returns the number of embeddings it wrote and
  /// the id of its codecs.
  std::pair<int64_t, int64_t> refreshVectorIndex(
      const ::axiom::sql::presto::RefreshVectorIndexStatement& refresh);

  /// Runs REFRESH VECTOR INDEX 'sql', resolving its table name with
  /// 'defaultConnectorId_'. Returns the number of embeddings it wrote and the
  /// id of its codecs.
  std::pair<int64_t, int64_t> refreshVectorIndex(std::string_view sql);

  /// @param options If 'options.queryId' is set, it names the query's contexts
  /// and plan; otherwise a unique ID is generated.
  /// @param planFilePathPrefix If specified, writes the query graph, optimized
  /// and executable plans to files with specified path prefix.
  PlannedQuery planVelox(
      const logical_plan::LogicalPlanNodePtr& plan,
      const MultiFragmentPlan::Options& options =
          {
              .maxRemotePartitions = 4,
              .maxLocalPartitions = 4,
          },
      const std::optional<OptimizerOptions>& optimizerOptions = std::nullopt,
      const std::optional<std::string>& planFilePathPrefix = std::nullopt);

  PlannedQuery planVelox(
      const logical_plan::LogicalPlanNodePtr& plan,
      const connector::SchemaResolver& schemaResolver,
      const MultiFragmentPlan::Options& options =
          {
              .maxRemotePartitions = 4,
              .maxLocalPartitions = 4,
          },
      const std::optional<OptimizerOptions>& optimizerOptions = std::nullopt,
      const std::optional<std::string>& planFilePathPrefix = std::nullopt);

  /// Plans 'plan' for a single node with a single driver.
  PlannedQuery planVeloxSingleNode(
      const logical_plan::LogicalPlanNodePtr& plan);

  /// Plans 'plan' with 'placeholderValues', the values of its placeholders in
  /// order of position, with the default options. A non-empty 'queryId' names
  /// the query's contexts and plan; otherwise a unique ID is generated.
  PlannedQuery planVeloxWithPlaceholders(
      const logical_plan::LogicalPlanNodePtr& plan,
      const std::vector<velox::Variant>& placeholderValues,
      const std::string& queryId = "");

  /// Plans 'plan' with 'placeholderValues', the values of its placeholders in
  /// order of position. Only the v2 optimizer binds placeholders.
  PlannedQuery planVelox(
      const logical_plan::LogicalPlanNodePtr& plan,
      const std::vector<velox::Variant>& placeholderValues,
      const connector::SchemaResolver& schemaResolver,
      const MultiFragmentPlan::Options& options,
      const std::optional<OptimizerOptions>& optimizerOptions,
      const std::optional<std::string>& planFilePathPrefix);

  TestResult runVelox(
      const logical_plan::LogicalPlanNodePtr& plan,
      const MultiFragmentPlan::Options& options = {
          .maxRemotePartitions = 4,
          .maxLocalPartitions = 4,
      });

  /// Plans and runs 'plan' on a single node with a single driver.
  TestResult runVeloxSingleNode(const logical_plan::LogicalPlanNodePtr& plan);

  TestResult runVelox(
      const logical_plan::LogicalPlanNodePtr& plan,
      const connector::SchemaResolver& schemaResolver,
      const MultiFragmentPlan::Options& options = {
          .maxRemotePartitions = 4,
          .maxLocalPartitions = 4,
      });

  /// Executes 'query' once using the contexts retained during planning.
  /// Consumes its execution contexts even when execution fails.
  TestResult runFragmentedPlan(PlannedQuery& query);

  /// Runs the stages of 'reference' single-node and single-threaded, with the
  /// records of their scans.
  TestResult runVelox(const MultiFragmentPlan& reference);

  /// Checks that 'reference' and 'experiment' produce the same result.
  /// Runs 'reference' single-threaded.
  /// @return 'reference' result.
  TestResult checkSame(
      PlannedQuery& experiment,
      const MultiFragmentPlan& reference);

  /// Checks that 'reference' and 'velox' produce the same result.
  /// Runs 'reference' single-threaded. Runs 'planNode' multiple times using
  /// different parallelism settings. Runs single-node-single-threaded,
  /// single-node-multi-threaded, multi-node-single-threaded, and
  /// multi-node-multi-threaded. Uses options.maxRemotePartitions for multi-node
  /// runs and options.maxLocalPartitions for multi-threaded runs. Doesn't run
  /// with higher parallelism than specified in 'options'. E.g. if options =
  /// {.maxRemotePartitions = 1, .maxLocalPartitions = 1}, then runs only once
  /// (single-node-single-threaded). All runs are expected to produce the same
  /// result that matches result of 'reference'.
  void checkSame(
      const logical_plan::LogicalPlanNodePtr& planNode,
      const MultiFragmentPlan& reference,
      const MultiFragmentPlan::Options& options = {
          .maxRemotePartitions = 4,
          .maxLocalPartitions = 4,
      });

  void checkSame(
      const logical_plan::LogicalPlanNodePtr& planNode,
      const std::vector<velox::RowVectorPtr>& referenceResult,
      const MultiFragmentPlan::Options& options = {
          .maxRemotePartitions = 4,
          .maxLocalPartitions = 4,
      });

  velox::core::PlanNodePtr toSingleNodePlan(
      const logical_plan::LogicalPlanNodePtr& logicalPlan,
      int32_t numDrivers = 1) {
    return toSingleNodePlan(logicalPlan, {}, numDrivers);
  }

  /// Plans 'logicalPlan' to run on 'numWorkers' workers with 4 drivers each.
  MultiFragmentPlanPtr toDistributedPlan(
      const logical_plan::LogicalPlanNodePtr& logicalPlan,
      int32_t numWorkers = 4) {
    return planVelox(
               logicalPlan,
               {.maxRemotePartitions = numWorkers, .maxLocalPartitions = 4})
        .plan;
  }

  /// Plans 'logicalPlan' with 'placeholderValues', the values of its
  /// placeholders in order of position (see logical_plan::PlaceholderExpr).
  velox::core::PlanNodePtr toSingleNodePlan(
      const logical_plan::LogicalPlanNodePtr& logicalPlan,
      const std::vector<velox::Variant>& placeholderValues,
      int32_t numDrivers = 1);

  void checkSameSingleNode(
      const logical_plan::LogicalPlanNodePtr& planNode,
      const MultiFragmentPlan& reference,
      int32_t numDrivers = 1) {
    checkSame(
        planNode,
        reference,
        {.maxRemotePartitions = 1, .maxLocalPartitions = numDrivers});
  }

  void checkSameSingleNode(
      const logical_plan::LogicalPlanNodePtr& planNode,
      const std::vector<velox::RowVectorPtr>& referenceResult,
      int32_t numDrivers = 1) {
    checkSame(
        planNode,
        referenceResult,
        {.maxRemotePartitions = 1, .maxLocalPartitions = numDrivers});
  }

  velox::memory::MemoryPool& optimizerPool() const {
    return *optimizerPool_;
  }

  /// A query graph context, current from construction to destruction, for
  /// running optimizer components such as the filter selectivity estimator.
  class ScopedQueryGraphContext {
   public:
    ScopedQueryGraphContext(
        velox::memory::MemoryPool& pool,
        std::shared_ptr<optimizer::FunctionRegistry> functionRegistry);

    ~ScopedQueryGraphContext();

    ScopedQueryGraphContext(const ScopedQueryGraphContext&) = delete;
    ScopedQueryGraphContext& operator=(const ScopedQueryGraphContext&) = delete;

   private:
    velox::HashStringAllocator allocator_;
    optimizer::QueryGraphContext context_;
  };

  /// Makes a query graph context current until the returned object is
  /// destroyed.
  ScopedQueryGraphContext scopedQueryGraphContext() const {
    return {*optimizerPool_, functionRegistry_};
  }

  /// Returns the function semantics the suite plans with: Presto functions,
  /// registered in SetUpTestCase. Subclasses may register more.
  static const std::shared_ptr<optimizer::FunctionRegistry>&
  functionRegistry() {
    return functionRegistry_;
  }

  /// Returns the optimizer's total cost for the best plan. Useful for verifying
  /// that cost tracking includes specific operators (e.g., projections).
  optimizer::v1::PlanCost optimizationCost(
      const logical_plan::LogicalPlanNodePtr& logicalPlan,
      const MultiFragmentPlan::Options& options =
          {
              .maxRemotePartitions = 1,
              .maxLocalPartitions = 1,
          },
      const std::optional<OptimizerOptions>& optimizerOptions = std::nullopt);

  /// Builds Optimization from 'logicalPlan' and invokes 'callback'. The
  /// Optimization instance stays alive for the duration of the callback.
  void verifyOptimization(
      const logical_plan::LogicalPlanNode& logicalPlan,
      const std::function<void(v1::Optimization&)>& callback,
      const std::optional<OptimizerOptions>& optimizerOptions = std::nullopt);

  /// Runs v2 through 'pass' and invokes 'callback' while the resulting tree IR
  /// and its QueryGraphContext remain alive. Physical planning places the plan
  /// on the workers and drivers of 'options'.
  void verifyOptimization(
      const logical_plan::LogicalPlanNode& logicalPlan,
      Optimizer::Pass pass,
      const std::function<void(NodeCP)>& callback,
      const MultiFragmentPlan::Options& options =
          {
              .maxRemotePartitions = 1,
              .maxLocalPartitions = 1,
          },
      const std::optional<OptimizerOptions>& optimizerOptions = std::nullopt);

  /// Creates a fresh query context using this fixture's configuration.
  std::shared_ptr<velox::core::QueryCtx> newQueryCtx();

  static v1::VeloxHistory& suiteHistory() {
    return *gSuiteHistory;
  }

  /// Returns the full path to a test data file in test_data/.
  static std::string getTestDataPath(const std::string& filename);

  // Matcher helpers: matchXxx returns a PlanMatcherBuilder; startXxx returns
  // the matcher of one kind of node, which a matchXxx takes.

  static velox::core::PlanMatcherBuilder matchScan(
      const std::string& tableName) {
    return velox::core::PlanMatcherBuilder().tableScan(
        SchemaTableName{"default", tableName}.toString());
  }

  static velox::core::PlanMatcherBuilder matchScan(
      const std::string& tableName,
      const velox::RowTypePtr& outputType) {
    return velox::core::PlanMatcherBuilder().tableScan(
        SchemaTableName{"default", tableName}.toString(), outputType);
  }

  static velox::core::PlanMatcherBuilder matchValues() {
    return velox::core::PlanMatcherBuilder().values();
  }

  /// Matches a Values node with no rows, whatever its columns.
  static velox::core::PlanMatcherBuilder matchEmptyValues();

  /// Matches any FixedPointNode.
  static velox::core::PlanMatcherBuilder matchFixedPoint() {
    return velox::core::PlanMatcherBuilder().fixedPoint();
  }

  /// Matches a FixedPointNode as 'match' describes it.
  static velox::core::PlanMatcherBuilder matchFixedPoint(
      velox::core::FixedPointMatch match) {
    return velox::core::PlanMatcherBuilder().fixedPoint(std::move(match));
  }

  /// Starts describing a fixed point whose output state entry is
  /// 'outputStateEntry', for matchFixedPoint().
  static velox::core::FixedPointMatch startFixedPoint(
      const std::string& outputStateEntry) {
    return velox::core::FixedPointMatch(outputStateEntry);
  }

  /// Matches a read of the rows the previous iteration added to state
  /// 'stateName', taking the state columns 'columns' names. See
  /// PlanMatcherBuilder::stateSource.
  static velox::core::PlanMatcherBuilder matchDelta(
      const std::string& stateName,
      const std::vector<std::string>& columns) {
    return velox::core::PlanMatcherBuilder().stateSource(
        stateName, /*delta=*/true, columns);
  }

  static velox::core::PlanMatcherBuilder matchValues(
      const velox::RowTypePtr& outputType) {
    return velox::core::PlanMatcherBuilder().values(outputType);
  }

  /// Matches a Values node whose rows equal 'expected' (order-insensitive).
  static velox::core::PlanMatcherBuilder matchValues(
      const velox::RowVectorPtr& expected) {
    return velox::core::PlanMatcherBuilder().values(
        std::vector<velox::RowVectorPtr>{expected});
  }

  /// Matches a Values node whose rows equal 'rows' (order-insensitive). All
  /// columns have type T and are named c0, c1, and so on. 'rows' must not be
  /// empty.
  template <typename T>
  velox::core::PlanMatcherBuilder matchValues(
      const std::vector<std::vector<std::optional<T>>>& rows) {
    VELOX_CHECK(!rows.empty());
    return matchValues(makeRowVector(makeColumns(rows[0].size(), rows)));
  }

  /// Same as above, with column names. 'rows' may be empty.
  template <typename T>
  velox::core::PlanMatcherBuilder matchValues(
      const std::vector<std::string>& names,
      const std::vector<std::vector<std::optional<T>>>& rows) {
    return matchValues(makeRowVector(names, makeColumns(names.size(), rows)));
  }

  /// Creates a QueryCtx with the specified query ID.
  std::shared_ptr<velox::core::QueryCtx> makeQueryCtx(
      const std::string& queryId);

  inline static std::unordered_map<std::string, std::string> config_;

  OptimizerOptions optimizerOptions_;

  /// Sets connector session property 'key'='value' for 'connectorId', applied
  /// to the connector metadata and the Velox connector of subsequent queries.
  void setConnectorSession(
      const std::string& connectorId,
      const std::string& key,
      std::string value) {
    connectorSessionProperties_[connectorId][key] = std::move(value);
  }

  /// Clears all connector session properties set via setConnectorSession.
  void clearConnectorSession() {
    connectorSessionProperties_.clear();
  }

  // Per-connector session properties passed to the OptimizerSession. Tests set
  // entries via setConnectorSession; empty by default.
  connector::ConnectorProperties connectorSessionProperties_;

  // When true, `optimize()` routes through the v2 optimizer pipeline instead of
  // v1. Lets one fixture run the same tests through either optimizer (e.g. set
  // from a TEST_P parameter).
  bool useV2_{true};

  std::shared_ptr<connector::TestConnector> testConnector_;

  // When set, called after each v2 optimizer pass in every planVelox call of
  // the test. Set it while debugging to inspect the IR between passes.
  Optimizer::PassCallback afterPass_;

  // The token that cancels every query the test plans. Never cancelled unless
  // the test sets one.
  folly::CancellationToken cancellationToken_;

  // Connector used by parseSelect(sql). Subclasses may change it in SetUp.
  std::string defaultConnectorId_{kTestConnectorId};

  // Whether the parse helpers fold constant expressions while parsing, as the
  // Axiom CLI and Axel do. A subclass testing a parser user that does not fold
  // clears it.
  bool foldConstantsWhileParsing_{true};

  // Sink for the component sessions this fixture spawns (parser, optimizer,
  // runner). Kept separate from connectorStatsWriter_ so a subclass can assert
  // which side recorded a metric.
  velox::ConcurrentRuntimeStatWriter statsWriter_;

  // Sink for the connector sessions this fixture spawns.
  velox::ConcurrentRuntimeStatWriter connectorStatsWriter_;

  // Provider that routes every connector to connectorStatsWriter_.
  connector::StatWriterProvider connectorStatWriterProvider();

 private:
  // Returns a context for 'queryId' with this fixture's connector session
  // properties and connector stat writer.
  connector::ConnectorContextPtr makeConnectorContext(std::string queryId);

  // Checks that 'experiment' produces 'referenceResult'. Returns
  // 'referenceResult'.
  TestResult checkSameResult(
      PlannedQuery& experiment,
      TestResult referenceResult);

  // Transposes 'rows' into 'numColumns' flat vectors.
  template <typename T>
  std::vector<velox::VectorPtr> makeColumns(
      size_t numColumns,
      const std::vector<std::vector<std::optional<T>>>& rows) {
    for (const auto& row : rows) {
      VELOX_CHECK_EQ(row.size(), numColumns);
    }
    std::vector<velox::VectorPtr> columns;
    columns.reserve(numColumns);
    for (size_t i = 0; i < numColumns; ++i) {
      std::vector<std::optional<T>> values;
      values.reserve(rows.size());
      for (const auto& row : rows) {
        values.push_back(row[i]);
      }
      columns.push_back(makeNullableFlatVector<T>(values));
    }
    return columns;
  }

  std::shared_ptr<velox::memory::MemoryPool> optimizerPool_;

  std::unique_ptr<optimizer::v1::VeloxHistory> history_;

  inline static int32_t gQueryCounter{0};
  inline static std::unique_ptr<v1::VeloxHistory> gSuiteHistory;
  inline static std::shared_ptr<optimizer::FunctionRegistry> functionRegistry_;
  // The table functions the suite's plans and SQL can call:
  // logical_plan::test::TestTableFunctions.
  inline static std::shared_ptr<logical_plan::TableFunctionRegistry>
      tableFunctions_;
};

/// Filters on BIGINT columns.
inline auto eq(const std::string& name, int64_t n) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::equal(n));
}

inline auto lt(const std::string& name, int64_t n) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::lessThan(n));
}

inline auto gt(const std::string& name, int64_t n) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::greaterThan(n));
}

inline auto gte(const std::string& name, int64_t n) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::greaterThanOrEqual(n));
}

inline auto lte(const std::string& name, int64_t n) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::lessThanOrEqual(n));
}

inline auto between(const std::string& name, int64_t min, int64_t max) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::between(min, max));
}

/// Filters on DOUBLE columns.
inline auto gt(const std::string& name, double d) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::greaterThanDouble(d));
}

inline auto lt(const std::string& name, double d) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::lessThanDouble(d));
}

/// Filters on VARCHAR columns.
inline auto eq(const std::string& name, const std::string& value) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::equal(value));
}

inline auto lt(const std::string& name, const std::string& value) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::lessThan(value));
}

inline auto gt(const std::string& name, const std::string& value) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::greaterThan(value));
}

inline auto in(
    const std::string& name,
    const std::vector<std::string>& values) {
  return velox::common::test::singleSubfieldFilter(
      name, velox::common::Filter::in(values));
}

} // namespace facebook::axiom::optimizer::test

#define AXIOM_ASSERT_PLAN(plan, matcher)        \
  {                                             \
    auto _axiom_plan_ = (plan);                 \
    ASSERT_TRUE((matcher)->match(_axiom_plan_)) \
        << _axiom_plan_->toString(true, true);  \
  }

#define AXIOM_ASSERT_DISTRIBUTED_PLAN(plan, matcher) \
  {                                                  \
    auto _axiom_plan_ = (plan);                      \
    ASSERT_TRUE((matcher)->match(*_axiom_plan_))     \
        << _axiom_plan_->toString(true);             \
  }

// Asserts the plan shape under v1 only. An existing pin marks an open v2 gap;
// do not add new ones. Under v2 the query still has to plan, which the call
// producing `plan` verifies, but its shape is not compared. Reads `useV2_`
// from the fixture. The fix that closes the gap replaces the pin with
// `AXIOM_ASSERT_PLAN` or `AXIOM_ASSERT_PLAN_V2`.
#define AXIOM_ASSERT_PLAN_V1(plan, matcher)       \
  {                                               \
    auto _axiom_plan_ = (plan);                   \
    if (!useV2_) {                                \
      ASSERT_TRUE((matcher)->match(_axiom_plan_)) \
          << _axiom_plan_->toString(true, true);  \
    }                                             \
  }

// AXIOM_ASSERT_DISTRIBUTED_PLAN under the same terms.
#define AXIOM_ASSERT_DISTRIBUTED_PLAN_V1(plan, matcher) \
  {                                                     \
    auto _axiom_plan_ = (plan);                         \
    if (!useV2_) {                                      \
      ASSERT_TRUE((matcher)->match(*_axiom_plan_))      \
          << _axiom_plan_->toString(true);              \
    }                                                   \
  }

// Asserts the plan shape under v2 only, in a suite that runs under both
// optimizers, for a query whose v1 plan differs. Under v1 the query still has
// to plan, which the call producing `plan` verifies, but its shape is not
// compared. Reads `useV2_` from the fixture.
#define AXIOM_ASSERT_PLAN_V2(plan, matcher)       \
  {                                               \
    auto _axiom_plan_ = (plan);                   \
    if (useV2_) {                                 \
      ASSERT_TRUE((matcher)->match(_axiom_plan_)) \
          << _axiom_plan_->toString(true, true);  \
    }                                             \
  }

// AXIOM_ASSERT_DISTRIBUTED_PLAN under the same terms.
#define AXIOM_ASSERT_DISTRIBUTED_PLAN_V2(plan, matcher) \
  {                                                     \
    auto _axiom_plan_ = (plan);                         \
    if (useV2_) {                                       \
      ASSERT_TRUE((matcher)->match(*_axiom_plan_))      \
          << _axiom_plan_->toString(true);              \
    }                                                   \
  }

// Instantiates a value-parameterized (`TEST_P`) suite for both optimizers,
// producing `V1/<suite>.<case>/_` and `V2/<suite>.<case>/_`. The fixture must
// derive from `WithParamInterface<bool>` and set `useV2_ = GetParam()` in
// `SetUp`; `false` selects v1, `true` v2. The trailing `_` is gtest's mandatory
// value-parameter segment.
#define AXIOM_INSTANTIATE_V1_V2(test_suite)                       \
  INSTANTIATE_TEST_SUITE_P(                                       \
      V1, test_suite, ::testing::Values(false), [](const auto&) { \
        return std::string("_");                                  \
      });                                                         \
  INSTANTIATE_TEST_SUITE_P(                                       \
      V2, test_suite, ::testing::Values(true), [](const auto&) {  \
        return std::string("_");                                  \
      })
