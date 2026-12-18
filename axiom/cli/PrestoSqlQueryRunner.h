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
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/FunctionScheduler.h>
#include <folly/system/HardwareConcurrency.h>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <vector>
#include "axiom/common/ConfigRegistry.h"
#include "axiom/common/SessionConfig.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/SchemaResolver.h"
#include "axiom/optimizer/OptimizerSession.h"
#include "axiom/optimizer/PlanAndStats.h"
#include "axiom/runner/LocalRunner.h"
#include "axiom/runner/ProgressReporter.h"
#include "axiom/runner/QueryProgress.h"
#include "axiom/sql/presto/SqlStatement.h"
#include "axiom/sql/presto/VectorIndexCodecTrainer.h"
#include "velox/common/file/TokenProvider.h"
#include "velox/common/vectorindex/LocalVectorIndex.h"
#include "velox/connectors/ConnectorRegistry.h"

namespace facebook::axiom::optimizer::v1 {
struct DerivedTable;
class RelationOp;
} // namespace facebook::axiom::optimizer::v1

namespace axiom::sql {

/// Credentials the caller supplies with one query, such as a token. The
/// application subclasses it and casts it back in its permission check.
struct CallerCredentials {
  virtual ~CallerCredentials() = default;
};

/// Checks permissions before query execution. Throws on denial and may return
/// a per-query token provider. No-op (nullptr) by default. `callerCredentials`
/// is the run's RunOptions::callerCredentials, or null.
using PermissionCheck =
    std::function<std::shared_ptr<facebook::velox::filesystems::TokenProvider>(
        std::string_view queryId,
        std::string_view sql,
        std::string_view catalog,
        std::optional<std::string_view> schema,
        const presto::ViewMap& views,
        const facebook::axiom::logical_plan::ReferencedTables& referencedTables,
        const CallerCredentials* callerCredentials)>;

/// Validates a logical plan before optimization and throws to reject a query
/// the deployment cannot execute. Runs before the optimizer, so it observes
/// expressions the optimizer would later constant-fold away.
///
/// Offered every statement that executes a plan the user wrote: SELECT,
/// INSERT, DELETE, CREATE TABLE AS SELECT, and EXPLAIN ANALYZE. Not offered
/// EXPLAIN in any other form, which does not execute and stays usable for
/// diagnosing a rejected query, nor SHOW SESSION, whose plan the runner builds
/// from the session config rather than parsing it from the statement.
///
/// An empty value disables checking. A single instance serves every query and
/// is called from planner threads, so implementations must be thread-safe.
using LogicalPlanCheck =
    std::function<void(const facebook::axiom::logical_plan::LogicalPlanNode&)>;

/// Holds query metadata captured at query start time.
struct QueryStartInfo {
  /// Unique identifier for this query execution.
  std::string queryId;

  /// SQL text of the query.
  std::string query;

  /// Wall-clock time when the query was created.
  std::chrono::system_clock::time_point createTime;

  /// Holds the session catalog in effect when the query started.
  std::string catalog;

  /// Holds the session schema in effect when the query started.
  std::string schema;

  /// Statement kind resolved during parsing. Remains empty in the start
  /// callback because parsing happens after onStart fires.
  std::optional<presto::SqlStatementKind> queryType;
};

/// Holds error details when a query fails.
struct ErrorInfo {
  /// Human-readable error message from the caught exception.
  std::string message;

  /// Template with placeholders (e.g. "Cannot resolve type {}") for grouping
  /// similar failures.
  std::string messageTemplate;

  /// Error code (e.g. "INVALID_ARGUMENT" or "SYNTAX_ERROR") from the
  /// structured exception classification. Empty for unclassified exceptions.
  std::string errorCode;

  /// Error source (e.g. "USER", "RUNTIME", "SYSTEM", "EXTERNAL") from the
  /// structured exception classification. Empty for unclassified exceptions.
  std::string errorSource;

  /// Source file the failure was raised from. Empty for exceptions that carry
  /// no throw site.
  std::string file;

  /// Line within `file`. Meaningful only when `file` is set.
  size_t line{0};
};

/// Thrown by co_run() when a query is stopped by an external cancellation. A
/// dedicated type lets a client report a cancellation distinctly (e.g. the CLI
/// prints "Query cancelled.") by catching the type rather than matching on a
/// message or error code.
class QueryCancelledError : public std::exception {
 public:
  const char* what() const noexcept override {
    return "Query was cancelled";
  }
};

/// Returns a format template (placeholders, not substituted values) for
/// grouping similar failures. A VeloxException with no explicit template
/// synthesizes "Check failed: <expr>" from its failing expression (mirroring
/// QueryError::create); a PrestoSqlError or other exception without a template
/// yields empty, and the caller omits the field. Caveat: VELOX_FAIL with a
/// literal message returns that message, because VeloxException cannot
/// distinguish a literal from a format string; matches AxelQueryLogger.
std::string messageTemplateOf(const std::exception& e);

/// Per-phase wall-clock timing in microseconds, ordered by lifecycle stage.
struct QueryTiming {
  uint64_t onStart{0};
  uint64_t parse{0};
  uint64_t checkPermission{0};
  uint64_t optimize{0};
  uint64_t execute{0};
  /// End-to-end time from query creation through execution, excluding
  /// onComplete. Includes onStart, parse, permission check, optimize,
  /// and execute.
  uint64_t total{0};
};

/// Holds query metadata at completion time (success or failure).
struct QueryCompletionInfo {
  /// Carries query ID, SQL text, and creation timestamp from the start event.
  QueryStartInfo startInfo;

  /// Tables referenced by the parsed statement. Unset when parsing fails.
  std::optional<facebook::axiom::logical_plan::ReferencedTables>
      referencedTables;

  /// Contains error details when the query fails; std::nullopt on success.
  std::optional<ErrorInfo> errorInfo;

  /// True when the query was stopped by an external cancellation. A cancelled
  /// query is not an error, so it carries no errorInfo -- this flag lets a
  /// telemetry consumer tell cancellation apart from a successful empty result.
  bool cancelled{false};

  /// Serialized Velox execution plan.
  std::string planString;

  /// Per-phase wall-clock and CPU timing.
  QueryTiming timing;

  /// Number of rows in the query result.
  int64_t numOutputRows{0};

  /// Wall-clock time when the query finished, excluding onComplete.
  std::chrono::system_clock::time_point endTime;
};

/// Invoked when a query starts, before parsing.
using QueryStartCallback = std::function<void(const QueryStartInfo&)>;

/// Invoked when a query completes, whether it succeeded or failed.
using QueryCompletionCallback = std::function<void(const QueryCompletionInfo&)>;

/// Executes Presto SQL queries.
class PrestoSqlQueryRunner {
 public:
  /// Prefix for optimizer session properties (e.g., "optimizer.sample_joins").
  static constexpr const char* kOptimizerPrefix = "optimizer";

  /// Prefix for runner session properties.
  static constexpr const char* kRunnerPrefix = "runner";

  /// Prefix for parser session properties (e.g., "parser.friendly_sql").
  static constexpr const char* kParserPrefix = "parser";

  /// Prefix for Velox execution session properties (e.g.,
  /// "execution.session_timezone").
  static constexpr const char* kExecutionPrefix = "execution";

  /// Name of the catalog registerSystemCatalog() registers.
  static constexpr const char* kSystemCatalog = "system";

  /// Constructs a runner that resolves catalogs only through the given
  /// registries. Both registries must outlive this runner. The connector
  /// registry is installed on every Velox query context the runner creates.
  /// @param user Non-empty identity exposed by `CURRENT_USER` and used as the
  /// default table owner in DDL.
  /// @param connectorRegistry Execution connectors available to queries.
  /// @param metadataRegistry Catalog metadata available during planning.
  /// @param vectorIndexCodecTrainer Optional trainer of REFRESH VECTOR INDEX's
  /// codecs, given to every query (see presto::VectorIndexCodecTrainer).
  /// Without one, REFRESH trains each codec with vector_index_train.
  /// @param progressScheduler Optional, non-owned scheduler for queries that
  /// set `RunOptions::onProgress`. It must outlive this runner. Such queries
  /// fail if the scheduler is null.
  /// @param useOptimizerV2 Routes all queries through the v2 optimizer by
  /// default. `EXPLAIN (TYPE GRAPH)` is supported only under v1.
  PrestoSqlQueryRunner(
      std::string user,
      facebook::velox::connector::ConnectorRegistry::Registry&
          connectorRegistry,
      facebook::axiom::connector::ConnectorMetadataRegistry::Registry&
          metadataRegistry,
      std::shared_ptr<const presto::VectorIndexCodecTrainer>
          vectorIndexCodecTrainer = nullptr,
      folly::FunctionScheduler* progressScheduler = nullptr,
      bool useOptimizerV2 = true);

  virtual ~PrestoSqlQueryRunner() = default;

  /// Identity of the user running queries. Used as the table owner in DDL and
  /// for the SQL `CURRENT_USER` function.
  const std::string& user() const {
    return user_;
  }

  /// Whether live progress reporting is available, i.e. a progress scheduler
  /// was supplied at construction. A query that sets RunOptions::onProgress
  /// requires this; callers gate progress display on it.
  bool supportsProgress() const {
    return progressScheduler_ != nullptr;
  }

  /// Initializes the runner with connectors, an optional permission check, an
  /// optional logical plan check that rejects plans the deployment cannot
  /// execute, and a query ID generator (defaults to QueryIdGenerator if not
  /// provided). Call once before running queries; a second call fails.
  void initialize(
      const std::function<std::pair<std::string, std::string>()>&
          initializeConnectors,
      PermissionCheck permissionCheck = {},
      LogicalPlanCheck logicalPlanCheck = {},
      std::function<std::string()> queryIdGenerator = {});

  /// Registers a `system` catalog in the registries given at construction. It
  /// reports this runner's session properties and the information_schema of
  /// every catalog in those registries. Call after initialize(). Fails if the
  /// registries, or the registries they are layered over, already hold a
  /// `system` catalog.
  ///
  /// The catalog stays in the registries after this runner is destroyed and
  /// keeps reporting the runner's last session. Every runner over the same
  /// registries sees it, so an application with several runners gives each one
  /// child registries over the shared ones, created after the shared catalogs
  /// are registered. The catalog's connector and metadata refer to each other,
  /// so the application removes both or neither.
  void registerSystemCatalog();

  struct RunOptions {
    int32_t numWorkers{1};
    int32_t numDrivers{1};

    /// Cooperative execution deadline in microseconds; 0 means no limit. Bounds
    /// the execution phase only -- not parsing, permission checks, or
    /// optimization -- and is cooperative rather than a hard wall-clock cap: a
    /// non-yielding operator can overrun it, and winding the cancelled query
    /// down adds teardown latency. When exceeded, run() fails with a user
    /// error.
    int64_t timeoutMicros{0};

    std::optional<std::string> defaultConnectorId;
    std::optional<std::string> defaultSchema;

    /// Query ID override. If set, run() uses this value instead of generating
    /// a new one. Useful for correlating queries across systems.
    std::optional<std::string> queryId;

    /// Token provider for authenticated file system access, which connectors
    /// also get through ConnectorSession::tokenProvider(). Used by
    /// runUnchecked(). Must be null for run(), which gets the provider from
    /// the permission check callback.
    std::shared_ptr<facebook::velox::filesystems::TokenProvider> tokenProvider;

    /// Override for session start time (milliseconds since epoch). If not
    /// set, uses the current time. Used by tests to verify current_timestamp.
    std::optional<uint64_t> sessionStartTimeMs;

    /// If true, EXPLAIN ANALYZE output includes custom operator stats.
    bool debugMode{false};

    /// Called before parsing. Receives query metadata (query ID, SQL text,
    /// creation time, and session catalog/schema).
    QueryStartCallback onStart;

    /// Called to report progress while the query runs; see
    /// progressReportIntervalMs for cadence.
    facebook::axiom::runner::QueryProgressCallback onProgress;

    /// Approximate interval between progress reports, in milliseconds (plus a
    /// best-effort final report at completion). Clamped up to
    /// runner::ProgressReporter::kMinProgressReportIntervalMs.
    int32_t progressReportIntervalMs{facebook::axiom::runner::ProgressReporter::
                                         kDefaultProgressReportIntervalMs};

    /// Called after execution completes (success or failure). Carries
    /// telemetry only: timing, query ID, error info, row counts. Results
    /// are returned from run(), not passed through callbacks.
    QueryCompletionCallback onComplete;

    /// Cancels the query's execution when tripped. run() composes it onto the
    /// result drain; a cancelled query throws QueryCancelledError. Defaults to
    /// a never-cancelled token. (For the co_run() generator, compose the token
    /// with folly::coro::co_withCancellation instead.)
    folly::CancellationToken cancellationToken;

    /// Resolves a component id to its stat writer; an application backs this
    /// with its own aggregate. Defaults to a no-op writer, so a run that
    /// records says so by supplying one.
    facebook::axiom::connector::StatWriterProvider componentStatWriterProvider{
        facebook::axiom::connector::ConnectorContext::noopStatWriterProvider()};

    /// Resolves a connector id to its stat writer, backing the sessions the
    /// query's context hands out. Same default.
    facebook::axiom::connector::StatWriterProvider connectorStatWriterProvider{
        facebook::axiom::connector::ConnectorContext::noopStatWriterProvider()};

    /// Passed to the permission check. Must be null for runUnchecked(),
    /// executeSelectOrInsert(), and a runner without a permission check, which
    /// all skip the check.
    std::shared_ptr<const CallerCredentials> callerCredentials;
  };

  /// Represents one increment of a streamed query result from co_run().
  /// Runner-produced chunks have one of these shapes:
  /// - `message` only for statements that return a status line.
  /// - `batch` and `batchType` when a result batch is produced.
  /// - `batchType` only when a row-producing statement produces no batches.
  ///
  /// Modeled like SqlResult so the same explicit-move rule applies.
  struct SqlResultChunk {
    /// Creates a message-bearing chunk.
    explicit SqlResultChunk(std::string message);

    /// Creates a batch-bearing chunk from a non-null batch and records its
    /// type.
    explicit SqlResultChunk(facebook::velox::RowVectorPtr batch);

    /// Creates the metadata-only chunk for an empty result from a non-null
    /// type.
    explicit SqlResultChunk(facebook::velox::RowTypePtr batchType);

    SqlResultChunk(const SqlResultChunk&) = default;
    SqlResultChunk& operator=(const SqlResultChunk&) = default;

    // Explicit move, mirroring SqlResult: GCC 12 elides the aggregate move
    // across a co_yield, leaving the chunk referring to storage in the
    // destroyed coroutine frame.
    SqlResultChunk(SqlResultChunk&& other) noexcept
        : message{std::move(other.message)},
          batch{std::move(other.batch)},
          batchType{std::move(other.batchType)} {}

    SqlResultChunk& operator=(SqlResultChunk&& other) noexcept {
      message = std::move(other.message);
      batch = std::move(other.batch);
      batchType = std::move(other.batchType);
      return *this;
    }

    ~SqlResultChunk() = default;

    std::optional<std::string> message;
    facebook::velox::RowVectorPtr batch;

    /// Carries the type of `batch`. For an empty row-producing result, the
    /// first and only chunk carries the result type with a null `batch`.
    facebook::velox::RowTypePtr batchType;
  };

  /// Represents a materialized query result from run() or runUnchecked().
  /// Runner-produced values have one of these shapes:
  /// - `message` only for statements that return a status line.
  /// - `results` and `resultType` when one or more batches are produced.
  /// - `resultType` only when a row-producing statement produces no batches.
  struct SqlResult {
    /// Creates a message-bearing result.
    explicit SqlResult(std::string message);

    /// Creates a result from a non-empty batch vector and derives `resultType`
    /// from its non-null first batch.
    explicit SqlResult(std::vector<facebook::velox::RowVectorPtr> results);

    /// Creates a metadata-only empty result from a non-null type.
    explicit SqlResult(facebook::velox::RowTypePtr resultType);

    SqlResult(const SqlResult&) = default;
    SqlResult& operator=(const SqlResult&) = default;

    // GCC 12 may otherwise elide the aggregate move across a co_await, leaving
    // the result referring to storage in the destroyed child coroutine frame.
    SqlResult(SqlResult&& other) noexcept
        : message{std::move(other.message)},
          results{std::move(other.results)},
          resultType{std::move(other.resultType)} {}

    SqlResult& operator=(SqlResult&& other) noexcept {
      message = std::move(other.message);
      results = std::move(other.results);
      resultType = std::move(other.resultType);
      return *this;
    }

    ~SqlResult() = default;

    std::optional<std::string> message;
    std::vector<facebook::velox::RowVectorPtr> results;

    /// Carries the type of `results`, including when a row-producing statement
    /// produces no result batches.
    facebook::velox::RowTypePtr resultType;
  };

  /// Runs a single SQL statement with full lifecycle: generates a query ID,
  /// fires onStart, parses, checks permissions, executes, fires onComplete.
  /// Yields the result incrementally as SqlResultChunks -- one message chunk
  /// for a statement that returns a status line, one chunk per result batch for
  /// a row-producing statement, or one metadata-only chunk when such a
  /// statement produces no batches -- so a caller can consume rows as they
  /// arrive.
  /// On failure, fires onComplete with error telemetry then re-throws from the
  /// consumer's next().
  ///
  /// The canonical async entry point. A caller in a coroutine context loops
  /// this (while (auto chunk = co_await gen.next())); run() is a synchronous
  /// convenience that drains it into a SqlResult. To cancel, compose a token
  /// onto the consumption with folly::coro::co_withCancellation; a cancelled
  /// query surfaces a QueryCancelledError. Cancellation applies to query
  /// execution (the result drain) and takes effect once execution begins.
  ///
  /// Uses Folly's `CleanableAsyncGenerator` async-cleanup pattern. The owner
  /// must await `cleanup()` on every exit, including for a generator that was
  /// never pulled. Cleanup stops any active execution, finishes its cleanup,
  /// and cancels its deadline. Cleanup after partial consumption completes
  /// telemetry as cancelled.
  virtual folly::coro::CleanableAsyncGenerator<SqlResultChunk> co_run(
      std::string sql,
      RunOptions options);

  /// Synchronous convenience over co_run(), for tests and simple synchronous
  /// entry points. Blocks the calling thread, so it must NOT be called from a
  /// Velox executor thread or within a coroutine (co_await co_run() there).
  SqlResult run(std::string_view sql, const RunOptions& options);

  /// Runs a single parsed SQL statement without lifecycle hooks (no permission
  /// check, no callbacks). The logical plan check still applies: it is a
  /// correctness gate rather than a lifecycle hook, so no entry point skips
  /// it. Use run(string_view, RunOptions) for the full lifecycle.
  SqlResult runUnchecked(
      const presto::SqlStatement& statement,
      const RunOptions& options);

  /// Runs a single SELECT or INSERT statement and returns the LocalRunner. The
  /// caller is responsible for retrieving the results from LocalRunner.
  /// @return LocalRunner executing the provided `statement`.
  /// @throws VeloxUserError if `statement` is not SELECT or INSERT
  std::shared_ptr<facebook::axiom::runner::LocalRunner> executeSelectOrInsert(
      const presto::SqlStatement& statement,
      const RunOptions& options);

  /// Splits SQL text into individual statements separated by semicolons.
  /// @param sql SQL text containing one or more statements.
  /// @return Vector of individual SQL statements.
  std::vector<std::string_view> splitStatements(std::string_view sql);

  /// Parses SQL text containing one or more semicolon-separated statements.
  /// @param sql SQL text to parse.
  /// @param context The query's connector context, so the parser's sessions
  /// are the ones the rest of the query uses, or null for one of the parse's
  /// own.
  /// @param queryCtx The query's QueryCtx, which folds constant expressions,
  /// or null to leave them unfolded.
  /// @return Vector of parsed statements.
  std::vector<presto::SqlStatementPtr> parseMultiple(
      std::string_view sql,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx);

  /// Parses SQL text containing one statement.
  /// @param context See parseMultiple().
  /// @param queryCtx See parseMultiple().
  /// @return Parsed statement.
  /// @throw VeloxUserError if the SQL text contains multiple statements.
  presto::SqlStatementPtr parseSingle(
      std::string_view sql,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx);

  /// Generates DOT representation of the logical plan for a single SELECT
  /// statement. The output can be rendered using Graphviz:
  ///   dot -Tsvg output.dot -o output.svg
  /// @param sql A single SELECT or EXPLAIN SELECT statement.
  std::string toLogicalPlanDot(std::string_view sql);

  /// Generates DOT representation of the multi-fragment plan for a single
  /// SELECT statement. The output can be rendered using Graphviz:
  ///   dot -Tsvg output.dot -o output.svg
  /// @param sql A single SELECT or EXPLAIN SELECT statement.
  /// @param numWorkers Number of workers for distributed planning.
  /// @param numDrivers Number of drivers per worker.
  std::string toMultiFragmentPlanDot(
      std::string_view sql,
      int32_t numWorkers,
      int32_t numDrivers);

  /// Returns the session configuration.
  facebook::axiom::SessionConfig& sessionConfig() {
    return *sessionConfig_;
  }

  /// Runs CREATE TABLE: creates the table and commits it. With 'explain',
  /// checks the statement without creating the table.
  folly::coro::Task<facebook::axiom::connector::TablePtr> co_createTable(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::CreateTableStatement& statement,
      bool explain);

  folly::coro::Task<facebook::axiom::connector::TablePtr> co_createTable(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::CreateTableAsSelectStatement& statement,
      bool explain);

  std::string dropTable(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::DropTableStatement& statement);

  folly::coro::Task<std::string> co_addColumn(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::AddColumnStatement& statement,
      bool explain);

  /// Runs ALTER TABLE ADD VECTOR INDEX and returns the message to show. With
  /// 'explain', checks the statement without adding the index.
  folly::coro::Task<std::string> co_addVectorIndex(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::AddVectorIndexStatement& statement,
      bool explain);

  /// Runs ALTER TABLE DROP VECTOR INDEX and returns the message to show. With
  /// 'explain', checks the statement without dropping the index.
  std::string dropVectorIndex(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::DropVectorIndexStatement& statement,
      bool explain);

  std::string createSchema(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::CreateSchemaStatement& statement);

  std::string dropSchema(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::DropSchemaStatement& statement);

  /// Constant-folds the CALL statement's bound arguments and awaits the
  /// procedure's execute(); returns "CALL".
  folly::coro::Task<std::string> co_call(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::CallStatement& statement);

  /// Returns the default connector ID set during initialization.
  const std::string& defaultConnectorId() const {
    return defaultConnectorId_;
  }

  /// Returns the default schema set during initialization.
  const std::string& defaultSchema() const {
    return defaultSchema_;
  }

 private:
  // Checks permissions for the query via the configured PermissionCheck
  // callback. Returns a TokenProvider for authenticated file system access.
  std::shared_ptr<facebook::velox::filesystems::TokenProvider> checkPermission(
      const RunOptions& options,
      QueryCompletionInfo& completionInfo,
      const presto::ViewMap& views,
      const facebook::axiom::logical_plan::ReferencedTables& referencedTables);

  // Invokes the configured LogicalPlanCheck, which see for the statements
  // that reach it. Called before CTAS creates its target table, so a rejected
  // query leaves nothing behind. No-op when no check is installed.
  void checkLogicalPlan(
      const facebook::axiom::logical_plan::LogicalPlanNode& logicalPlan) const;

  // Creates the CTAS target table and returns a SchemaResolver pointed at it.
  // 'explain' makes the creation a dry run, for the EXPLAIN forms that do not
  // run the query. Callers that execute must call checkLogicalPlan() first: a
  // rejected CTAS must not leave an empty table behind.
  folly::coro::Task<std::shared_ptr<facebook::axiom::connector::SchemaResolver>>
  co_createTargetTable(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const presto::CreateTableAsSelectStatement& ctas,
      bool explain);

  // Creates a query context over this runner's execution state. The context
  // owns a root memory pool of its own, capped by the
  // execution.query_max_memory_per_node session property (uncapped when 0B).
  // The context must not outlive the runner.
  std::shared_ptr<facebook::velox::core::QueryCtx> newQuery(
      const RunOptions& options);

  // Builds the context for 'queryId' from the current session config's
  // connector properties, and the writer provider the caller supplied.
  facebook::axiom::connector::ConnectorContextPtr makeConnectorContext(
      std::string_view queryId,
      const RunOptions& options) const;

  // Builds the context for 'queryId' as makeConnectorContext() does, and
  // records the statement's 'queryKind' and the 'options' token provider on it.
  facebook::axiom::connector::ConnectorContextPtr makeStatementContext(
      std::string_view queryId,
      const RunOptions& options,
      facebook::axiom::connector::QueryKind queryKind) const;

  // Builds an OptimizerSession from the current session config's optimizer
  // properties, attaching 'context', the explain flag, the
  // optimizer's stat writer, and the connector stat-writer provider.
  std::shared_ptr<facebook::axiom::optimizer::OptimizerSession>
  makeOptimizerSession(
      facebook::axiom::connector::ConnectorContextPtr context,
      bool explain,
      std::shared_ptr<facebook::velox::BaseRuntimeStatWriter> statsWriter);

  // Runs 'operation' on a v2 Optimizer over 'logicalPlan' with
  // 'placeholderValues', the values of its placeholders. The optimizer's
  // arena, session and evaluator live for the duration of the call, so
  // 'operation' must not let the optimizer's output escape it.
  template <typename Operation>
  auto withOptimizerV2(
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const facebook::axiom::logical_plan::LogicalPlanNode& logicalPlan,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      const std::shared_ptr<facebook::axiom::connector::SchemaResolver>&
          schemaResolver,
      bool explain,
      const std::vector<facebook::velox::Variant>& placeholderValues,
      Operation&& operation);

  std::string runExplain(
      const facebook::axiom::logical_plan::LogicalPlanNodePtr& logicalPlan,
      const facebook::axiom::ExplainOptions& explainOptions,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::shared_ptr<facebook::axiom::connector::SchemaResolver>
          schemaResolver = nullptr,
      const std::vector<facebook::velox::Variant>& placeholderValues = {});

  // Optimizes 'logicalPlan' and renders EXPLAIN (TYPE IO) output. Synchronous
  // (no execution), so it is kept out of the co_run() coroutine chain.
  std::string runExplainIo(
      const presto::SqlStatement& statement,
      const facebook::axiom::logical_plan::LogicalPlanNodePtr& logicalPlan,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::shared_ptr<facebook::axiom::connector::SchemaResolver>
          schemaResolver);

  // Runs 'logicalPlan', binding 'placeholderValues' to its placeholders, and
  // returns its Velox plan with the runtime stats of each operator. 'verbose',
  // or the debug mode of 'options', adds each operator's own counters.
  folly::coro::Task<std::string> co_runExplainAnalyze(
      const facebook::axiom::logical_plan::LogicalPlanNodePtr& logicalPlan,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::shared_ptr<facebook::axiom::connector::SchemaResolver>
          schemaResolver,
      std::vector<facebook::velox::Variant> placeholderValues,
      bool verbose);

  // Runs SHOW STATS FOR (<query>): optimizes the inner query's logical plan
  // and returns per-column and table-level statistics as a VALUES result.
  std::vector<facebook::velox::RowVectorPtr> runShowStatsForQuery(
      const presto::SqlStatement& sqlStatement,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx);

  // Parses SQL and returns the logical plan. See parseMultiple() for
  // 'context' and 'queryCtx'.
  facebook::axiom::logical_plan::LogicalPlanNodePtr toLogicalPlan(
      std::string_view sql,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx);

  // Optimizes provided logical plan.
  // @param checkDerivedTable Optional lambda to call after to-graph stage of
  // optimization. If returns 'false', the optimization stops and returns an
  // empty result.
  // @param checkBestPlan Optional lambda to call towards the end of
  // optimization after best plan is found. If returns 'false', the optimization
  // stops and returns an empty result.
  // @param placeholderValues The values of the plan's placeholders in order of
  // position. Only the v2 optimizer binds placeholders.
  facebook::axiom::optimizer::PlanAndStats optimize(
      const facebook::axiom::logical_plan::LogicalPlanNodePtr& logicalPlan,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::function<
          bool(const facebook::axiom::optimizer::v1::DerivedTable&)>&
          checkDerivedTable = nullptr,
      const std::function<bool(
          const facebook::axiom::optimizer::v1::RelationOp&)>& checkBestPlan =
          nullptr,
      std::shared_ptr<facebook::axiom::connector::SchemaResolver>
          schemaResolver = nullptr,
      bool explain = false,
      const std::vector<facebook::velox::Variant>& placeholderValues = {});

  std::shared_ptr<facebook::axiom::runner::LocalRunner> makeLocalRunner(
      facebook::axiom::optimizer::PlanAndStats& planAndStats,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context);

  // Returns a ProgressReporter polling `runner` (starting the shared scheduler
  // first) when options.onProgress is set, otherwise nullptr. Held behind a
  // unique_ptr because ProgressReporter is non-movable; keep it in scope for as
  // long as progress should be reported.
  std::unique_ptr<facebook::axiom::runner::ProgressReporter>
  startProgressReporter(
      facebook::axiom::runner::Runner& runner,
      std::string_view queryId,
      const RunOptions& options);

  // Runs a parsed SQL statement, writing optimize/execute timing into 'timing'
  // and the serialized Velox plan into 'planString'.
  folly::coro::CleanableAsyncGenerator<SqlResultChunk> co_runUnchecked(
      const presto::SqlStatement& statement,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::string& planString);

  // Runs an EXPLAIN statement, including IO and ANALYZE variants.
  folly::coro::AsyncGenerator<SqlResultChunk> co_runExplainStatement(
      const presto::ExplainStatement& explain,
      std::string_view queryId,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing);

  // Executes a CTAS, INSERT, or SELECT statement and yields its result batches.
  folly::coro::CleanableAsyncGenerator<SqlResultChunk> co_runPlanStatement(
      const presto::SqlStatement& statement,
      std::string_view queryId,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::string& planString);

  // Runs a REFRESH VECTOR INDEX inside an index write and returns the
  // number of embeddings it wrote. Puts the text of its two plans in
  // 'planString', with each operator's runtime stats if 'analyze', and with
  // its own counters too if 'verbose'.
  folly::coro::Task<facebook::velox::RowVectorPtr> co_runRefreshVectorIndex(
      const presto::RefreshVectorIndexStatement& refresh,
      std::string_view queryId,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::string& planString,
      bool analyze,
      bool verbose);

  // Executes a CREATE, DROP, or ALTER statement and returns its status message.
  folly::coro::Task<std::string> co_runDataDefinitionStatement(
      const presto::SqlStatement& statement,
      const facebook::axiom::connector::ConnectorContextPtr& context);

  // Runs a SHOW, SET, RESET, or USE session statement.
  folly::coro::CleanableAsyncGenerator<SqlResultChunk> co_runSessionStatement(
      const presto::SqlStatement& statement,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::string& planString);

  // Executes SHOW SESSION and yields batches or a type-only chunk when no
  // session properties match.
  folly::coro::CleanableAsyncGenerator<SqlResultChunk> co_showSession(
      const presto::ShowSessionStatement& statement,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::string& planString);

  // Optimizes and executes a logical plan, yielding each result batch as it is
  // produced. 'placeholderValues' are the values of the plan's placeholders in
  // order of position. Writes timing and plan string directly into the
  // passed-in references so values survive exceptions.
  folly::coro::CleanableAsyncGenerator<facebook::velox::RowVectorPtr>
  co_runLogicalPlan(
      const facebook::axiom::logical_plan::LogicalPlanNodePtr& logicalPlan,
      const RunOptions& options,
      const facebook::axiom::connector::ConnectorContextPtr& context,
      const std::shared_ptr<facebook::velox::core::QueryCtx>& queryCtx,
      QueryTiming& timing,
      std::string& planString,
      std::shared_ptr<facebook::axiom::connector::SchemaResolver>
          schemaResolver,
      std::vector<facebook::velox::Variant> placeholderValues);

  // Returns the query's session for `connectorId`, made on first use and
  // shared by every caller of the query.
  facebook::axiom::connector::ConnectorSessionPtr makeConnectorSession(
      const facebook::axiom::connector::ConnectorContextPtr& context,
      std::string_view connectorId) const;

  // Permission check callback invoked before query execution.
  PermissionCheck permissionCheck_;

  // Logical plan check invoked before execution. Empty installs no check.
  LogicalPlanCheck logicalPlanCheck_;

  // Generates unique query IDs.
  std::function<std::string()> queryIdGenerator_;
  std::shared_ptr<facebook::velox::cache::AsyncDataCache> cache_;
  std::shared_ptr<facebook::velox::memory::MemoryPool> rootPool_;
  std::shared_ptr<facebook::velox::memory::MemoryPool> optimizerPool_;
  std::shared_ptr<facebook::velox::memory::MemoryPool> executorPool_;

  // Presto function semantics this runner plans with. Set in initialize().
  std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>
      functionRegistry_;

  // The formats of the vector indexes this runner's queries search. Set in
  // initialize().
  std::shared_ptr<facebook::velox::common::vectorindex::LocalVectorIndexFormats>
      vectorIndexFormats_;

  std::shared_ptr<folly::CPUThreadPoolExecutor> executor_;
  std::shared_ptr<facebook::axiom::ConfigRegistry> configRegistry_;
  std::shared_ptr<facebook::axiom::SessionConfig> sessionConfig_;
  std::string defaultConnectorId_;
  std::string defaultSchema_;
  const std::string user_;
  std::atomic<int32_t> queryCounter_{0};
  const bool useOptimizerV2_{true};

  // Given to every query's ParserSession (see constructor).
  const std::shared_ptr<const presto::VectorIndexCodecTrainer>
      vectorIndexCodecTrainer_;

  // Progress-polling scheduler (see constructor). Started idempotently before
  // each progress-reporting query.
  folly::FunctionScheduler* const progressScheduler_;

  // Execution connectors installed on each QueryCtx.
  facebook::velox::connector::ConnectorRegistry::Registry& connectorRegistry_;

  // Catalog metadata used by ConnectorContext. registerSystemCatalog() adds
  // to it.
  facebook::axiom::connector::ConnectorMetadataRegistry::Registry&
      metadataRegistry_;
};

} // namespace axiom::sql
