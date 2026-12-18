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

#include "axiom/cli/PrestoSqlQueryRunner.h"
#include <fmt/ranges.h>
#include <folly/CancellationToken.h>
#include <folly/OperationCancelled.h>
#include <folly/container/F14Map.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Cleanup.h>
#include <folly/coro/Coroutine.h>
#include <folly/coro/Invoke.h>
#include <folly/coro/ScopeExit.h>
#include <folly/coro/Task.h>
#include <folly/coro/WithCancellation.h>
#include <algorithm>
#include <cmath>
#include <functional>
#include <memory>
#include <optional>
#include <unordered_set>
#include <vector>
#include "velox/common/base/VeloxException.h"
#include "velox/common/process/ProcessBase.h"

#include "axiom/application/Explain.h"
#include "axiom/application/QueryIdGenerator.h"
#include "axiom/application/SessionProperties.h"
#include "axiom/cli/common/ComponentMetrics.h"
#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/SchemaResolver.h"
#include "axiom/connectors/system/SystemConnector.h"
#include "axiom/connectors/system/SystemConnectorMetadata.h"
#include "axiom/functions/prestosql/PrestoFunctions.h"
#include "axiom/graphviz/DerivedTableDotPrinter.h"
#include "axiom/graphviz/MultiFragmentPlanDotPrinter.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/ConstantExprEvaluator.h"
#include "axiom/optimizer/Optimize.h"
#include "axiom/optimizer/OptimizerOptions.h"
#include "axiom/optimizer/v1/DerivedTable.h"
#include "axiom/optimizer/v1/DerivedTablePrinter.h"
#include "axiom/optimizer/v1/ExplainIo.h"
#include "axiom/optimizer/v1/Optimization.h"
#include "axiom/optimizer/v1/Plan.h"
#include "axiom/optimizer/v1/RelationOp.h"
#include "axiom/optimizer/v1/RelationOpPrinter.h"
#include "axiom/optimizer/v1/VeloxHistory.h"
#include "axiom/runner/ProgressReporter.h"
#include "axiom/sql/presto/PrestoParser.h"
#include "axiom/sql/presto/PrestoSqlError.h"
#include "axiom/sql/presto/ShowStatsBuilder.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/time/Timer.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/core/QueryConfig.h"
#include "velox/core/QueryConfigProvider.h"
#include "velox/exec/tests/utils/LocalExchangeSource.h"
#include "velox/expression/Expr.h"
#include "velox/functions/axiom/Register.h"
#include "velox/functions/prestosql/PrestoConfigProvider.h"
#include "velox/functions/prestosql/PrestoQueryConfig.h"
#include "velox/functions/prestosql/types/PrestoTypes.h"
#include "velox/serializers/CompactRowSerializer.h"
#include "velox/serializers/PrestoSerializer.h"
#include "velox/type/tz/TimeZoneMap.h"

namespace velox = facebook::velox;
using namespace facebook::axiom;

namespace {

// Times a phase: writes wall-clock micros to 'wallMicros' and records wall and
// CPU durations into 'writer' under 'wallKey' and 'cpuKey'.
class PhaseTimer {
 public:
  PhaseTimer(
      uint64_t& wallMicros,
      std::shared_ptr<velox::BaseRuntimeStatWriter> writer,
      std::string_view wallKey,
      std::string_view cpuKey)
      : writer_(std::move(writer)),
        wallKey_(wallKey),
        cpuKey_(cpuKey),
        wallMicros_(wallMicros),
        cpuStartNanos_(velox::process::threadCpuNanos()),
        timer_(std::in_place, &wallMicros) {
    // The destructor records unconditionally and cannot throw, so a provider
    // that yields nothing fails here instead.
    VELOX_CHECK_NOT_NULL(writer_, "PhaseTimer requires a writer");
  }

  ~PhaseTimer() {
    // Destroy the wall timer first so wallMicros_ is finalized before we
    // read it below.
    timer_.reset();
    const auto cpuNanos = velox::process::threadCpuNanos() - cpuStartNanos_;
    writer_->addTiming(wallKey_, std::chrono::microseconds(wallMicros_));
    writer_->addTiming(cpuKey_, std::chrono::nanoseconds(cpuNanos));
  }

  PhaseTimer(const PhaseTimer&) = delete;
  PhaseTimer& operator=(const PhaseTimer&) = delete;
  PhaseTimer(PhaseTimer&&) = delete;
  PhaseTimer& operator=(PhaseTimer&&) = delete;

 private:
  const std::shared_ptr<velox::BaseRuntimeStatWriter> writer_;
  const std::string_view wallKey_;
  const std::string_view cpuKey_;
  uint64_t& wallMicros_;
  const uint64_t cpuStartNanos_;
  std::optional<velox::MicrosecondTimer> timer_;
};

// Returns the system's local IANA timezone name. Checks TZ environment variable
// first, then reads /etc/localtime symlink, falls back to "UTC".
std::string getLocalTimezone() {
  // Check TZ environment variable first.
  if (const char* tz = std::getenv("TZ"); tz != nullptr && tz[0] != '\0') {
    // TZ may be a POSIX spec (e.g. "EST5EDT") or an IANA name. Validate it.
    if (velox::tz::locateZone(tz, false) != nullptr) {
      return tz;
    }
  }

  // Read /etc/localtime symlink (e.g. /usr/share/zoneinfo/America/Los_Angeles).
  std::array<char, 256> buf{};
  auto len = readlink("/etc/localtime", buf.data(), buf.size() - 1);
  if (len > 0) {
    std::string_view target(buf.data(), len);
    const std::string_view kZoneInfo = "zoneinfo/";
    auto pos = target.rfind(kZoneInfo);
    if (pos != std::string_view::npos) {
      auto name = target.substr(pos + kZoneInfo.size());
      if (velox::tz::locateZone(name, false) != nullptr) {
        return std::string(name);
      }
    }
  }

  return "UTC";
}

// Owns the optimizer QueryGraphContext for its lifetime and installs it as the
// thread-local queryCtx(), clearing it on destruction.
class OptimizerContext {
 public:
  OptimizerContext(
      velox::memory::MemoryPool* pool,
      const optimizer::OptimizerSession& session)
      : allocator_(std::make_unique<velox::HashStringAllocator>(pool)),
        context_(
            std::make_unique<optimizer::QueryGraphContext>(
                *allocator_,
                session.options().maxPlanObjects,
                session.functionRegistry())) {
    optimizer::queryCtx() = context_.get();
  }

  ~OptimizerContext() {
    optimizer::queryCtx() = nullptr;
  }

  OptimizerContext(const OptimizerContext&) = delete;
  OptimizerContext& operator=(const OptimizerContext&) = delete;

 private:
  std::unique_ptr<velox::HashStringAllocator> allocator_;
  std::unique_ptr<optimizer::QueryGraphContext> context_;
};

// Returns 'schemaResolver' if non-null, else a default resolver over the
// query's connector context.
std::shared_ptr<connector::SchemaResolver> orDefaultSchemaResolver(
    std::shared_ptr<connector::SchemaResolver> schemaResolver,
    const connector::ConnectorContextPtr& context) {
  if (schemaResolver != nullptr) {
    return schemaResolver;
  }
  return std::make_shared<connector::SchemaResolver>(
      context->metadataRegistry());
}

// Returns the destination table for an EXPLAIN (TYPE IO) over an INSERT or
// CTAS, or nullopt for a plain SELECT.
std::optional<CatalogSchemaTableName> explainIoOutputTable(
    const axiom::sql::presto::SqlStatement& statement,
    const logical_plan::LogicalPlanNode& plan) {
  if (statement.isCreateTableAsSelect()) {
    const auto* ctas =
        statement.as<axiom::sql::presto::CreateTableAsSelectStatement>();
    return CatalogSchemaTableName{ctas->connectorId(), ctas->tableName()};
  }

  if (statement.isInsert()) {
    const auto* writeNode = plan.as<logical_plan::TableWriteNode>();
    return CatalogSchemaTableName{
        writeNode->connectorId(), writeNode->tableName()};
  }

  return std::nullopt;
}

} // namespace

namespace axiom::sql {

PrestoSqlQueryRunner::SqlResultChunk::SqlResultChunk(std::string message)
    : message{std::move(message)} {}

PrestoSqlQueryRunner::SqlResultChunk::SqlResultChunk(velox::RowVectorPtr batch)
    : batch{std::move(batch)} {
  VELOX_CHECK_NOT_NULL(this->batch);
  batchType = this->batch->rowType();
}

PrestoSqlQueryRunner::SqlResultChunk::SqlResultChunk(
    velox::RowTypePtr batchType)
    : batchType{std::move(batchType)} {
  VELOX_CHECK_NOT_NULL(this->batchType);
}

PrestoSqlQueryRunner::SqlResult::SqlResult(std::string message)
    : message{std::move(message)} {}

PrestoSqlQueryRunner::SqlResult::SqlResult(
    std::vector<velox::RowVectorPtr> results)
    : results{std::move(results)} {
  VELOX_CHECK_GT(this->results.size(), 0);
  VELOX_CHECK_NOT_NULL(this->results.front());
  resultType = this->results.front()->rowType();
}

PrestoSqlQueryRunner::SqlResult::SqlResult(velox::RowTypePtr resultType)
    : resultType{std::move(resultType)} {
  VELOX_CHECK_NOT_NULL(this->resultType);
}

namespace {

// Adapts SessionConfig to the SessionPropertiesProvider interface for the
// system connector's metadata.session_properties table.
class SessionConfigPropertiesProvider
    : public connector::system::SessionPropertiesProvider {
 public:
  explicit SessionConfigPropertiesProvider(
      std::shared_ptr<const SessionConfig> sessionConfig)
      : sessionConfig_(std::move(sessionConfig)) {}

  std::vector<connector::system::SessionPropertyInfo> getSessionProperties()
      const override {
    using velox::config::ConfigPropertyTypeName;

    auto entries = sessionConfig_->all();
    std::vector<connector::system::SessionPropertyInfo> result;
    result.reserve(entries.size());
    for (const auto& entry : entries) {
      result.push_back({
          entry.prefix,
          entry.property.name,
          std::string(ConfigPropertyTypeName::toName(entry.property.type)),
          entry.property.defaultValue.value_or(""),
          entry.currentValue.value_or(""),
          entry.property.description,
      });
    }
    return result;
  }

 private:
  const std::shared_ptr<const SessionConfig> sessionConfig_;
};

} // namespace

PrestoSqlQueryRunner::PrestoSqlQueryRunner(
    std::string user,
    velox::connector::ConnectorRegistry::Registry& connectorRegistry,
    connector::ConnectorMetadataRegistry::Registry& metadataRegistry,
    std::shared_ptr<const presto::VectorIndexCodecTrainer>
        vectorIndexCodecTrainer,
    folly::FunctionScheduler* progressScheduler,
    bool useOptimizerV2)
    : executor_{std::make_shared<folly::CPUThreadPoolExecutor>(
          folly::available_concurrency() * 2)},
      user_{std::move(user)},
      useOptimizerV2_{useOptimizerV2},
      vectorIndexCodecTrainer_{std::move(vectorIndexCodecTrainer)},
      progressScheduler_{progressScheduler},
      connectorRegistry_{connectorRegistry},
      metadataRegistry_{metadataRegistry} {
  VELOX_USER_CHECK(
      !user_.empty(), "PrestoSqlQueryRunner user must be non-empty");
}

void PrestoSqlQueryRunner::initialize(
    const std::function<std::pair<std::string, std::string>()>&
        initializeConnectors,
    PermissionCheck permissionCheck,
    LogicalPlanCheck logicalPlanCheck,
    std::function<std::string()> queryIdGenerator) {
  // registerSystemCatalog() reports the session this creates, so a second
  // call would leave it reporting a replaced one.
  VELOX_CHECK_NULL(
      sessionConfig_,
      "PrestoSqlQueryRunner::initialize() must be called only once");

  static folly::once_flag kInitialized;

  folly::call_once(kInitialized, []() {
    functions::prestosql::PrestoFunctions::registerVeloxFunctions();
    velox::functions::axiom::registerFunctions("axiom_");

    velox::filesystems::registerLocalFileSystem();

    velox::exec::ExchangeSource::registerFactory(
        velox::exec::test::createLocalExchangeSource);
    if (!velox::isRegisteredVectorSerde()) {
      velox::serializer::presto::PrestoVectorSerde::registerVectorSerde();
    }
    velox::serializer::presto::PrestoVectorSerde::tryRegisterNamedVectorSerde();
    velox::serializer::CompactRowVectorSerde::tryRegisterNamedVectorSerde();
  });

  static std::atomic<int32_t> kCounter{0};

  rootPool_ = velox::memory::memoryManager()->addRootPool(
      fmt::format("axiom_sql{}", kCounter++));
  optimizerPool_ = rootPool_->addLeafChild("optimizer");
  executorPool_ = rootPool_->addLeafChild("executor");
  auto functionRegistry = functions::prestosql::PrestoFunctions::makeRegistry();
  functionRegistry->registerInternalPrefix("axiom_");
  functionRegistry_ = std::move(functionRegistry);
  vectorIndexFormats_ =
      functions::prestosql::PrestoFunctions::makeVectorIndexFormats();

  auto [defaultConnectorId, defaultSchema] = initializeConnectors();
  defaultConnectorId_ = std::move(defaultConnectorId);
  defaultSchema_ = std::move(defaultSchema);

  permissionCheck_ = std::move(permissionCheck);
  logicalPlanCheck_ = std::move(logicalPlanCheck);

  if (queryIdGenerator) {
    queryIdGenerator_ = std::move(queryIdGenerator);
  } else {
    auto generator = std::make_shared<application::QueryIdGenerator>();
    queryIdGenerator_ = [generator]() {
      return generator->createNextQueryId();
    };
  }

  configRegistry_ = std::make_shared<facebook::axiom::ConfigRegistry>();
  configRegistry_->add(
      kOptimizerPrefix,
      std::make_shared<facebook::axiom::optimizer::OptimizerOptions>());
  configRegistry_->add(
      kParserPrefix, std::make_shared<presto::ParserOptions>());
  const auto& prestoQueryConfig =
      functions::prestosql::PrestoFunctions::veloxQueryConfig();
  std::unordered_set<std::string> fixedProperties;
  for (const auto& [name, _] : prestoQueryConfig) {
    fixedProperties.insert(name);
  }
  // Defaults, not overrides, so that RESET SESSION restores them.
  auto executionDefaults = prestoQueryConfig;
  executionDefaults[velox::core::QueryConfig::kSessionTimezone] =
      getLocalTimezone();
  executionDefaults[velox::core::QueryConfig::kAdjustTimestampToTimezone] =
      "true";
  configRegistry_->add(
      kExecutionPrefix,
      std::make_shared<velox::core::QueryConfigProvider>(
          std::move(executionDefaults), std::move(fixedProperties)));
  configRegistry_->add(
      velox::functions::prestosql::PrestoQueryConfig::kPrefix,
      std::make_shared<
          facebook::velox::functions::prestosql::PrestoConfigProvider>());

  application::SessionProperties::addConnectorProviders(
      *configRegistry_, connectorRegistry_, metadataRegistry_);

  sessionConfig_ =
      std::make_shared<facebook::axiom::SessionConfig>(configRegistry_);
  sessionConfig_->set(
      velox::functions::prestosql::PrestoQueryConfig::kPrefix,
      velox::functions::prestosql::PrestoQueryConfig::kArrayAggIgnoreNulls,
      "true");
}

void PrestoSqlQueryRunner::registerSystemCatalog() {
  VELOX_CHECK_NOT_NULL(
      sessionConfig_,
      "PrestoSqlQueryRunner::initialize() must be called before "
      "registerSystemCatalog()");
  VELOX_USER_CHECK_NULL(
      metadataRegistry_.find(kSystemCatalog),
      "The registries already hold a catalog named {}",
      kSystemCatalog);
  VELOX_USER_CHECK_NULL(
      connectorRegistry_.find(kSystemCatalog),
      "The registries already hold an execution connector for catalog {}",
      kSystemCatalog);

  // The CLI speaks Presto SQL, so information_schema spells types the way
  // Presto does.
  auto connector = std::make_shared<connector::system::SystemConnector>(
      kSystemCatalog,
      metadataRegistry_,
      /*queryInfoProvider=*/nullptr,
      std::make_shared<SessionConfigPropertiesProvider>(sessionConfig_),
      velox::PrestoTypes::displayName);
  connectorRegistry_.insert(kSystemCatalog, connector);
  metadataRegistry_.insert(
      kSystemCatalog,
      std::make_shared<connector::system::SystemConnectorMetadata>(
          connector.get()));
}

namespace {

// Fires the start callback if set, swallowing exceptions.
void onStart(
    const sql::PrestoSqlQueryRunner::RunOptions& options,
    sql::QueryCompletionInfo& completionInfo) {
  if (options.onStart) {
    velox::MicrosecondTimer t(&completionInfo.timing.onStart);
    try {
      options.onStart(completionInfo.startInfo);
    } catch (const std::exception& ex) {
      LOG(WARNING) << "Start callback failed: " << ex.what();
    }
  }
}

// Fires the completion callback if set, swallowing exceptions.
void onComplete(
    const sql::PrestoSqlQueryRunner::RunOptions& options,
    const sql::QueryCompletionInfo& completionInfo) {
  if (options.onComplete) {
    try {
      options.onComplete(completionInfo);
    } catch (const std::exception& ex) {
      LOG(WARNING) << "Completion callback failed: " << ex.what();
    } catch (...) {
      LOG(WARNING)
          << "Completion callback failed with a non-standard exception";
    }
  }
}

} // namespace

folly::coro::Task<connector::TablePtr> PrestoSqlQueryRunner::co_createTable(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::CreateTableStatement& statement,
    bool explain) {
  auto metadata = context->metadataRegistry().get(statement.connectorId());

  auto session = makeConnectorSession(context, statement.connectorId());
  if (explain) {
    co_return co_await metadata->co_createTable(
        session,
        statement.tableName(),
        statement.definition(
            optimizer::ConstantExprEvaluator::evaluateProperties),
        statement.ifNotExists(),
        /*explain=*/true);
  }
  auto table = co_await metadata->co_createEmptyTable(
      session,
      statement.tableName(),
      statement.definition(
          optimizer::ConstantExprEvaluator::evaluateProperties),
      statement.ifNotExists());
  VELOX_CHECK(table != nullptr || statement.ifNotExists());
  co_return table;
}

folly::coro::Task<connector::TablePtr> PrestoSqlQueryRunner::co_createTable(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::CreateTableAsSelectStatement& statement,
    bool explain) {
  auto metadata = context->metadataRegistry().get(statement.connectorId());

  auto table = co_await metadata->co_createTable(
      makeConnectorSession(context, statement.connectorId()),
      statement.tableName(),
      statement.definition(
          optimizer::ConstantExprEvaluator::evaluateProperties),
      /*ifNotExists=*/false,
      explain);
  VELOX_CHECK_NOT_NULL(table);
  co_return table;
}

folly::coro::Task<std::string> PrestoSqlQueryRunner::co_addVectorIndex(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::AddVectorIndexStatement& statement,
    bool explain) {
  auto metadata = context->metadataRegistry().get(statement.connectorId());
  const auto& name = statement.index().name;
  const std::optional<bool> added = co_await metadata->co_addVectorIndex(
      makeConnectorSession(context, statement.connectorId()),
      statement.tableName(),
      statement.index().definition(
          optimizer::ConstantExprEvaluator::evaluateProperties),
      statement.ifTableExists(),
      statement.ifNotExists(),
      explain);
  if (!added.has_value()) {
    co_return fmt::format(
        "Table does not exist: {}.{}",
        statement.connectorId(),
        statement.tableName());
  }
  if (!added.value()) {
    co_return fmt::format(
        "Vector index '{}' already exists in {} (no-op)",
        name,
        statement.tableName());
  }
  co_return fmt::format(
      "Added vector index '{}' to {}", name, statement.tableName());
}

std::string PrestoSqlQueryRunner::dropVectorIndex(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::DropVectorIndexStatement& statement,
    bool explain) {
  auto metadata = context->metadataRegistry().get(statement.connectorId());
  const std::optional<bool> dropped = metadata->dropVectorIndex(
      makeConnectorSession(context, statement.connectorId()),
      statement.tableName(),
      statement.name(),
      statement.ifTableExists(),
      statement.ifExists(),
      explain);
  if (!dropped.has_value()) {
    return fmt::format(
        "Table does not exist: {}.{}",
        statement.connectorId(),
        statement.tableName());
  }
  if (!dropped.value()) {
    return fmt::format(
        "Vector index '{}' does not exist in {} (no-op)",
        statement.name(),
        statement.tableName());
  }
  return fmt::format(
      "Dropped vector index '{}' from {}",
      statement.name(),
      statement.tableName());
}

std::string PrestoSqlQueryRunner::dropTable(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::DropTableStatement& statement) {
  auto metadata = context->metadataRegistry().get(statement.connectorId());

  const auto& tableName = statement.tableName();

  const bool dropped = metadata->dropTable(
      makeConnectorSession(context, statement.connectorId()),
      statement.tableName(),
      statement.ifExists(),
      /*explain=*/false);

  if (dropped) {
    return fmt::format("Dropped table: {}", tableName);
  } else {
    return fmt::format("Table doesn't exist: {}", tableName);
  }
}

folly::coro::Task<std::string> PrestoSqlQueryRunner::co_call(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::CallStatement& statement) {
  // Fold each bound argument expression to a value.
  std::vector<velox::Variant> boundArguments;
  boundArguments.reserve(statement.arguments().size());
  for (const auto& argument : statement.arguments()) {
    boundArguments.push_back(
        optimizer::ConstantExprEvaluator::evaluateConstantExpr(*argument));
  }

  // Procedure implementations may retain references to their call arguments in
  // a lazy coroutine, so procedure, session, and boundArguments must all
  // outlive the awaited task; hold them in named locals rather than awaiting a
  // temporary.
  auto procedure = statement.procedure();
  auto session = makeConnectorSession(context, statement.connectorId());
  auto task = procedure->execute(session, boundArguments);
  co_await std::move(task);
  co_return "CALL";
}

folly::coro::Task<std::string> PrestoSqlQueryRunner::co_addColumn(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::AddColumnStatement& statement,
    bool explain) {
  auto metadata = context->metadataRegistry().get(statement.connectorId());

  auto result = co_await metadata->co_addColumn(
      makeConnectorSession(context, statement.connectorId()),
      statement.tableName(),
      statement.column().definition(
          optimizer::ConstantExprEvaluator::evaluateProperties),
      statement.ifTableExists(),
      statement.ifNotExists(),
      explain);

  if (!result.has_value()) {
    co_return fmt::format(
        "Table does not exist: {}.{}",
        statement.connectorId(),
        statement.tableName());
  }
  if (!result.value()) {
    co_return fmt::format(
        "Column '{}' already exists in {} (no-op)",
        statement.column().name,
        statement.tableName());
  }
  co_return fmt::format(
      "Added column '{}' to {}",
      statement.column().name,
      statement.tableName());
}

std::string PrestoSqlQueryRunner::createSchema(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::CreateSchemaStatement& statement) {
  auto metadata = context->metadataRegistry().get(statement.connectorId());

  auto properties = optimizer::ConstantExprEvaluator::evaluateProperties(
      statement.properties());

  metadata->createSchema(
      makeConnectorSession(context, statement.connectorId()),
      statement.schemaName(),
      statement.ifNotExists(),
      properties);
  return fmt::format("Created schema: {}", statement.schemaName());
}

std::string PrestoSqlQueryRunner::dropSchema(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::DropSchemaStatement& statement) {
  auto metadata = context->metadataRegistry().get(statement.connectorId());
  metadata->dropSchema(
      makeConnectorSession(context, statement.connectorId()),
      statement.schemaName(),
      statement.ifExists());
  return fmt::format("Dropped schema: {}", statement.schemaName());
}

std::string messageTemplateOf(const std::exception& e) {
  if (const auto* veloxError = dynamic_cast<const velox::VeloxException*>(&e)) {
    // An empty template means no explicit format string (e.g. messageless
    // VELOX_CHECK); key it by the failing expression so these still group.
    if (veloxError->messageTemplate().empty()) {
      const auto& expression = veloxError->failingExpression();
      return expression.empty() ? ""
                                : fmt::format("Check failed: {}", expression);
    }
    return std::string(veloxError->messageTemplate());
  }
  if (const auto* prestoError =
          dynamic_cast<const presto::PrestoSqlError*>(&e)) {
    return std::string(prestoError->messageTemplate());
  }
  return "";
}

namespace {

// Finalizes query telemetry for successful, cancelled, and failed executions.
class QueryFinalizer {
 public:
  QueryFinalizer(
      PrestoSqlQueryRunner::RunOptions options,
      QueryCompletionInfo completionInfo)
      : options_{std::move(options)},
        completionInfo_{std::move(completionInfo)} {}

  QueryFinalizer(const QueryFinalizer&) = delete;
  QueryFinalizer& operator=(const QueryFinalizer&) = delete;
  QueryFinalizer(QueryFinalizer&&) = default;
  QueryFinalizer& operator=(QueryFinalizer&&) = delete;
  ~QueryFinalizer() = default;

  PrestoSqlQueryRunner::RunOptions& options() {
    return options_;
  }

  QueryCompletionInfo& completionInfo() {
    return completionInfo_;
  }

  // Adds rows delivered to the consumer.
  void addOutputRows(int64_t numRows) {
    numOutputRows_ += numRows;
  }

  // Records the output row count and completes a successful query.
  void succeed() {
    finalize(numOutputRows_);
  }

  // Marks an unfinished query as cancelled and completes its telemetry.
  void cancel() {
    if (finalized_) {
      return;
    }
    completionInfo_.cancelled = true;
    finalize(numOutputRows_);
  }

  // Records a Velox failure and completes the query telemetry.
  void fail(const velox::VeloxException& error) {
    completionInfo_.errorInfo = ErrorInfo{
        .message = error.what(),
        .messageTemplate = messageTemplateOf(error),
        .errorCode = error.errorCode(),
        .errorSource = error.errorSource(),
        .file = error.file() != nullptr ? error.file() : "",
        .line = error.line()};
    finalize(numOutputRows_);
  }

  // Records a Presto SQL failure and completes the query telemetry.
  void fail(const presto::PrestoSqlError& error) {
    const auto classification = presto::classify(error.kind());
    completionInfo_.errorInfo = ErrorInfo{
        .message = error.what(),
        .messageTemplate = messageTemplateOf(error),
        .errorCode = std::string(classification.errorCode),
        .errorSource = std::string(classification.errorSource),
        .file = std::string(error.sourceFile()),
        .line = error.sourceLine()};
    finalize(numOutputRows_);
  }

  // Records a failure without a structured error code or source.
  void fail(const std::exception& error) {
    completionInfo_.errorInfo = ErrorInfo{
        .message = error.what(), .messageTemplate = messageTemplateOf(error)};
    finalize(numOutputRows_);
  }

  // Records a failure that carries no std::exception message.
  void fail() {
    completionInfo_.errorInfo = ErrorInfo{.message = "Non-standard exception"};
    finalize(numOutputRows_);
  }

 private:
  // Captures end-to-end timing and fires the completion callback.
  void finalize(int64_t numOutputRows) {
    finalized_ = true;
    completionInfo_.numOutputRows = numOutputRows;
    completionInfo_.endTime = std::chrono::system_clock::now();
    completionInfo_.timing.total =
        std::chrono::duration_cast<std::chrono::microseconds>(
            completionInfo_.endTime - completionInfo_.startInfo.createTime)
            .count();
    onComplete(options_, completionInfo_);
  }

  // Owns lifecycle callbacks through asynchronous cleanup.
  PrestoSqlQueryRunner::RunOptions options_;

  // Accumulates metadata reported to the completion callback.
  QueryCompletionInfo completionInfo_;

  // Counts rows yielded before the query reaches a terminal outcome.
  int64_t numOutputRows_{0};

  // Prevents early-stop cleanup from reporting a second outcome.
  bool finalized_{false};
};

// Returns the plan SHOW SESSION runs: the session properties as literal rows,
// filtered by the statement's LIKE pattern.
logical_plan::LogicalPlanNodePtr showSessionPlan(
    const SessionConfig& sessionConfig,
    const std::string& defaultConnectorId,
    const presto::ShowSessionStatement& statement) {
  using facebook::velox::config::ConfigPropertyTypeName;

  // Collect and sort entries by qualified name.
  auto entries = sessionConfig.all();
  std::sort(
      entries.begin(), entries.end(), [](const auto& lhs, const auto& rhs) {
        return std::tie(lhs.prefix, lhs.property.name) <
            std::tie(rhs.prefix, rhs.property.name);
      });

  std::vector<velox::Variant> data;
  data.reserve(entries.size());
  for (const auto& entry : entries) {
    auto qualifiedName = entry.prefix + "." + entry.property.name;
    data.emplace_back(
        velox::Variant::row({
            qualifiedName,
            entry.currentValue.value_or(""),
            entry.property.defaultValue.value_or(""),
            std::string(ConfigPropertyTypeName::toName(entry.property.type)),
            entry.property.description,
        }));
  }

  namespace lp = facebook::axiom::logical_plan;

  lp::PlanBuilder::Context context(defaultConnectorId);
  lp::PlanBuilder builder(context);
  builder.values(
      ROW({"Name", "Value", "Default", "Type", "Description"},
          velox::VARCHAR()),
      std::move(data));

  if (statement.likePattern().has_value()) {
    builder.filter(
        lp::Call(
            "like", lp::Col("Name"), lp::Lit(statement.likePattern().value())));
  }

  return builder.build();
}

folly::coro::Task<PrestoSqlQueryRunner::SqlResult> materializeResult(
    folly::coro::CleanableAsyncGenerator<PrestoSqlQueryRunner::SqlResultChunk>
        resultGenerator) {
  auto&& [generator] = co_await folly::coro::co_scope_exit(
      folly::coro::co_cleanup, std::move(resultGenerator));
  std::optional<std::string> message;
  std::vector<velox::RowVectorPtr> results;
  velox::RowTypePtr emptyResultType;

  while (auto chunk = co_await generator.next()) {
    if (chunk->message.has_value()) {
      message = std::move(*chunk->message);
    } else if (chunk->batch != nullptr) {
      results.push_back(std::move(chunk->batch));
    } else {
      emptyResultType = std::move(chunk->batchType);
    }
  }

  if (message.has_value()) {
    co_return PrestoSqlQueryRunner::SqlResult{std::move(*message)};
  }
  if (!results.empty()) {
    co_return PrestoSqlQueryRunner::SqlResult{std::move(results)};
  }
  co_return PrestoSqlQueryRunner::SqlResult{std::move(emptyResultType)};
}

} // namespace

PrestoSqlQueryRunner::SqlResult PrestoSqlQueryRunner::run(
    std::string_view sql,
    const RunOptions& options) {
  // Compose the caller's cancellation token onto the drain so tripping it stops
  // the query (surfacing QueryCancelledError). A default token never cancels.
  return folly::coro::blockingWait(
      folly::coro::co_withCancellation(
          options.cancellationToken,
          folly::coro::co_invoke([&]() -> folly::coro::Task<SqlResult> {
            co_return co_await materializeResult(
                co_run(std::string(sql), options));
          })));
}

folly::coro::CleanableAsyncGenerator<PrestoSqlQueryRunner::SqlResultChunk>
PrestoSqlQueryRunner::co_run(std::string sql, RunOptions options) {
  auto initialRunOptions = std::move(options);
  initialRunOptions.queryId =
      initialRunOptions.queryId.value_or(queryIdGenerator_());
  VELOX_CHECK_NULL(
      initialRunOptions.tokenProvider,
      "run() must not get a token provider: the permission check provides it");
  if (initialRunOptions.callerCredentials != nullptr) {
    VELOX_CHECK_NOT_NULL(
        permissionCheck_,
        "run() must not get caller credentials without a permission check");
  }
  const auto context =
      makeConnectorContext(*initialRunOptions.queryId, initialRunOptions);
  const auto queryCtx = newQuery(initialRunOptions);
  const auto& catalog =
      initialRunOptions.defaultConnectorId.value_or(defaultConnectorId_);
  const auto& schema = initialRunOptions.defaultSchema.value_or(defaultSchema_);

  QueryCompletionInfo initialCompletionInfo{
      .startInfo = {
          *initialRunOptions.queryId,
          std::string(sql),
          std::chrono::system_clock::now(),
          std::string(catalog),
          std::string(schema),
          std::nullopt}};

  onStart(initialRunOptions, initialCompletionInfo);
  auto&& [finalizer] = co_await folly::coro::co_scope_exit(
      [](QueryFinalizer unfinishedQuery) -> folly::coro::Task<void> {
        unfinishedQuery.cancel();
        co_return;
      },
      QueryFinalizer{
          std::move(initialRunOptions), std::move(initialCompletionInfo)});
  auto& runOptions = finalizer.options();
  auto& completionInfo = finalizer.completionInfo();

  try {
    presto::SqlStatementPtr statement;
    {
      velox::MicrosecondTimer parseTimer(&completionInfo.timing.parse);
      statement = parseSingle(sql, runOptions, context, queryCtx);
    }
    completionInfo.startInfo.queryType = statement->kind();
    completionInfo.referencedTables = statement->referencedTables();
    auto cliWriter = runOptions.componentStatWriterProvider(
        facebook::axiom::ComponentMetrics::kCli);
    cliWriter->addTiming(
        facebook::axiom::ComponentMetrics::kParseWallNanos,
        std::chrono::microseconds(completionInfo.timing.parse));

    runOptions.tokenProvider = checkPermission(
        runOptions,
        completionInfo,
        statement->views(),
        statement->referencedTables());
    if (runOptions.tokenProvider != nullptr) {
      queryCtx->setTokenProvider(runOptions.tokenProvider);
    }
    cliWriter->addTiming(
        facebook::axiom::ComponentMetrics::kPermissionCheckWallNanos,
        std::chrono::microseconds(completionInfo.timing.checkPermission));

    auto&& [generator] = co_await folly::coro::co_scope_exit(
        folly::coro::co_cleanup,
        co_runUnchecked(
            *statement,
            runOptions,
            context,
            queryCtx,
            completionInfo.timing,
            completionInfo.planString));
    while (auto chunk = co_await generator.next()) {
      if (chunk->batch != nullptr) {
        finalizer.addOutputRows(chunk->batch->size());
      }
      co_yield std::move(*chunk);
    }

    finalizer.succeed();
  } catch (const folly::OperationCancelled&) {
    // Cancellation from the awaiting scope's token (any async path -- the drain
    // or a CALL procedure) is a benign stop: record no errorInfo, mark it
    // cancelled so telemetry can tell it apart from an empty success, finalize,
    // and surface the dedicated type so the caller reports it distinctly.
    finalizer.cancel();
    throw QueryCancelledError{};
  } catch (const velox::VeloxException& e) {
    finalizer.fail(e);
    throw;
  } catch (const presto::PrestoSqlError& e) {
    finalizer.fail(e);
    throw;
  } catch (const std::exception& e) {
    finalizer.fail(e);
    throw;
  } catch (...) {
    finalizer.fail();
    throw;
  }
}

std::string PrestoSqlQueryRunner::toLogicalPlanDot(std::string_view sql) {
  const RunOptions options;
  const auto queryCtx = newQuery(options);
  const auto context = makeConnectorContext(queryCtx->queryId(), options);
  return application::Explain::logical(
      *toLogicalPlan(sql, options, context, queryCtx),
      ExplainOptions::Format::kGraphviz);
}

std::string PrestoSqlQueryRunner::toMultiFragmentPlanDot(
    std::string_view sql,
    int32_t numWorkers,
    int32_t numDrivers) {
  RunOptions options;
  options.numWorkers = numWorkers;
  options.numDrivers = numDrivers;
  auto queryCtx = newQuery(options);
  const auto context = makeConnectorContext(queryCtx->queryId(), options);
  const auto logicalPlan = toLogicalPlan(sql, options, context, queryCtx);
  auto planAndStats = optimize(logicalPlan, queryCtx, options, context);
  VELOX_CHECK_NOT_NULL(planAndStats.plan);

  std::ostringstream out;
  graphviz::MultiFragmentPlanDotPrinter::print(
      *planAndStats.plan, planAndStats.prediction, out);
  return out.str();
}

logical_plan::LogicalPlanNodePtr PrestoSqlQueryRunner::toLogicalPlan(
    std::string_view sql,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  auto statements = parseMultiple(sql, options, context, queryCtx);
  VELOX_CHECK_EQ(statements.size(), 1, "Expected a single SELECT statement.");

  auto statement = statements[0];
  if (statement->isExplain()) {
    statement = statement->as<presto::ExplainStatement>()->statement();
  }

  VELOX_CHECK(
      statement->isSelect(),
      "Expected SELECT or EXPLAIN SELECT statement, got: {}",
      statement->kindName());

  return statement->as<presto::SelectStatement>()->plan();
}

std::vector<std::string_view> PrestoSqlQueryRunner::splitStatements(
    std::string_view sql) {
  return presto::PrestoParser::splitStatements(sql).all();
}

std::vector<presto::SqlStatementPtr> PrestoSqlQueryRunner::parseMultiple(
    std::string_view sql,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  const std::string& defaultConnectorId =
      options.defaultConnectorId.value_or(defaultConnectorId_);
  const auto& defaultSchema = options.defaultSchema.value_or(defaultSchema_);

  auto connectorContext = context
      ? context
      : makeConnectorContext(
            options.queryId.value_or(queryIdGenerator_()), options);

  auto properties = sessionConfig_->effectiveValues(kParserPrefix);
  auto parserOptions = presto::ParserOptions::from(properties);
  logical_plan::ExprResolver::ConstantEvaluator constantEvaluator;
  if (queryCtx != nullptr) {
    constantEvaluator =
        logical_plan::ExprResolver::makeConstantEvaluator(queryCtx);
    if (logicalPlanCheck_) {
      constantEvaluator = logical_plan::ExprResolver::withPlanCheck(
          std::move(constantEvaluator), logicalPlanCheck_);
    }
  }
  auto parserSession = std::make_shared<presto::ParserSession>(
      std::move(connectorContext),
      std::make_shared<velox::NoopRuntimeStatWriter>(),
      std::move(properties),
      std::move(parserOptions),
      vectorIndexCodecTrainer_,
      /*tableFunctions=*/nullptr,
      std::move(constantEvaluator));
  auto prestoParser = std::make_unique<presto::PrestoParser>(
      defaultConnectorId, defaultSchema, std::move(parserSession));
  return prestoParser->parseMultiple(sql, /*enableTracing=*/false);
}

presto::SqlStatementPtr PrestoSqlQueryRunner::parseSingle(
    std::string_view sql,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  std::vector<presto::SqlStatementPtr> statements =
      parseMultiple(sql, options, context, queryCtx);
  VELOX_USER_CHECK_EQ(
      statements.size(),
      1,
      "Expected a single statement. "
      "If you want to run multiple statements, use parseMultiple().");
  return statements.front();
}

PrestoSqlQueryRunner::SqlResult PrestoSqlQueryRunner::runUnchecked(
    const presto::SqlStatement& sqlStatement,
    const RunOptions& options) {
  VELOX_CHECK_NULL(
      options.callerCredentials,
      "runUnchecked() must not get caller credentials: it skips the permission check");
  QueryTiming timing;
  std::string planString;
  auto runOptions = options;
  runOptions.queryId = runOptions.queryId.value_or(queryIdGenerator_());
  const auto context = makeConnectorContext(*runOptions.queryId, runOptions);
  const auto queryCtx = newQuery(runOptions);
  return folly::coro::blockingWait(
      folly::coro::co_invoke([&]() -> folly::coro::Task<SqlResult> {
        co_return co_await materializeResult(co_runUnchecked(
            sqlStatement, runOptions, context, queryCtx, timing, planString));
      }));
}

folly::coro::AsyncGenerator<PrestoSqlQueryRunner::SqlResultChunk>
PrestoSqlQueryRunner::co_runExplainStatement(
    const presto::ExplainStatement& explain,
    std::string_view queryId,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing) {
  const auto& statement = explain.statement();

  // TYPE GRAPH, which only the v1 optimizer has, is checked where it is
  // rendered.
  if (explain.type() != presto::ExplainStatement::Type::kGraph) {
    application::Explain::check(explain.options());
  }

  if (explain.type() == presto::ExplainStatement::Type::kValidate) {
    // An invalid query has already failed: parsing resolved it and the caller
    // checked permissions. Presto reports the outcome the same way for every
    // statement kind, and does not resolve a DDL target.
    auto result = velox::BaseVector::createFromVariants<velox::RowVector>(
        velox::ROW("result", velox::BOOLEAN()),
        {velox::Variant::row({velox::Variant(true)})},
        optimizerPool_.get());
    co_yield SqlResultChunk{std::move(result)};
    co_return;
  }

  logical_plan::LogicalPlanNodePtr logicalPlan;
  std::shared_ptr<connector::SchemaResolver> schemaResolver;
  const presto::CreateTableAsSelectStatement* ctas{nullptr};

  if (statement->isSelect()) {
    logicalPlan = statement->as<presto::SelectStatement>()->plan();
  } else if (statement->isInsert()) {
    logicalPlan = statement->as<presto::InsertStatement>()->plan();
  } else if (statement->isDelete()) {
    logicalPlan = statement->as<presto::DeleteStatement>()->plan();
  } else if (statement->isCreateTableAsSelect()) {
    ctas = statement->as<presto::CreateTableAsSelectStatement>();
    logicalPlan = ctas->plan();
  } else if (statement->isCreateTable()) {
    const auto* create = statement->as<presto::CreateTableStatement>();
    co_await co_createTable(context, *create, /*explain=*/true);
    co_yield SqlResultChunk{fmt::format(
        "CREATE TABLE {}{}.{}",
        create->ifNotExists() ? "IF NOT EXISTS " : "",
        create->connectorId(),
        create->tableName())};
    co_return;
  } else if (statement->isDropTable()) {
    const auto* drop = statement->as<presto::DropTableStatement>();
    if (!drop->ifExists()) {
      auto metadata = context->metadataRegistry().get(drop->connectorId());
      VELOX_USER_CHECK(
          metadata->findTableForWrite(
              context->sessionFor(drop->connectorId()), drop->tableName()),
          "Table does not exist: {}.{}",
          drop->connectorId(),
          drop->tableName());
    }
    co_yield SqlResultChunk{fmt::format(
        "DROP TABLE {}{}.{}",
        drop->ifExists() ? "IF EXISTS " : "",
        drop->connectorId(),
        drop->tableName())};
    co_return;
  } else if (statement->isAddVectorIndex()) {
    const auto* add = statement->as<presto::AddVectorIndexStatement>();
    co_await co_addVectorIndex(context, *add, /*explain=*/true);
    co_yield SqlResultChunk{fmt::format(
        "ALTER TABLE {}{}.{} ADD VECTOR INDEX {}{}",
        add->ifTableExists() ? "IF EXISTS " : "",
        add->connectorId(),
        add->tableName(),
        add->ifNotExists() ? "IF NOT EXISTS " : "",
        add->index().name)};
    co_return;
  } else if (statement->isDropVectorIndex()) {
    const auto* drop = statement->as<presto::DropVectorIndexStatement>();
    dropVectorIndex(context, *drop, /*explain=*/true);
    co_yield SqlResultChunk{fmt::format(
        "ALTER TABLE {}{}.{} DROP VECTOR INDEX {}{}",
        drop->ifTableExists() ? "IF EXISTS " : "",
        drop->connectorId(),
        drop->tableName(),
        drop->ifExists() ? "IF EXISTS " : "",
        drop->name())};
    co_return;
  } else if (statement->isAddColumn()) {
    const auto* add = statement->as<presto::AddColumnStatement>();
    co_await co_addColumn(context, *add, /*explain=*/true);
    co_yield SqlResultChunk{fmt::format(
        "ALTER TABLE {}{}.{} ADD COLUMN {}{} {}",
        add->ifTableExists() ? "IF EXISTS " : "",
        add->connectorId(),
        add->tableName(),
        add->ifNotExists() ? "IF NOT EXISTS " : "",
        add->column().name,
        add->column().type->toString())};
    co_return;
  } else if (statement->isShowSession()) {
    logicalPlan = showSessionPlan(
        *sessionConfig_,
        defaultConnectorId_,
        *statement->as<presto::ShowSessionStatement>());
  } else if (
      statement->isSetSession() || statement->isResetSession() ||
      statement->isUse()) {
    // These change the session and have no plan: echo the statement without
    // applying it, and without resolving the property or catalog it names.
    //
    // Each message is built before its co_yield. A temporary that a
    // conditional expression materializes in the yielded expression has to
    // outlive the suspension, and GCC does not keep it alive.
    if (statement->isSetSession()) {
      const auto* setSession = statement->as<presto::SetSessionStatement>();
      auto message = fmt::format(
          "SET SESSION {} = {}", setSession->name(), setSession->valueSql());
      co_yield SqlResultChunk{std::move(message)};
    } else if (statement->isResetSession()) {
      const auto* resetSession = statement->as<presto::ResetSessionStatement>();
      auto message = fmt::format("RESET SESSION {}", resetSession->name());
      co_yield SqlResultChunk{std::move(message)};
    } else {
      VELOX_CHECK_EQ(statement->kind(), presto::SqlStatementKind::kUse);
      const auto* use = statement->as<presto::UseStatement>();
      auto message = use->catalog().has_value()
          ? fmt::format("USE {}.{}", use->catalog().value(), use->schema())
          : fmt::format("USE {}", use->schema());
      co_yield SqlResultChunk{std::move(message)};
    }
    co_return;
  } else if (statement->isRefreshVectorIndex()) {
    VELOX_USER_CHECK(
        explain.type() != presto::ExplainStatement::Type::kIo,
        "EXPLAIN (TYPE IO) is not supported for REFRESH VECTOR INDEX");
    const auto* refresh = statement->as<presto::RefreshVectorIndexStatement>();
    // As for any statement, EXPLAIN ANALYZE runs the refresh, writing the
    // index.
    if (explain.isAnalyze()) {
      std::string text;
      co_await co_runRefreshVectorIndex(
          *refresh,
          queryId,
          options,
          context,
          queryCtx,
          timing,
          text,
          /*analyze=*/true,
          explain.options().verbose);
      co_yield SqlResultChunk{std::move(text)};
      co_return;
    }
    // The connector chooses the codec id when the write begins; EXPLAIN
    // begins no write, so it binds an arbitrary one.
    const std::vector<velox::Variant> placeholderValues{
        velox::Variant(int64_t{0})};
    const auto explainPlan = [&](const logical_plan::LogicalPlanNodePtr& plan) {
      return runExplain(
          plan,
          explain.options(),
          options,
          makeStatementContext(queryId, options, explain.queryKind()),
          queryCtx,
          timing,
          schemaResolver,
          placeholderValues);
    };
    const auto& plans = refresh->plans();
    co_yield SqlResultChunk{fmt::format(
        "Train plan:\n{}\nBuild plan:\n{}",
        explainPlan(plans.trainPlan),
        explainPlan(plans.buildPlan))};
    co_return;
  } else if (statement->isCall()) {
    // EXPLAIN must be side-effect-free: echo the resolved call without
    // invoking the procedure.
    const auto* call = statement->as<presto::CallStatement>();

    std::vector<std::string> arguments;
    arguments.reserve(call->arguments().size());
    for (const auto& argument : call->arguments()) {
      // TODO: render arguments as Presto SQL (add Expr::toSql); toString()
      // emits debug form (e.g. array_constructor(...)), not valid SQL.
      arguments.push_back(argument->toString());
    }

    co_yield SqlResultChunk{fmt::format(
        "CALL {}.{}({})",
        call->connectorId(),
        call->procedureName(),
        fmt::join(arguments, ", "))};
    co_return;
  } else {
    VELOX_NYI("Unsupported EXPLAIN query: {}", statement->kindName());
  }

  // EXPLAIN ANALYZE is the only EXPLAIN that runs the query. The others are
  // side-effect-free: they skip the check so they stay usable for diagnosing a
  // rejected query, and create the target table in explain mode.
  if (explain.isAnalyze()) {
    checkLogicalPlan(*logicalPlan);
  }

  if (ctas != nullptr) {
    schemaResolver = co_await co_createTargetTable(
        context, *ctas, /*explain=*/!explain.isAnalyze());
  }

  if (explain.type() == presto::ExplainStatement::Type::kIo) {
    co_yield SqlResultChunk{runExplainIo(
        *statement,
        logicalPlan,
        options,
        context,
        queryCtx,
        timing,
        schemaResolver)};
    co_return;
  }

  if (explain.isAnalyze()) {
    co_yield SqlResultChunk{co_await co_runExplainAnalyze(
        logicalPlan,
        options,
        context,
        queryCtx,
        timing,
        schemaResolver,
        /*placeholderValues=*/{},
        explain.options().verbose)};
    co_return;
  }
  co_yield SqlResultChunk{runExplain(
      logicalPlan,
      explain.options(),
      options,
      context,
      queryCtx,
      timing,
      schemaResolver)};
}

folly::coro::CleanableAsyncGenerator<PrestoSqlQueryRunner::SqlResultChunk>
PrestoSqlQueryRunner::co_runPlanStatement(
    const presto::SqlStatement& sqlStatement,
    std::string_view queryId,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::string& planString) {
  // Keep the plan in this coroutine frame because co_runLogicalPlan takes it
  // by const reference and pulls batches lazily.
  logical_plan::LogicalPlanNodePtr logicalPlan;
  std::shared_ptr<connector::SchemaResolver> schemaResolver;
  velox::RowTypePtr emptyResultType;
  const presto::CreateTableAsSelectStatement* ctas{nullptr};

  if (sqlStatement.isCreateTableAsSelect()) {
    ctas = sqlStatement.as<presto::CreateTableAsSelectStatement>();
    logicalPlan = ctas->plan();
  } else if (sqlStatement.isInsert()) {
    logicalPlan = sqlStatement.as<presto::InsertStatement>()->plan();
  } else if (sqlStatement.isDelete()) {
    logicalPlan = sqlStatement.as<presto::DeleteStatement>()->plan();
  } else if (sqlStatement.isSelect()) {
    logicalPlan = sqlStatement.as<presto::SelectStatement>()->plan();
    emptyResultType = logicalPlan->outputType();
  } else {
    VELOX_UNREACHABLE("Unexpected plan statement: {}", sqlStatement.kindName());
  }

  // Runs before the CTAS below creates its target table, so a rejected CTAS
  // leaves nothing behind.
  checkLogicalPlan(*logicalPlan);

  if (ctas != nullptr) {
    schemaResolver =
        co_await co_createTargetTable(context, *ctas, /*explain=*/false);
  }

  auto&& [generator] = co_await folly::coro::co_scope_exit(
      folly::coro::co_cleanup,
      co_runLogicalPlan(
          logicalPlan,
          options,
          context,
          queryCtx,
          timing,
          planString,
          schemaResolver,
          /*placeholderValues=*/{}));
  bool yieldedBatch{false};
  while (auto batch = co_await generator.next()) {
    yieldedBatch = true;
    co_yield SqlResultChunk{std::move(*batch)};
  }
  if (!yieldedBatch && emptyResultType != nullptr) {
    co_yield SqlResultChunk{std::move(emptyResultType)};
  }
}

folly::coro::Task<std::string>
PrestoSqlQueryRunner::co_runDataDefinitionStatement(
    const presto::SqlStatement& sqlStatement,
    const facebook::axiom::connector::ConnectorContextPtr& context) {
  if (sqlStatement.isCreateTable()) {
    const auto* create = sqlStatement.as<presto::CreateTableStatement>();
    auto table = co_await co_createTable(context, *create, /*explain=*/false);
    if (!table) {
      co_return fmt::format(
          "Table already exists: {}.{}",
          create->connectorId(),
          create->tableName());
    }
    co_return fmt::format("Created table: {}", create->tableName());
  }

  if (sqlStatement.isDropTable()) {
    const auto* drop = sqlStatement.as<presto::DropTableStatement>();
    co_return dropTable(context, *drop);
  }

  if (sqlStatement.isAddVectorIndex()) {
    co_return co_await co_addVectorIndex(
        context,
        *sqlStatement.as<presto::AddVectorIndexStatement>(),
        /*explain=*/false);
  }

  if (sqlStatement.isDropVectorIndex()) {
    co_return dropVectorIndex(
        context,
        *sqlStatement.as<presto::DropVectorIndexStatement>(),
        /*explain=*/false);
  }

  if (sqlStatement.isAddColumn()) {
    const auto* add = sqlStatement.as<presto::AddColumnStatement>();
    co_return co_await co_addColumn(context, *add, /*explain=*/false);
  }

  if (sqlStatement.isCreateSchema()) {
    const auto* create = sqlStatement.as<presto::CreateSchemaStatement>();
    co_return createSchema(context, *create);
  }

  if (sqlStatement.isDropSchema()) {
    const auto* drop = sqlStatement.as<presto::DropSchemaStatement>();
    co_return dropSchema(context, *drop);
  }

  VELOX_UNREACHABLE(
      "Unexpected data definition statement: {}", sqlStatement.kindName());
}

folly::coro::CleanableAsyncGenerator<PrestoSqlQueryRunner::SqlResultChunk>
PrestoSqlQueryRunner::co_runSessionStatement(
    const presto::SqlStatement& sqlStatement,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::string& planString) {
  if (sqlStatement.isShowSession()) {
    auto&& [generator] = co_await folly::coro::co_scope_exit(
        folly::coro::co_cleanup,
        co_showSession(
            *sqlStatement.as<presto::ShowSessionStatement>(),
            options,
            context,
            queryCtx,
            timing,
            planString));
    while (auto chunk = co_await generator.next()) {
      co_yield std::move(*chunk);
    }
    co_return;
  }

  if (sqlStatement.isSetSession()) {
    const auto* setSession = sqlStatement.as<presto::SetSessionStatement>();
    const auto& name = setSession->name();
    sessionConfig_->set(name, setSession->value());
    co_yield SqlResultChunk{
        fmt::format("Session '{}' set to '{}'", name, setSession->value())};
    co_return;
  }

  if (sqlStatement.isResetSession()) {
    const auto* resetSession = sqlStatement.as<presto::ResetSessionStatement>();
    const auto& name = resetSession->name();
    sessionConfig_->reset(name);
    co_yield SqlResultChunk{fmt::format("Session '{}' reset", name)};
    co_return;
  }

  if (sqlStatement.isUse()) {
    const auto* use = sqlStatement.as<presto::UseStatement>();
    const auto& connectorId = use->catalog().has_value()
        ? use->catalog().value()
        : defaultConnectorId_;
    VELOX_USER_CHECK(
        context->metadataRegistry().find(connectorId) != nullptr,
        "Catalog does not exist: {}",
        connectorId);
    defaultConnectorId_ = connectorId;
    defaultSchema_ = use->schema();
    co_yield SqlResultChunk{
        fmt::format("Using {}.{}", defaultConnectorId_, use->schema())};
    co_return;
  }

  VELOX_UNREACHABLE(
      "Unexpected session statement: {}", sqlStatement.kindName());
}

folly::coro::Task<velox::RowVectorPtr>
PrestoSqlQueryRunner::co_runRefreshVectorIndex(
    const presto::RefreshVectorIndexStatement& refresh,
    std::string_view queryId,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::string& planString,
    bool analyze,
    bool verbose) {
  auto metadata = context->metadataRegistry().get(refresh.connectorId());
  auto session = makeConnectorSession(context, refresh.connectorId());
  const auto& plans = refresh.plans();
  checkLogicalPlan(*plans.trainPlan);
  checkLogicalPlan(*plans.buildPlan);
  // Each plan runs as a query of its own, which ends, releasing its runner,
  // before the next starts. Each puts its plan's text in 'text', with stats if
  // 'analyze'.
  const auto runPlan = [&](const logical_plan::LogicalPlanNodePtr& plan,
                           std::string_view name,
                           int64_t codecId,
                           std::string& text) -> folly::coro::Task<void> {
    auto planOptions = options;
    planOptions.queryId = fmt::format("{}_{}", queryId, name);
    const auto planContext =
        makeStatementContext(queryId, planOptions, refresh.queryKind());
    const auto planQueryCtx = newQuery(planOptions);
    std::vector<velox::Variant> placeholderValues;
    placeholderValues.emplace_back(codecId);
    if (analyze) {
      text = co_await co_runExplainAnalyze(
          plan,
          planOptions,
          planContext,
          planQueryCtx,
          timing,
          /*schemaResolver=*/nullptr,
          std::move(placeholderValues),
          verbose);
      co_return;
    }
    auto&& [generator] = co_await folly::coro::co_scope_exit(
        folly::coro::co_cleanup,
        co_runLogicalPlan(
            plan,
            planOptions,
            planContext,
            planQueryCtx,
            timing,
            text,
            /*schemaResolver=*/nullptr,
            std::move(placeholderValues)));
    while (co_await generator.next()) {
    }
  };
  const auto handle =
      co_await metadata->co_beginVectorIndexWrite(session, refresh.index());
  std::string trainPlanString;
  std::string buildPlanString;
  folly::Try<int64_t> result = co_await folly::coro::co_awaitTry(
      folly::coro::co_invoke([&]() -> folly::coro::Task<int64_t> {
        co_await folly::coro::co_invoke(
            runPlan,
            plans.trainPlan,
            std::string_view{"train"},
            handle->codecId(),
            std::ref(trainPlanString));
        co_await folly::coro::co_invoke(
            runPlan,
            plans.buildPlan,
            std::string_view{"build"},
            handle->codecId(),
            std::ref(buildPlanString));
        co_return co_await metadata->co_finishVectorIndexWrite(session, handle);
      }));
  planString = fmt::format(
      "Train plan:\n{}\nBuild plan:\n{}", trainPlanString, buildPlanString);
  if (result.hasException()) {
    // Best-effort abort. The write's error is the one to report.
    const auto aborted = co_await folly::coro::co_awaitTry(
        metadata->co_abortVectorIndexWrite(session, handle));
    if (aborted.hasException()) {
      LOG(WARNING) << "Failed to abort a vector index write: "
                   << aborted.exception().what();
    }
    co_yield folly::coro::co_error(std::move(result.exception()));
  }

  co_return std::dynamic_pointer_cast<velox::RowVector>(
      velox::BaseVector::createFromVariants(
          velox::ROW("rows", velox::BIGINT()),
          {velox::Variant::row({velox::Variant(result.value())})},
          optimizerPool_.get()));
}

folly::coro::CleanableAsyncGenerator<PrestoSqlQueryRunner::SqlResultChunk>
PrestoSqlQueryRunner::co_runUnchecked(
    const presto::SqlStatement& sqlStatement,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::string& planString) {
  const std::string queryId = options.queryId.value_or(queryIdGenerator_());
  context->setQueryKind(sqlStatement.queryKind());
  if (options.tokenProvider != nullptr) {
    context->setTokenProvider(options.tokenProvider);
  }

  if (sqlStatement.isExplain()) {
    auto generator = co_runExplainStatement(
        *sqlStatement.as<presto::ExplainStatement>(),
        queryId,
        options,
        context,
        queryCtx,
        timing);
    while (auto chunk = co_await generator.next()) {
      co_yield std::move(*chunk);
    }
    co_return;
  }

  if (sqlStatement.isCreateTableAsSelect() || sqlStatement.isInsert() ||
      sqlStatement.isDelete()) {
    auto&& [generator] = co_await folly::coro::co_scope_exit(
        folly::coro::co_cleanup,
        co_runPlanStatement(
            sqlStatement,
            queryId,
            options,
            context,
            queryCtx,
            timing,
            planString));
    while (auto chunk = co_await generator.next()) {
      co_yield std::move(*chunk);
    }
    co_return;
  }

  if (sqlStatement.isRefreshVectorIndex()) {
    co_yield SqlResultChunk{co_await co_runRefreshVectorIndex(
        *sqlStatement.as<presto::RefreshVectorIndexStatement>(),
        queryId,
        options,
        context,
        queryCtx,
        timing,
        planString,
        /*analyze=*/false,
        /*verbose=*/false)};
    co_return;
  }

  if (sqlStatement.isCreateTable() || sqlStatement.isDropTable() ||
      sqlStatement.isAddVectorIndex() || sqlStatement.isDropVectorIndex() ||
      sqlStatement.isAddColumn() || sqlStatement.isCreateSchema() ||
      sqlStatement.isDropSchema()) {
    co_yield SqlResultChunk{
        co_await co_runDataDefinitionStatement(sqlStatement, context)};
    co_return;
  }

  if (sqlStatement.isCall()) {
    const auto* call = sqlStatement.as<presto::CallStatement>();
    co_yield SqlResultChunk{co_await co_call(context, *call)};
    co_return;
  }

  if (sqlStatement.isShowStatsForQuery()) {
    auto results =
        runShowStatsForQuery(sqlStatement, options, context, queryCtx);
    for (auto& batch : results) {
      co_yield SqlResultChunk{std::move(batch)};
    }
    co_return;
  }

  if (sqlStatement.isShowSession() || sqlStatement.isSetSession() ||
      sqlStatement.isResetSession() || sqlStatement.isUse()) {
    auto&& [generator] = co_await folly::coro::co_scope_exit(
        folly::coro::co_cleanup,
        co_runSessionStatement(
            sqlStatement, options, context, queryCtx, timing, planString));
    while (auto chunk = co_await generator.next()) {
      co_yield std::move(*chunk);
    }
    co_return;
  }

  VELOX_CHECK(sqlStatement.isSelect());
  auto&& [generator] = co_await folly::coro::co_scope_exit(
      folly::coro::co_cleanup,
      co_runPlanStatement(
          sqlStatement,
          queryId,
          options,
          context,
          queryCtx,
          timing,
          planString));
  while (auto chunk = co_await generator.next()) {
    co_yield std::move(*chunk);
  }
}

std::shared_ptr<velox::core::QueryCtx> PrestoSqlQueryRunner::newQuery(
    const RunOptions& options) {
  const auto queryId =
      options.queryId.value_or(fmt::format("query_{}", ++queryCounter_));

  auto queryConfig = application::SessionProperties::queryConfig(
      *sessionConfig_,
      kExecutionPrefix,
      velox::functions::prestosql::PrestoQueryConfig::kPrefix);
  // Per-query value, not a session property.
  queryConfig[velox::core::QueryConfig::kSessionStartTime] = std::to_string(
      options.sessionStartTimeMs.value_or(velox::getCurrentTimeMs()));

  std::vector<std::string> connectorIds;
  for (const auto& [connectorId, connector] : connectorRegistry_.snapshot()) {
    if (connector->configProvider()) {
      connectorIds.push_back(connectorId);
    }
  }
  auto connectorConfigs = application::SessionProperties::connectorConfigs(
      *sessionConfig_, connectorIds);

  velox::core::QueryConfig config(std::move(queryConfig));
  const auto maxMemory = config.queryMaxMemoryPerNode();
  auto pool = velox::memory::memoryManager()->addRootPool(
      velox::core::QueryCtx::generatePoolName(queryId),
      maxMemory > 0 ? maxMemory : velox::memory::kMaxMemory);

  auto queryCtx = velox::core::QueryCtx::create(
      executor_.get(),
      std::move(config),
      std::move(connectorConfigs),
      velox::cache::AsyncDataCache::getInstance(),
      std::move(pool),
      /*spillExecutor=*/nullptr,
      queryId,
      options.tokenProvider);
  // This shared pointer is non-owning. The constructor requires the registry
  // to outlive every query context this runner creates.
  queryCtx->setRegistry(
      velox::connector::ConnectorRegistry::kRegistryKey,
      std::shared_ptr<velox::connector::ConnectorRegistry::Registry>(
          std::shared_ptr<void>{}, &connectorRegistry_));
  queryCtx->setRegistry(
      velox::common::vectorindex::LocalVectorIndexFormat::kRegistryKey,
      vectorIndexFormats_);
  return queryCtx;
}

template <typename Operation>
auto PrestoSqlQueryRunner::withOptimizerV2(
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const logical_plan::LogicalPlanNode& logicalPlan,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    const std::shared_ptr<connector::SchemaResolver>& schemaResolver,
    bool explain,
    const std::vector<velox::Variant>& placeholderValues,
    Operation&& operation) {
  auto resolver = orDefaultSchemaResolver(schemaResolver, context);
  auto session = makeOptimizerSession(
      context,
      explain,
      options.componentStatWriterProvider(
          facebook::axiom::ComponentMetrics::kOptimizer));
  OptimizerContext optimizerContext(optimizerPool_.get(), *session);
  velox::exec::SimpleExpressionEvaluator evaluator(
      queryCtx.get(), optimizerPool_.get());

  optimizer::Optimizer optimizer(
      logicalPlan, placeholderValues, *resolver, *session, evaluator, queryCtx);
  return operation(optimizer);
}

std::string PrestoSqlQueryRunner::runExplainIo(
    const presto::SqlStatement& statement,
    const logical_plan::LogicalPlanNodePtr& logicalPlan,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::shared_ptr<connector::SchemaResolver> schemaResolver) {
  PhaseTimer phaseTimer(
      timing.optimize,
      options.componentStatWriterProvider(
          facebook::axiom::ComponentMetrics::kCli),
      facebook::axiom::ComponentMetrics::kOptimizeWallNanos,
      facebook::axiom::ComponentMetrics::kOptimizeCpuNanos);

  if (useOptimizerV2_) {
    return withOptimizerV2(
        options,
        context,
        *logicalPlan,
        queryCtx,
        schemaResolver,
        /*explain=*/true,
        /*placeholderValues=*/{},
        [&](auto& optimizer) {
          return application::Explain::io(optimizer, *logicalPlan);
        });
  }
  std::string text;
  optimize(
      logicalPlan,
      queryCtx,
      options,
      context,
      [&](const auto& dt) {
        text = optimizer::v1::explainIo(
            &dt, explainIoOutputTable(statement, *logicalPlan));
        return false; // Stop optimization.
      },
      nullptr,
      std::move(schemaResolver),
      /*explain=*/true);
  return text;
}

std::string PrestoSqlQueryRunner::runExplain(
    const logical_plan::LogicalPlanNodePtr& logicalPlan,
    const ExplainOptions& explainOptions,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::shared_ptr<connector::SchemaResolver> schemaResolver,
    const std::vector<velox::Variant>& placeholderValues) {
  using Type = ExplainOptions::Type;
  const bool explain = schemaResolver != nullptr;
  const ExplainOptions::Format format = explainOptions.format;
  const ExplainOptions::Settings& settings = explainOptions.settings;

  // TYPE GRAPH shows the v1 optimizer's query graph, as text or Graphviz.
  if (explainOptions.type == Type::kGraph) {
    VELOX_USER_CHECK(
        !useOptimizerV2_,
        "EXPLAIN TYPE GRAPH is not supported by the v2 optimizer.");
    VELOX_USER_CHECK(
        format != ExplainOptions::Format::kJson,
        "Unsupported EXPLAIN format for TYPE GRAPH: JSON");
    VELOX_USER_CHECK(
        settings.empty(), "EXPLAIN settings are not supported for TYPE GRAPH");
    VELOX_USER_CHECK(
        !explainOptions.verbose, "EXPLAIN VERBOSE must be used with ANALYZE");
    std::string text;
    {
      PhaseTimer phaseTimer(
          timing.optimize,
          options.componentStatWriterProvider(
              facebook::axiom::ComponentMetrics::kCli),
          facebook::axiom::ComponentMetrics::kOptimizeWallNanos,
          facebook::axiom::ComponentMetrics::kOptimizeCpuNanos);
      optimize(
          logicalPlan,
          queryCtx,
          options,
          context,
          [&](const auto& dt) {
            if (format == ExplainOptions::Format::kGraphviz) {
              std::ostringstream out;
              graphviz::DerivedTableDotPrinter::print(dt, out);
              text = out.str();
            } else {
              text = optimizer::v1::DerivedTablePrinter::toText(dt);
            }
            return false; // Stop optimization.
          },
          nullptr,
          schemaResolver,
          explain,
          placeholderValues);
    }
    return text;
  }

  switch (explainOptions.type) {
    case Type::kLogical:
      return application::Explain::logical(*logicalPlan, format);

    case Type::kOptimized: {
      if (useOptimizerV2_) {
        PhaseTimer phaseTimer(
            timing.optimize,
            options.componentStatWriterProvider(
                facebook::axiom::ComponentMetrics::kCli),
            facebook::axiom::ComponentMetrics::kOptimizeWallNanos,
            facebook::axiom::ComponentMetrics::kOptimizeCpuNanos);
        optimizer::MultiFragmentPlan::Options opts;
        opts.maxRemotePartitions = options.numWorkers;
        opts.maxLocalPartitions = options.numDrivers;
        return withOptimizerV2(
            options,
            context,
            *logicalPlan,
            queryCtx,
            schemaResolver,
            explain,
            placeholderValues,
            [&](auto& optimizer) {
              return application::Explain::optimized(optimizer, opts, settings);
            });
      }
      VELOX_USER_CHECK(
          settings.empty(), "EXPLAIN settings are not supported with v1");
      std::string text;
      {
        PhaseTimer phaseTimer(
            timing.optimize,
            options.componentStatWriterProvider(
                facebook::axiom::ComponentMetrics::kCli),
            facebook::axiom::ComponentMetrics::kOptimizeWallNanos,
            facebook::axiom::ComponentMetrics::kOptimizeCpuNanos);
        optimize(
            logicalPlan,
            queryCtx,
            options,
            context,
            nullptr,
            [&](const auto& plan) {
              text = optimizer::v1::RelationOpPrinter::toText(
                  plan,
                  {
                      .includeCost = true,
                      .includeConstraints = options.debugMode,
                  });
              return false; // Stop optimization.
            },
            schemaResolver,
            explain,
            placeholderValues);
      }
      return text;
    }

    case Type::kExecutable: {
      optimizer::PlanAndStats planAndStats;
      {
        PhaseTimer phaseTimer(
            timing.optimize,
            options.componentStatWriterProvider(
                facebook::axiom::ComponentMetrics::kCli),
            facebook::axiom::ComponentMetrics::kOptimizeWallNanos,
            facebook::axiom::ComponentMetrics::kOptimizeCpuNanos);
        planAndStats = optimize(
            logicalPlan,
            queryCtx,
            options,
            context,
            nullptr,
            nullptr,
            schemaResolver,
            explain,
            placeholderValues);
      }
      return application::Explain::executable(planAndStats, format, settings);
    }

    case Type::kGraph:
      // Answered above.
      [[fallthrough]];
    case Type::kIo:
      [[fallthrough]];
    case Type::kValidate:
      // Answered in co_runExplainStatement(), which never calls this.
      VELOX_UNREACHABLE();
  }
  VELOX_UNREACHABLE();
}

std::shared_ptr<facebook::axiom::runner::LocalRunner>
PrestoSqlQueryRunner::executeSelectOrInsert(
    const presto::SqlStatement& statement,
    const RunOptions& options) {
  VELOX_CHECK_NULL(
      options.callerCredentials,
      "executeSelectOrInsert() must not get caller credentials: it skips the permission check");
  logical_plan::LogicalPlanNodePtr logicalPlan;
  if (statement.isSelect()) {
    logicalPlan = statement.as<presto::SelectStatement>()->plan();
  } else if (statement.isInsert()) {
    logicalPlan = statement.as<presto::InsertStatement>()->plan();
  } else {
    VELOX_USER_FAIL(
        "Only SELECT and INSERT statements are supported for executeSelectOrInsert, found: {}",
        statement.kindName());
  }

  checkLogicalPlan(*logicalPlan);

  auto queryCtx = newQuery(options);
  const auto context =
      makeStatementContext(queryCtx->queryId(), options, statement.queryKind());
  auto planAndStats = optimize(logicalPlan, queryCtx, options, context);
  return makeLocalRunner(planAndStats, queryCtx, options, context);
}

namespace {
std::string printPlanWithStats(
    runner::LocalRunner& runner,
    const optimizer::NodePredictionMap& estimates,
    bool includeCustomStats) {
  return runner.printPlanWithStats(
      includeCustomStats,
      [&](const velox::core::PlanNodeId& nodeId,
          std::string_view indentation,
          std::ostream& out) {
        auto it = estimates.find(nodeId);
        if (it != estimates.end()) {
          out << indentation << "Estimate: " << it->second.toString()
              << std::endl;
        }
      });
}

// Sums finalized Velox driver CPU time across all runner tasks.
int64_t executionCpuNanos(const runner::Runner& runner) {
  int64_t cpuNs{0};
  for (const auto& taskStats : runner.stats()) {
    for (const auto& pipelineStats : taskStats.pipelineStats) {
      for (const auto& operatorStats : pipelineStats.operatorStats) {
        const auto it = operatorStats.runtimeStats.find(
            velox::exec::OperatorStats::kDriverCpuTime);
        if (it != operatorStats.runtimeStats.end()) {
          cpuNs += it->second.sum;
        }
      }
    }
  }
  return cpuNs;
}

// Records execution timings once runner cleanup has finalized task stats.
class ExecutionTimingRecorder {
 public:
  ExecutionTimingRecorder(
      QueryTiming& timing,
      std::shared_ptr<velox::BaseRuntimeStatWriter> cliWriter)
      : timing_{timing},
        cliWriter_{std::move(cliWriter)},
        startTime_{std::chrono::steady_clock::now()} {}

  // Records wall and CPU timing at most once.
  void record(const runner::Runner& runner) {
    if (recorded_) {
      return;
    }
    recorded_ = true;
    timing_.get().execute =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - startTime_)
            .count();
    cliWriter_->addTiming(
        facebook::axiom::ComponentMetrics::kExecuteCpuNanos,
        std::chrono::nanoseconds(executionCpuNanos(runner)));
    cliWriter_->addTiming(
        facebook::axiom::ComponentMetrics::kExecuteWallNanos,
        std::chrono::microseconds(timing_.get().execute));
  }

 private:
  // Receives the finalized wall time.
  std::reference_wrapper<QueryTiming> timing_;

  // Receives the execution wall and CPU metrics.
  std::shared_ptr<velox::BaseRuntimeStatWriter> cliWriter_;

  // Marks the beginning of result draining.
  std::chrono::steady_clock::time_point startTime_;

  // Prevents terminal completion and early cleanup from recording twice.
  bool recorded_{false};
};

// Cleans the result stream and records timing when consumption stops early.
folly::coro::Task<void> co_cleanupRunnerResultGenerator(
    std::shared_ptr<runner::Runner> runner,
    folly::coro::CleanableAsyncGenerator<velox::RowVectorPtr> generator,
    ExecutionTimingRecorder timingRecorder) {
  co_await std::move(generator).cleanup();
  try {
    timingRecorder.record(*runner);
  } catch (const std::exception& error) {
    LOG(ERROR) << "Execution timing cleanup failed: " << error.what();
  } catch (...) {
    LOG(ERROR)
        << "Execution timing cleanup failed with a non-standard exception";
  }
}

// Drives the runner and records finalized execution timing before reporting a
// terminal result.
folly::coro::CleanableAsyncGenerator<velox::RowVectorPtr> co_drainQuery(
    std::shared_ptr<runner::Runner> runner,
    int64_t timeoutMicros,
    QueryTiming& timing,
    std::shared_ptr<velox::BaseRuntimeStatWriter> cliWriter) {
  std::exception_ptr error;
  auto resultGenerator = runner->execute(timeoutMicros);
  auto&& [cleanupRunner, generator, timingRecorder] =
      co_await folly::coro::co_scope_exit(
          co_cleanupRunnerResultGenerator,
          std::move(runner),
          std::move(resultGenerator),
          ExecutionTimingRecorder{timing, std::move(cliWriter)});
  try {
    while (auto batch = co_await generator.next()) {
      co_yield std::move(*batch);
    }
  } catch (...) {
    error = std::current_exception();
  }

  timingRecorder.record(*cleanupRunner);
  if (error) {
    std::rethrow_exception(error);
  }
}

} // namespace

connector::ConnectorContextPtr PrestoSqlQueryRunner::makeConnectorContext(
    std::string_view queryId,
    const RunOptions& options) const {
  return std::make_shared<connector::ConnectorContext>(
      std::string(queryId),
      user_,
      application::SessionProperties::connectorProperties(
          *sessionConfig_, metadataRegistry_.ids()),
      options.connectorStatWriterProvider,
      metadataRegistry_);
}

connector::ConnectorContextPtr PrestoSqlQueryRunner::makeStatementContext(
    std::string_view queryId,
    const RunOptions& options,
    connector::QueryKind queryKind) const {
  auto context = makeConnectorContext(queryId, options);
  context->setQueryKind(queryKind);
  if (options.tokenProvider != nullptr) {
    context->setTokenProvider(options.tokenProvider);
  }
  return context;
}

connector::ConnectorSessionPtr PrestoSqlQueryRunner::makeConnectorSession(
    const connector::ConnectorContextPtr& context,
    std::string_view connectorId) const {
  VELOX_CHECK_NOT_NULL(context);
  return context->sessionFor(connectorId);
}

std::unique_ptr<runner::ProgressReporter>
PrestoSqlQueryRunner::startProgressReporter(
    runner::Runner& runner,
    std::string_view queryId,
    const RunOptions& options) {
  if (!options.onProgress) {
    return nullptr;
  }
  VELOX_USER_CHECK_NOT_NULL(
      progressScheduler_,
      "onProgress requires a scheduler supplied to PrestoSqlQueryRunner");
  progressScheduler_->start();
  return std::make_unique<runner::ProgressReporter>(
      runner,
      *progressScheduler_,
      std::string(queryId),
      options.onProgress,
      options.progressReportIntervalMs);
}

folly::coro::Task<std::string> PrestoSqlQueryRunner::co_runExplainAnalyze(
    const logical_plan::LogicalPlanNodePtr& logicalPlan,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::shared_ptr<connector::SchemaResolver> schemaResolver,
    std::vector<velox::Variant> placeholderValues,
    bool verbose) {
  optimizer::PlanAndStats planAndStats;
  {
    PhaseTimer phaseTimer(
        timing.optimize,
        options.componentStatWriterProvider(
            facebook::axiom::ComponentMetrics::kCli),
        facebook::axiom::ComponentMetrics::kOptimizeWallNanos,
        facebook::axiom::ComponentMetrics::kOptimizeCpuNanos);
    planAndStats = optimize(
        logicalPlan,
        queryCtx,
        options,
        context,
        nullptr,
        nullptr,
        schemaResolver,
        /*explain=*/false,
        placeholderValues);
  }

  auto runner = makeLocalRunner(planAndStats, queryCtx, options, context);

  auto progress = startProgressReporter(*runner, queryCtx->queryId(), options);
  // Executed for its runtime stats (printed below); the result batches are
  // not used, so drain and discard them.
  auto&& [generator] = co_await folly::coro::co_scope_exit(
      folly::coro::co_cleanup,
      co_drainQuery(
          runner,
          options.timeoutMicros,
          timing,
          options.componentStatWriterProvider(
              facebook::axiom::ComponentMetrics::kCli)));
  while (co_await generator.next()) {
  }

  std::stringstream out;
  out << printPlanWithStats(
      *runner, planAndStats.prediction, verbose || options.debugMode);

  co_return out.str();
}

std::shared_ptr<optimizer::OptimizerSession>
PrestoSqlQueryRunner::makeOptimizerSession(
    connector::ConnectorContextPtr context,
    bool explain,
    std::shared_ptr<velox::BaseRuntimeStatWriter> statsWriter) {
  auto properties = sessionConfig_->effectiveValues(kOptimizerPrefix);
  auto optimizerOptions = optimizer::OptimizerOptions::from(properties);
  optimizerOptions.explain = explain;
  return std::make_shared<optimizer::OptimizerSession>(
      std::move(context),
      functionRegistry_,
      std::move(statsWriter),
      std::move(properties),
      std::move(optimizerOptions));
}

void PrestoSqlQueryRunner::checkLogicalPlan(
    const logical_plan::LogicalPlanNode& logicalPlan) const {
  if (logicalPlanCheck_) {
    logicalPlanCheck_(logicalPlan);
  }
}

folly::coro::Task<std::shared_ptr<connector::SchemaResolver>>
PrestoSqlQueryRunner::co_createTargetTable(
    const facebook::axiom::connector::ConnectorContextPtr& context,
    const presto::CreateTableAsSelectStatement& ctas,
    bool explain) {
  auto table = co_await co_createTable(context, ctas, explain);
  auto schemaResolver =
      std::make_shared<connector::SchemaResolver>(context->metadataRegistry());
  schemaResolver->setTargetTable(ctas.connectorId(), ctas.tableName(), table);
  co_return schemaResolver;
}

optimizer::PlanAndStats PrestoSqlQueryRunner::optimize(
    const logical_plan::LogicalPlanNodePtr& logicalPlan,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::function<bool(const optimizer::v1::DerivedTable&)>&
        checkDerivedTable,
    const std::function<bool(const optimizer::v1::RelationOp&)>& checkBestPlan,
    std::shared_ptr<facebook::axiom::connector::SchemaResolver> schemaResolver,
    bool explain,
    const std::vector<velox::Variant>& placeholderValues) {
  optimizer::MultiFragmentPlan::Options opts;
  opts.maxRemotePartitions = options.numWorkers;
  opts.maxLocalPartitions = options.numDrivers;
  auto optimizerSession = makeOptimizerSession(
      context,
      explain,
      options.componentStatWriterProvider(
          facebook::axiom::ComponentMetrics::kOptimizer));

  OptimizerContext optimizerContext(optimizerPool_.get(), *optimizerSession);

  velox::exec::SimpleExpressionEvaluator evaluator(
      queryCtx.get(), optimizerPool_.get());

  schemaResolver = orDefaultSchemaResolver(std::move(schemaResolver), context);
  auto runnerSession = std::make_shared<runner::RunnerSession>(
      context,
      options.componentStatWriterProvider(
          facebook::axiom::ComponentMetrics::kRunner),
      sessionConfig_->effectiveValues(kRunnerPrefix));

  if (useOptimizerV2_) {
    VELOX_USER_CHECK(
        checkDerivedTable == nullptr && checkBestPlan == nullptr,
        "DerivedTable / RelationOp inspection hooks are not supported by the v2 optimizer");
    return optimizer::Optimizer(
               *logicalPlan,
               placeholderValues,
               *schemaResolver,
               *optimizerSession,
               evaluator,
               queryCtx)
        .optimize(opts);
  }

  VELOX_USER_CHECK(
      placeholderValues.empty(),
      "The v1 optimizer does not support placeholders");

  auto history = std::make_unique<optimizer::v1::VeloxHistory>();
  optimizer::v1::Optimization optimization(
      std::move(optimizerSession),
      std::move(runnerSession),
      *logicalPlan,
      *schemaResolver,
      *history,
      queryCtx,
      evaluator,
      opts);

  if (checkDerivedTable && !checkDerivedTable(*optimization.rootDt())) {
    return {};
  }

  auto best = optimization.deprecatedBestPlan();
  if (checkBestPlan && !checkBestPlan(*best->op)) {
    return {};
  }

  return optimization.toVeloxPlan(best->op);
}

std::shared_ptr<runner::LocalRunner> PrestoSqlQueryRunner::makeLocalRunner(
    optimizer::PlanAndStats& planAndStats,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context) {
  auto runnerSession = std::make_shared<runner::RunnerSession>(
      context,
      options.componentStatWriterProvider(
          facebook::axiom::ComponentMetrics::kRunner),
      sessionConfig_->effectiveValues(kRunnerPrefix));
  return std::make_shared<runner::LocalRunner>(
      std::move(runnerSession),
      planAndStats.plan,
      std::move(planAndStats.finishWrite),
      queryCtx,
      std::make_shared<runner::ConnectorSplitSourceFactory>(),
      executorPool_,
      /*baseSpillDirectory=*/"");
}

folly::coro::CleanableAsyncGenerator<PrestoSqlQueryRunner::SqlResultChunk>
PrestoSqlQueryRunner::co_showSession(
    const presto::ShowSessionStatement& statement,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::string& planString) {
  // Materialize the plan into a local before the await: co_runLogicalPlan
  // takes it by const reference, and a temporary would dangle once GCC
  // destroys co_await-operand temporaries at the suspension point.
  auto plan = showSessionPlan(*sessionConfig_, defaultConnectorId_, statement);
  auto resultType = plan->outputType();
  // Not checked: this plan is built from the session config rather than parsed
  // from the statement, so a blocklist match would name a feature the user did
  // not write and cannot rephrase.
  auto&& [generator] = co_await folly::coro::co_scope_exit(
      folly::coro::co_cleanup,
      co_runLogicalPlan(
          plan,
          options,
          context,
          queryCtx,
          timing,
          planString,
          /*schemaResolver=*/nullptr,
          /*placeholderValues=*/{}));
  bool yieldedBatch{false};
  while (auto batch = co_await generator.next()) {
    yieldedBatch = true;
    co_yield SqlResultChunk{std::move(*batch)};
  }
  if (!yieldedBatch) {
    co_yield SqlResultChunk{std::move(resultType)};
  }
}

folly::coro::CleanableAsyncGenerator<velox::RowVectorPtr>
PrestoSqlQueryRunner::co_runLogicalPlan(
    const logical_plan::LogicalPlanNodePtr& logicalPlan,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx,
    QueryTiming& timing,
    std::string& planString,
    std::shared_ptr<facebook::axiom::connector::SchemaResolver> schemaResolver,
    std::vector<velox::Variant> placeholderValues) {
  optimizer::PlanAndStats planAndStats;
  {
    PhaseTimer phaseTimer(
        timing.optimize,
        options.componentStatWriterProvider(
            facebook::axiom::ComponentMetrics::kCli),
        facebook::axiom::ComponentMetrics::kOptimizeWallNanos,
        facebook::axiom::ComponentMetrics::kOptimizeCpuNanos);
    planAndStats = optimize(
        logicalPlan,
        queryCtx,
        options,
        context,
        nullptr,
        nullptr,
        std::move(schemaResolver),
        /*explain=*/false,
        placeholderValues);
  }

  planString = planAndStats.toString();

  auto runner = makeLocalRunner(planAndStats, queryCtx, options, context);

  auto progress = startProgressReporter(*runner, queryCtx->queryId(), options);
  auto&& [generator] = co_await folly::coro::co_scope_exit(
      folly::coro::co_cleanup,
      co_drainQuery(
          runner,
          options.timeoutMicros,
          timing,
          options.componentStatWriterProvider(
              facebook::axiom::ComponentMetrics::kCli)));
  while (auto batch = co_await generator.next()) {
    co_yield std::move(*batch);
  }
}

namespace {
// Converts an optional to a different scalar type, preserving nullopt.
template <typename To, typename From>
std::optional<To> castOpt(const std::optional<From>& value) {
  if (value.has_value()) {
    return static_cast<To>(*value);
  }
  return std::nullopt;
}

// Rounds an optional estimate to an integer, preserving nullopt for an unknown
// estimate.
std::optional<int64_t> roundEstimate(std::optional<float> estimate) {
  if (estimate.has_value()) {
    return std::llround(*estimate);
  }
  return std::nullopt;
}
} // namespace

std::vector<velox::RowVectorPtr> PrestoSqlQueryRunner::runShowStatsForQuery(
    const presto::SqlStatement& sqlStatement,
    const RunOptions& options,
    const connector::ConnectorContextPtr& context,
    const std::shared_ptr<velox::core::QueryCtx>& queryCtx) {
  const auto* showStats = sqlStatement.as<presto::ShowStatsForQueryStatement>();
  const auto& innerStatement = showStats->statement();
  VELOX_CHECK(innerStatement->isSelect());

  const auto logicalPlan =
      innerStatement->as<presto::SelectStatement>()->plan();

  std::vector<velox::Variant> data;

  if (useOptimizerV2_) {
    // The stats reference optimizer-owned memory, so they are turned into rows
    // inside the call.
    data = withOptimizerV2(
        options,
        context,
        *logicalPlan,
        queryCtx,
        /*schemaResolver=*/nullptr,
        /*explain=*/false,
        /*placeholderValues=*/{},
        [](auto& optimizer) {
          const auto stats = optimizer.estimateQueryStats();

          presto::ShowStatsBuilder builder(roundEstimate(stats.cardinality));
          for (const auto& column : stats.columns) {
            builder.addColumn(
                column.name,
                *column.type,
                castOpt<double>(column.nullFraction),
                roundEstimate(column.distinctCount),
                /*avgLength=*/std::nullopt,
                roundEstimate(column.avgSizeInBytes),
                column.min,
                column.max);
          }
          return builder.rows();
        });
  } else {
    optimize(
        logicalPlan,
        queryCtx,
        options,
        context,
        [&](const optimizer::v1::DerivedTable& rootDt) {
          presto::ShowStatsBuilder builder(roundEstimate(rootDt.cardinality()));

          for (const auto* column : rootDt.columns) {
            const auto& value = column->value();

            builder.addColumn(
                column->outputName(),
                *value.type,
                castOpt<double>(value.nullFraction),
                roundEstimate(value.cardinality),
                /*avgLength=*/std::nullopt,
                roundEstimate(value.avgSizeInBytes),
                value.min,
                value.max);
          }

          data = builder.rows();
          return false; // Stop optimization.
        });
  }

  auto result = velox::BaseVector::createFromVariants<velox::RowVector>(
      presto::ShowStatsBuilder::outputType(), data, optimizerPool_.get());
  return {result};
}

std::shared_ptr<velox::filesystems::TokenProvider>
PrestoSqlQueryRunner::checkPermission(
    const RunOptions& options,
    QueryCompletionInfo& completionInfo,
    const presto::ViewMap& views,
    const logical_plan::ReferencedTables& referencedTables) {
  if (permissionCheck_) {
    velox::MicrosecondTimer timer(&completionInfo.timing.checkPermission);
    return permissionCheck_(
        completionInfo.startInfo.queryId,
        completionInfo.startInfo.query,
        options.defaultConnectorId.value_or(defaultConnectorId_),
        options.defaultSchema
            ? std::optional<std::string_view>{*options.defaultSchema}
            : std::optional<std::string_view>{defaultSchema_},
        views,
        referencedTables,
        options.callerCredentials.get());
  }
  return nullptr;
}

} // namespace axiom::sql
