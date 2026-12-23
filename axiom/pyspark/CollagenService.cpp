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

#include "axiom/pyspark/CollagenService.h"

#include <tuple>

#include "axiom/application/Explain.h"
#include "axiom/application/SessionProperties.h"
#include "axiom/common/ConfigRegistry.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/optimizer/MultiFragmentPlanPrinter.h"
#include "axiom/optimizer/OptimizerOptions.h"
#include "axiom/optimizer/PlanAndStats.h"
#include "axiom/pyspark/explain.pb.h" // @manual=fbcode//axiom/pyspark:explain_proto-cpp
#include "axiom/pyspark/runners/Runner.h"
#include "axiom/spark_connect/ArrowIpc.h"
#include "axiom/spark_connect/ShowStringFormatter.h"
#include "axiom/spark_connect/SparkToAxiom.h"
#include "axiom/spark_connect/SparkTypes.h"
#include "axiom/sql/spark/SparkSqlParser.h"
#include "velox/common/base/Exceptions.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/core/QueryConfigProvider.h"
#include "velox/functions/sparksql/SparkConfigProvider.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"

using namespace ::facebook;
using facebook::axiom::optimizer::PlanAndStats;

namespace {

constexpr std::string_view kOptimizerPrefix{"optimizer"};
constexpr std::string_view kExecutionPrefix{"execution"};
// Velox's Spark functions read their properties from the QueryConfig under
// SparkQueryConfig::kPrefix, which includes the dot that ends a registry
// prefix.
static_assert(
    velox::functions::sparksql::SparkQueryConfig::kPrefix.ends_with('.'));
constexpr std::string_view kSparkFunctionsPrefix =
    velox::functions::sparksql::SparkQueryConfig::kPrefix.substr(
        0,
        velox::functions::sparksql::SparkQueryConfig::kPrefix.size() - 1);

// Returns the session properties of the optimizer, Velox, Velox's Spark
// functions and each registered connector.
std::shared_ptr<const facebook::axiom::ConfigRegistry> makeConfigRegistry() {
  auto registry = std::make_shared<facebook::axiom::ConfigRegistry>();
  registry->add(
      kOptimizerPrefix,
      std::make_shared<facebook::axiom::optimizer::OptimizerOptions>());
  registry->add(
      kExecutionPrefix, std::make_shared<velox::core::QueryConfigProvider>());
  registry->add(
      kSparkFunctionsPrefix,
      std::make_shared<velox::functions::sparksql::SparkConfigProvider>());
  facebook::axiom::application::SessionProperties::addConnectorProviders(
      *registry,
      velox::connector::ConnectorRegistry::global(),
      facebook::axiom::connector::ConnectorMetadataRegistry::global());
  return registry;
}

// Returns the settings of a new Spark session.
::axiom::spark_connect::SparkConf newSparkConf(
    const std::shared_ptr<const facebook::axiom::ConfigRegistry>& registry) {
  return ::axiom::spark_connect::SparkConf{
      registry, kOptimizerPrefix, kExecutionPrefix, kSparkFunctionsPrefix};
}

// Returns the gRPC status for a failed request. A Velox error carries whether
// the request was wrong, asked for something unsupported, or hit a bug.
grpc::Status toStatus(const std::exception& e) {
  const auto* veloxError = dynamic_cast<const velox::VeloxException*>(&e);
  if (veloxError == nullptr) {
    return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
  }
  const auto& code = veloxError->errorCode();
  if (code == velox::error_code::kNotImplemented ||
      code == velox::error_code::kUnsupported) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED, veloxError->message());
  }
  if (veloxError->exceptionType() == velox::VeloxException::Type::kUser) {
    return grpc::Status(
        grpc::StatusCode::INVALID_ARGUMENT, veloxError->message());
  }
  return grpc::Status(grpc::StatusCode::INTERNAL, veloxError->message());
}

// Returns a result of one row and one column, 'name', with 'text'.
velox::RowVectorPtr makeText(
    std::string name,
    std::string_view text,
    velox::memory::MemoryPool* pool) {
  auto result = velox::BaseVector::create<velox::RowVector>(
      velox::ROW(std::move(name), velox::VARCHAR()), 1, pool);
  result->childAt(0)->asFlatVector<velox::StringView>()->set(
      0, velox::StringView(text));
  return result;
}

} // namespace

namespace axiom::collagen {

CollagenService::CollagenService(
    runner::RunnerFactory runnerFactory,
    std::string catalog,
    std::string schema,
    std::string pythonEnvironment,
    std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>
        functionRegistry,
    std::shared_ptr<const facebook::axiom::logical_plan::TableFunctionRegistry>
        tableFunctions)
    : runnerFactory_(std::move(runnerFactory)),
      catalog_(std::move(catalog)),
      pythonEnvironment_(std::move(pythonEnvironment)),
      configRegistry_(makeConfigRegistry()),
      defaultSession_{
          .conf = newSparkConf(configRegistry_),
          .schema = std::move(schema),
      },
      functionRegistry_(std::move(functionRegistry)),
      tableFunctions_(std::move(tableFunctions)) {
  if (rootPool_->reclaimer() == nullptr) {
    rootPool_->setReclaimer(velox::memory::MemoryReclaimer::create());
  }
}

template <typename TRead>
auto CollagenService::readSession(const std::string& sessionId, TRead read)
    const {
  return sessions_.withRLock([&](const auto& sessions) {
    auto it = sessions.find(sessionId);
    return read(it == sessions.end() ? defaultSession_ : it->second);
  });
}

CollagenService::Translation CollagenService::translate(
    const spark::connect::Plan& plan,
    const Query& query) const {
  spark_connect::SparkToAxiom converter(
      catalog_,
      query.schema,
      pool_.get(),
      query.pythonEnvironment,
      query.ansiEnabled,
      tableFunctions_,
      facebook::axiom::logical_plan::ExprResolver::makeConstantEvaluator(
          query.runner->queryCtx()));
  spark_connect::SparkPlanVisitorContext context;
  converter.visit(plan, context);
  return {
      .plan = converter.planNode(),
      .writeTarget = converter.writeTarget(),
  };
}

QueryPlanner CollagenService::planner(
    const Translation& translation,
    const Query& query) const {
  const auto& queryCtx = query.runner->queryCtx();
  auto options = runnerFactory_.planOptions;
  options.queryId = queryCtx->queryId();
  return QueryPlanner(
      translation.plan,
      translation.writeTarget.tableOptions,
      pool_.get(),
      functionRegistry_,
      std::move(options),
      queryCtx,
      query.optimizerProperties,
      query.connectorContext);
}

namespace {

// Returns the connector properties of a query in a session with settings
// 'session', with 'overrides' over them.
facebook::axiom::connector::ConnectorProperties queryConnectorProperties(
    const facebook::axiom::SessionConfig& session,
    const facebook::axiom::connector::ConnectorProperties& overrides) {
  auto properties =
      facebook::axiom::application::SessionProperties::connectorProperties(
          session,
          facebook::axiom::connector::ConnectorMetadataRegistry::global()
              .ids());
  for (const auto& [connectorId, values] : overrides) {
    for (const auto& [name, value] : values) {
      properties[connectorId][name] = value;
    }
  }
  return properties;
}

} // namespace

facebook::axiom::connector::ConnectorContextPtr
CollagenService::newConnectorContext(
    const std::string& user,
    facebook::axiom::connector::ConnectorProperties properties) {
  return std::make_shared<facebook::axiom::connector::ConnectorContext>(
      queryIdGenerator_.createNextQueryId(),
      user,
      std::move(properties),
      facebook::axiom::connector::ConnectorContext::noopStatWriterProvider(),
      facebook::axiom::connector::ConnectorMetadataRegistry::global());
}

CollagenService::Query CollagenService::startQuery(
    const spark::connect::Plan& plan,
    const std::string& sessionId,
    const std::string& user) {
  auto [session, schema, ansiEnabled, pythonInterpreter] =
      readSession(sessionId, [](const Session& state) {
        return std::tuple(
            state.conf.session(),
            state.schema,
            state.conf.ansiEnabled(),
            state.conf.pythonInterpreter());
      });
  auto properties = queryConnectorProperties(
      session,
      spark_connect::SparkToAxiom::connectorProperties(plan, catalog_, schema));
  auto connectorContext = newConnectorContext(user, properties);
  using facebook::axiom::application::SessionProperties;
  auto runner = runnerFactory_.makeRunner(
      connectorContext,
      SessionProperties::queryConfig(
          session, kExecutionPrefix, kSparkFunctionsPrefix),
      std::move(properties),
      rootPool_);
  return {
      .optimizerProperties = session.effectiveValues(kOptimizerPrefix),
      .connectorContext = std::move(connectorContext),
      .runner = std::move(runner),
      .schema = std::move(schema),
      .ansiEnabled = ansiEnabled,
      .pythonEnvironment = pythonInterpreter.has_value()
          ? "file://" + *pythonInterpreter
          : pythonEnvironment_,
  };
}

grpc::Status CollagenService::ExecutePlan(
    grpc::ServerContext* context,
    const spark::connect::ExecutePlanRequest* request,
    grpc::ServerWriter<spark::connect::ExecutePlanResponse>* writer) {
  spark::connect::ExecutePlanResponse planResponse;
  planResponse.set_session_id(request->session_id());

  // Spark Connect streams a result as a sequence of responses, each an Arrow
  // IPC stream.
  bool wroteResponse{false};
  auto write = [&](const std::vector<velox::RowVectorPtr>& batches) {
    uint64_t numRows{0};
    auto buffer = spark_connect::ArrowIpc::serialize(batches, numRows);
    auto* arrowBatch = planResponse.mutable_arrow_batch();
    arrowBatch->set_data(buffer->data(), buffer->size());
    arrowBatch->set_row_count(numRows);
    if (!writer->Write(planResponse)) {
      VELOX_FAIL("Client stopped reading the result");
    }
    wroteResponse = true;
  };

  // Returns the status of a request that failed with 'e' while it ran.
  auto failed = [&](const std::exception& e) {
    return context->IsCancelled() ? grpc::Status::CANCELLED : toStatus(e);
  };

  if (request->plan().has_root() && request->plan().root().has_catalog()) {
    try {
      write({catalogResult(*request)});
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return failed(e);
    }
  }

  if (request->plan().has_command() &&
      request->plan().command().has_extension()) {
    try {
      write({makeText("explain", axiomExplainText(*request), pool_.get())});
      return grpc::Status::OK;
    } catch (const std::exception& e) {
      return failed(e);
    }
  }

  Query query;
  velox::RowTypePtr outputType;
  PlanAndStats planAndStats;
  try {
    VELOX_USER_CHECK(
        readSession(
            request->session_id(),
            [](const Session& state) { return state.conf.archives().empty(); }),
        "Queries with custom packages are not supported in this deployment");
    query = startQuery(
        request->plan(),
        request->session_id(),
        request->user_context().user_id());
    const auto translation = translate(request->plan(), query);
    outputType = translation.plan->outputType();
    planAndStats = planner(translation, query).toPlan(/*explain=*/false);
  } catch (const std::exception& e) {
    return toStatus(e);
  }

  // Runs the plan and sends its observed values after its rows, one
  // ObservedMetrics per observation, with the values in the order of the
  // observation's metrics.
  auto run = [&](const std::function<void(velox::RowVectorPtr)>& onBatch) {
    const auto observed = query.runner->execute(
        planAndStats.plan, std::move(planAndStats.finishWrite), onBatch);
    if (planAndStats.plan->observations().empty()) {
      return;
    }
    spark::connect::ExecutePlanResponse metricsResponse;
    metricsResponse.set_session_id(request->session_id());
    for (const auto& observation : planAndStats.plan->observations()) {
      const auto& values = observed.at(observation.name);
      auto* metrics = metricsResponse.add_observed_metrics();
      metrics->set_name(observation.name);
      for (size_t i = 0; i < values.size(); ++i) {
        *metrics->add_values() = spark_connect::SparkTypes::toLiteral(
            values[i], observation.values[i]->type());
      }
    }
    if (!writer->Write(metricsResponse)) {
      VELOX_FAIL("Client stopped reading the result");
    }
  };

  try {
    const auto& root = request->plan().root();
    if (root.has_show_string()) {
      // DataFrame.show() returns its text as the one cell of the result.
      std::vector<velox::RowVectorPtr> results;
      run([&](velox::RowVectorPtr batch) {
        results.push_back(std::move(batch));
      });
      const auto& showString = root.show_string();
      auto text = spark_connect::ShowStringFormatter::format(
          outputType,
          results,
          showString.num_rows(),
          showString.truncate(),
          showString.vertical());
      write({makeText("show_string", text, pool_.get())});
    } else {
      run([&](velox::RowVectorPtr batch) { write({batch}); });
      // The client needs the schema even for a result with no rows.
      if (!wroteResponse) {
        write({velox::RowVector::createEmpty(outputType, pool_.get())});
      }
    }
    return grpc::Status::OK;
  } catch (const std::exception& e) {
    return failed(e);
  }
}

grpc::Status CollagenService::AnalyzePlan(
    grpc::ServerContext* /*context*/,
    const spark::connect::AnalyzePlanRequest* request,
    spark::connect::AnalyzePlanResponse* response) {
  using Request = spark::connect::AnalyzePlanRequest;
  response->set_session_id(request->session_id());

  // Returns the Spark schema of the output of 'plan'.
  auto sparkSchema = [&](const spark::connect::Plan& plan) {
    const auto query = startQuery(
        plan, request->session_id(), request->user_context().user_id());
    return spark_connect::SparkTypes::toSparkType(
        translate(plan, query).plan->outputType());
  };

  try {
    switch (request->analyze_case()) {
      case Request::kSchema:
        *response->mutable_schema()->mutable_schema() =
            sparkSchema(request->schema().plan());
        break;
      case Request::kTreeString:
        response->mutable_tree_string()->set_tree_string(
            spark_connect::SparkTypes::toTreeString(
                sparkSchema(request->tree_string().plan())));
        break;
      case Request::kExplain:
        response->mutable_explain()->set_explain_string(explainText(*request));
        break;
      case Request::kDdlParse:
        *response->mutable_ddl_parse()->mutable_parsed() =
            spark_connect::SparkTypes::toSparkType(
                sql::spark::SparkSqlParser::parseSchema(
                    request->ddl_parse().ddl_string()));
        break;
      // Collagen keeps no cache, so persist and unpersist do nothing.
      case Request::kPersist:
        response->mutable_persist();
        break;
      case Request::kUnpersist:
        response->mutable_unpersist();
        break;
      case Request::ANALYZE_NOT_SET:
        VELOX_USER_FAIL("Analyze request has no kind");
      default:
        VELOX_NYI(
            "Analyze request is not supported: {}",
            Request::descriptor()
                ->FindFieldByNumber(request->analyze_case())
                ->name());
    }
    return grpc::Status::OK;
  } catch (const std::exception& e) {
    return toStatus(e);
  }
}

std::string CollagenService::explainText(
    const spark::connect::AnalyzePlanRequest& request) {
  using SparkExplain = spark::connect::AnalyzePlanRequest::Explain;
  using facebook::axiom::application::Explain;
  static constexpr std::string_view kLogical = "== Axiom Logical Plan ==\n";
  static constexpr std::string_view kOptimized = "== Axiom Optimized Plan ==\n";
  static constexpr std::string_view kSummary = "== Velox Plan Summary ==\n";
  static constexpr std::string_view kPhysical =
      "== Velox Physical Plan (MultiFragmentPlan) ==\n";

  const auto mode = request.explain().explain_mode();
  switch (mode) {
    case SparkExplain::EXPLAIN_MODE_UNSPECIFIED:
    case SparkExplain::EXPLAIN_MODE_SIMPLE:
    case SparkExplain::EXPLAIN_MODE_EXTENDED:
    case SparkExplain::EXPLAIN_MODE_COST:
    case SparkExplain::EXPLAIN_MODE_FORMATTED:
      break;
    case SparkExplain::EXPLAIN_MODE_CODEGEN:
      VELOX_USER_FAIL(
          "df.explain mode codegen is not supported: Velox does not generate code");
    default:
      VELOX_NYI("Explain mode is not supported: {}", static_cast<int>(mode));
  }

  const auto query = startQuery(
      request.explain().plan(),
      request.session_id(),
      request.user_context().user_id());
  const auto translation = translate(request.explain().plan(), query);
  const auto queryPlanner = planner(translation, query);
  if (mode == SparkExplain::EXPLAIN_MODE_COST) {
    return fmt::format(
        "{}{}",
        kOptimized,
        queryPlanner.explain(
            {.type = facebook::axiom::ExplainOptions::Type::kOptimized}));
  }

  // Simple prints the physical plan; extended and formatted print a section
  // before it.
  const auto planAndStats = queryPlanner.toPlan(/*explain=*/true);
  std::string text;
  if (mode == SparkExplain::EXPLAIN_MODE_EXTENDED) {
    text = fmt::format(
        "{}{}\n\n",
        kLogical,
        Explain::logical(
            *translation.plan, facebook::axiom::ExplainOptions::Format::kText));
  } else if (mode == SparkExplain::EXPLAIN_MODE_FORMATTED) {
    text = fmt::format(
        "{}{}\n\n",
        kSummary,
        facebook::axiom::optimizer::MultiFragmentPlanPrinter::toSummaryText(
            *planAndStats.plan));
  }
  return fmt::format("{}{}{}", text, kPhysical, planAndStats.toString());
}

std::string CollagenService::axiomExplainText(
    const spark::connect::ExecutePlanRequest& request) {
  using facebook::axiom::ExplainOptions;
  using facebook::axiom::application::Explain;

  const auto& extension = request.plan().command().extension();
  AxiomExplain axiomExplain;
  const bool unpacked = extension.UnpackTo(&axiomExplain);
  VELOX_USER_CHECK(
      unpacked, "Command extension is not supported: {}", extension.type_url());
  spark::connect::Plan plan;
  const bool parsed = plan.ParseFromString(axiomExplain.plan());
  VELOX_USER_CHECK(
      parsed, "AxiomExplain plan must be a serialized spark.connect.Plan");

  // A client that leaves the type or format unset gets the default.
  const auto type = axiomExplain.type().empty()
      ? std::optional{ExplainOptions{}.type}
      : ExplainOptions::tryToType(axiomExplain.type());
  VELOX_USER_CHECK(
      type.has_value(),
      "Unknown EXPLAIN type: {}. Expected one of: {}",
      axiomExplain.type(),
      ExplainOptions::allTypeNames());
  const auto format = axiomExplain.format().empty()
      ? std::optional{ExplainOptions{}.format}
      : ExplainOptions::tryToFormat(axiomExplain.format());
  VELOX_USER_CHECK(
      format.has_value(),
      "Unknown EXPLAIN format: {}. Expected one of: {}",
      axiomExplain.format(),
      ExplainOptions::allFormatNames());
  ExplainOptions::Settings settings;
  for (const auto& [name, value] : axiomExplain.settings()) {
    settings.emplace(name, value);
  }
  const ExplainOptions options{
      .type = *type,
      .format = *format,
      .settings = std::move(settings),
      .analyze = axiomExplain.analyze(),
      .verbose = axiomExplain.verbose(),
  };
  Explain::check(options);

  const auto query =
      startQuery(plan, request.session_id(), request.user_context().user_id());
  const auto translation = translate(plan, query);
  const auto queryPlanner = planner(translation, query);

  if (options.analyze) {
    auto planAndStats = queryPlanner.toPlan(/*explain=*/false);
    return query.runner->analyze(
        planAndStats.plan,
        std::move(planAndStats.finishWrite),
        planAndStats.prediction,
        options.verbose);
  }

  return queryPlanner.explain(options);
}

CollagenService::Session& CollagenService::sessionOf(
    folly::F14FastMap<std::string, Session>& sessions,
    const std::string& sessionId) const {
  return sessions.try_emplace(sessionId, defaultSession_).first->second;
}

velox::RowVectorPtr CollagenService::catalogResult(
    const spark::connect::ExecutePlanRequest& request) {
  const auto& catalog = request.plan().root().catalog();
  const auto& sessionId = request.session_id();
  switch (catalog.cat_type_case()) {
    case spark::connect::Catalog::kSetCurrentDatabase: {
      const auto metadata =
          facebook::axiom::connector::ConnectorMetadataRegistry::get(catalog_);
      const auto name = metadata->normalizeIdentifier(
          catalog.set_current_database().db_name());
      const auto session = readSession(
          sessionId, [](const Session& state) { return state.conf.session(); });
      const auto context = newConnectorContext(
          request.user_context().user_id(),
          queryConnectorProperties(session, {}));
      VELOX_USER_CHECK(
          metadata->schemaExists(context->sessionFor(catalog_), name),
          "Database does not exist: {}",
          name);
      sessions_.withWLock([&](auto& sessions) {
        sessionOf(sessions, sessionId).schema = name;
      });
      // As in Spark, the result has no columns.
      return velox::RowVector::createEmpty(velox::ROW({}), pool_.get());
    }
    case spark::connect::Catalog::kCurrentDatabase:
      return makeText(
          "current_database",
          readSession(
              sessionId, [](const Session& state) { return state.schema; }),
          pool_.get());
    default:
      VELOX_NYI(
          "spark.catalog request is not supported: {}",
          spark_connect::SparkPlanVisitor::fieldName(
              catalog, catalog.cat_type_case()));
  }
}

grpc::Status CollagenService::Config(
    grpc::ServerContext* context,
    const spark::connect::ConfigRequest* request,
    spark::connect::ConfigResponse* response) {
  response->set_session_id(request->session_id());
  try {
    sessions_.withWLock([&](auto& sessions) {
      sessionOf(sessions, request->session_id())
          .conf.apply(request->operation(), *response);
    });
    return grpc::Status::OK;
  } catch (const std::exception& e) {
    return toStatus(e);
  }
}

grpc::Status CollagenService::AddArtifacts(
    grpc::ServerContext* context,
    grpc::ServerReader<spark::connect::AddArtifactsRequest>* request,
    spark::connect::AddArtifactsResponse* response) {
  return grpc::Status(
      grpc::StatusCode::UNIMPLEMENTED,
      "AddArtifacts() method not implemented yet.");
}

} // namespace axiom::collagen
