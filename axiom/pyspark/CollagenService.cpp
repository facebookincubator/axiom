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

#include <folly/json.h>

#include "axiom/application/SessionProperties.h"
#include "axiom/common/ConfigRegistry.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/logical_plan/PlanPrinter.h"
#include "axiom/optimizer/OptimizerOptions.h"
#include "axiom/optimizer/PlanAndStats.h"
#include "axiom/pyspark/Optimizer.h"
#include "axiom/pyspark/runners/Runner.h"
#include "axiom/spark_connect/ArrowIpc.h"
#include "axiom/spark_connect/ShowStringFormatter.h"
#include "axiom/spark_connect/SparkToAxiom.h"
#include "axiom/spark_connect/SparkVeloxConverter.h"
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

} // namespace

namespace axiom::collagen {

CollagenService::CollagenService(
    runner::RunnerFactory runnerFactory,
    std::string catalog,
    std::string schema,
    std::string pythonEnvironment,
    std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>
        functionRegistry)
    : runnerFactory_(std::move(runnerFactory)),
      catalog_(std::move(catalog)),
      schema_(std::move(schema)),
      pythonEnvironment_(std::move(pythonEnvironment)),
      configRegistry_(makeConfigRegistry()),
      defaultSparkConf_(newSparkConf(configRegistry_)),
      functionRegistry_(std::move(functionRegistry)) {
  if (rootPool_->reclaimer() == nullptr) {
    rootPool_->setReclaimer(velox::memory::MemoryReclaimer::create());
  }
}

CollagenService::Translation CollagenService::translate(
    const spark::connect::Plan& plan) const {
  spark_connect::SparkToAxiom converter(
      catalog_, schema_, pool_.get(), pythonEnvironment_);
  spark_connect::SparkPlanVisitorContext context;
  converter.visit(plan, context);
  return {
      .plan = converter.planNode(),
      .writeTarget = converter.writeTarget(),
  };
}

PlanAndStats CollagenService::plan(
    const Translation& translation,
    const Query& query) const {
  const auto& queryCtx = query.runner->queryCtx();
  auto options = runnerFactory_.planOptions;
  options.queryId = queryCtx->queryId();
  return optimize(
      translation.plan,
      translation.writeTarget.tableOptions,
      pool_.get(),
      functionRegistry_,
      options,
      queryCtx,
      query.optimizerProperties,
      query.connectorContext);
}

CollagenService::Query CollagenService::startQuery(
    const std::string& sessionId,
    const std::string& user,
    const facebook::axiom::connector::ConnectorProperties&
        connectorProperties) {
  const facebook::axiom::SessionConfig session =
      sessions_.withRLock([&](const auto& sessions) {
        auto it = sessions.find(sessionId);
        return it == sessions.end() ? defaultSparkConf_.session()
                                    : it->second.session();
      });
  using facebook::axiom::application::SessionProperties;
  auto properties = SessionProperties::connectorProperties(
      session,
      facebook::axiom::connector::ConnectorMetadataRegistry::global().ids());
  for (const auto& [connectorId, values] : connectorProperties) {
    for (const auto& [name, value] : values) {
      properties[connectorId][name] = value;
    }
  }
  auto connectorContext = std::make_shared<
      facebook::axiom::connector::ConnectorContext>(
      queryIdGenerator_.createNextQueryId(),
      user,
      properties,
      facebook::axiom::connector::ConnectorContext::noopStatWriterProvider(),
      facebook::axiom::connector::ConnectorMetadataRegistry::global());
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
  };
}

grpc::Status CollagenService::ExecutePlan(
    grpc::ServerContext* context,
    const spark::connect::ExecutePlanRequest* request,
    grpc::ServerWriter<spark::connect::ExecutePlanResponse>* writer) {
  // Set execute plan response structure.
  spark::connect::ExecutePlanResponse planResponse;
  planResponse.set_session_id(request->session_id());

  Query query;
  velox::RowTypePtr outputType;
  PlanAndStats veloxPlanStats;
  try {
    const auto translation = translate(request->plan());
    query = startQuery(
        request->session_id(),
        request->user_context().user_id(),
        translation.writeTarget.connectorProperties);
    outputType = translation.plan->outputType();
    veloxPlanStats = plan(translation, query);

    if (veloxPlanStats.plan == nullptr) {
      return grpc::Status(
          grpc::StatusCode::INTERNAL,
          "Failed to generate Velox plan from Spark Connect plan.");
    }
  } catch (const std::exception& e) {
    return toStatus(e);
  }

  auto run = [&](const std::function<void(velox::RowVectorPtr)>& onBatch) {
    query.runner->execute(
        veloxPlanStats.plan, std::move(veloxPlanStats.finishWrite), onBatch);
  };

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
      auto textVector = velox::BaseVector::create<velox::RowVector>(
          velox::ROW("show_string", velox::VARCHAR()), 1, pool_.get());
      textVector->childAt(0)->asFlatVector<velox::StringView>()->set(
          0, velox::StringView(text));
      write({textVector});
    } else {
      run([&](velox::RowVectorPtr batch) { write({batch}); });
      // The client needs the schema even for a result with no rows.
      if (!wroteResponse) {
        write({velox::RowVector::createEmpty(outputType, pool_.get())});
      }
    }
    return grpc::Status::OK;
  } catch (const std::exception& e) {
    if (context->IsCancelled()) {
      return grpc::Status::CANCELLED;
    }
    return toStatus(e);
  }
}

grpc::Status CollagenService::AnalyzePlan(
    grpc::ServerContext* context,
    const spark::connect::AnalyzePlanRequest* request,
    spark::connect::AnalyzePlanResponse* response) {
  response->set_session_id(request->session_id());

  PlanAndStats veloxPlanStats;
  try {
    if (request->analyze_case() ==
        spark::connect::AnalyzePlanRequest::kSchema) {
      *response->mutable_schema()->mutable_schema() =
          spark_connect::SparkVeloxConverter::toSparkType(
              translate(request->schema().plan()).plan->outputType());
      return grpc::Status::OK;
    }

    std::string logicalPlanStr;
    switch (request->analyze_case()) {
      case spark::connect::AnalyzePlanRequest::kExplain: {
        const auto translation = translate(request->explain().plan());
        const auto query = startQuery(
            request->session_id(),
            request->user_context().user_id(),
            translation.writeTarget.connectorProperties);
        logicalPlanStr = facebook::axiom::logical_plan::PlanPrinter::toText(
            *translation.plan);
        veloxPlanStats = plan(translation, query);
        break;
      }

      default:
        break;
    }
    auto* explain = response->mutable_explain();

    // Build the complete explain string with both logical and physical plans
    std::string fullExplainStr = logicalPlanStr;

    // Append the Velox physical plan (MultiFragmentPlan) if available
    if (veloxPlanStats.plan != nullptr) {
      std::string veloxPlanStr = veloxPlanStats.plan->toString();
      fullExplainStr += "\n\n== Velox Physical Plan (MultiFragmentPlan) ==\n";
      fullExplainStr += veloxPlanStr;

      for (const auto& stage : veloxPlanStats.plan->stages()) {
        fullExplainStr += "\n\n== Velox Plan JSON ==\n";
        fullExplainStr += folly::toJson(stage.plan->serialize());
      }

      // Also set the separate field for programmatic access
      explain->set_velox_plan_string(veloxPlanStr);
    }

    explain->set_explain_string(fullExplainStr);
    return grpc::Status::OK;
  } catch (const std::exception& e) {
    return toStatus(e);
  }
}

grpc::Status CollagenService::Config(
    grpc::ServerContext* context,
    const spark::connect::ConfigRequest* request,
    spark::connect::ConfigResponse* response) {
  response->set_session_id(request->session_id());
  try {
    sessions_.withWLock([&](auto& sessions) {
      auto it = sessions.find(request->session_id());
      if (it == sessions.end()) {
        it = sessions
                 .emplace(request->session_id(), newSparkConf(configRegistry_))
                 .first;
      }
      it->second.apply(request->operation(), *response);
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
