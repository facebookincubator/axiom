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

#include "axiom/optimizer/PlanAndStats.h"
#include "axiom/pyspark/Optimizer.h"
#include "axiom/pyspark/runners/Runner.h"
#include "axiom/spark_connect/ArrowIpc.h"
#include "axiom/spark_connect/ShowStringFormatter.h"
#include "axiom/spark_connect/SparkToAxiom.h"
#include "axiom/spark_connect/SparkVeloxConverter.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/MemoryPool.h"

using namespace ::facebook;
using facebook::axiom::optimizer::PlanAndStats;

DEFINE_bool(skip_run, false, "Skip running the query and return.");
DEFINE_string(
    python_environment,
    "",
    "URI of the Python environment Python UDFs run in, such as "
    "file:///usr/bin/python3. If empty, a plan with a Python UDF fails.");

namespace {

std::vector<facebook::velox::RowVectorPtr> getDummyRowVector(
    facebook::velox::memory::MemoryPool* pool) {
  static auto responseType =
      facebook::velox::ROW({"show_string"}, {facebook::velox::VARCHAR()});
  static auto response = {
      facebook::velox::RowVector::createEmpty(responseType, pool)};
  return response;
}

// Returns the gRPC status for a failed request. A Velox error carries whether
// the request was wrong, asked for something unsupported, or hit a bug.
grpc::Status toStatus(const std::exception& e) {
  const auto* veloxError =
      dynamic_cast<const facebook::velox::VeloxException*>(&e);
  if (veloxError == nullptr) {
    return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
  }
  const auto& code = veloxError->errorCode();
  if (code == facebook::velox::error_code::kNotImplemented ||
      code == facebook::velox::error_code::kUnsupported) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED, veloxError->message());
  }
  if (veloxError->exceptionType() ==
      facebook::velox::VeloxException::Type::kUser) {
    return grpc::Status(
        grpc::StatusCode::INVALID_ARGUMENT, veloxError->message());
  }
  return grpc::Status(grpc::StatusCode::INTERNAL, veloxError->message());
}

} // namespace

namespace axiom::collagen {

CollagenService::CollagenService(
    std::string runnerId,
    std::string catalog,
    std::string schema,
    std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>
        functionRegistry)
    : runnerId_(std::move(runnerId)),
      catalog_(std::move(catalog)),
      schema_(std::move(schema)),
      functionRegistry_(std::move(functionRegistry)) {
  if (rootPool_->reclaimer() == nullptr) {
    rootPool_->setReclaimer(facebook::velox::memory::MemoryReclaimer::create());
  }
}

// In Spark Connect, Relation represents any execution plan node.
PlanAndStats CollagenService::plan(
    const spark::connect::Plan& plan,
    std::string& logicalPlanStr,
    facebook::velox::RowTypePtr& outputType) {
  spark_connect::SparkToAxiom converter(
      catalog_, schema_, pool_.get(), FLAGS_python_environment);
  spark_connect::SparkPlanVisitorContext axiomContext;
  converter.visit(plan, axiomContext);

  logicalPlanStr = converter.toString();
  outputType = converter.planNode()->outputType();

  return optimize(
      converter.planNode(),
      catalog_,
      pool_.get(),
      functionRegistry_,
      runner::planOptions(runnerId_));
}

grpc::Status CollagenService::ExecutePlan(
    grpc::ServerContext* context,
    const spark::connect::ExecutePlanRequest* request,
    grpc::ServerWriter<spark::connect::ExecutePlanResponse>* writer) {
  // Set execute plan response structure.
  spark::connect::ExecutePlanResponse planResponse;
  planResponse.set_session_id(request->session_id());

  std::string logicalPlanStr;
  facebook::velox::RowTypePtr outputType;
  PlanAndStats veloxPlanStats;

  try {
    veloxPlanStats = plan(request->plan(), logicalPlanStr, outputType);

    if (veloxPlanStats.plan == nullptr) {
      return grpc::Status(
          grpc::StatusCode::INTERNAL,
          "Failed to generate Velox plan from Spark Connect plan.");
    }
  } catch (const std::exception& e) {
    return toStatus(e);
  }

  auto runner = runner::buildRunner(
      runnerId_,
      "Test",
      veloxPlanStats.plan,
      std::move(veloxPlanStats.finishWrite),
      rootPool_);

  // TODO: these configs should be somewhere else. We should also allow clients
  // to set/overwrite them.
  std::unordered_map<std::string, std::string> queryConfigs = {
      {"selective_nimble_reader_enabled", "true"},
  };

  auto run = [&](const std::function<void(velox::RowVectorPtr)>& onBatch) {
    if (FLAGS_skip_run) {
      for (const auto& batch : getDummyRowVector(pool_.get())) {
        onBatch(batch);
      }
    } else {
      runner->execute(queryConfigs, onBatch);
    }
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
      auto textVector =
          facebook::velox::BaseVector::create<facebook::velox::RowVector>(
              facebook::velox::ROW("show_string", facebook::velox::VARCHAR()),
              1,
              pool_.get());
      textVector->childAt(0)->asFlatVector<facebook::velox::StringView>()->set(
          0, facebook::velox::StringView(text));
      write({textVector});
    } else {
      run([&](velox::RowVectorPtr batch) { write({batch}); });
      // The client needs the schema even for a result with no rows.
      if (!wroteResponse) {
        write(
            {facebook::velox::RowVector::createEmpty(outputType, pool_.get())});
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
      spark_connect::SparkToAxiom converter(
          catalog_, schema_, pool_.get(), FLAGS_python_environment);
      spark_connect::SparkPlanVisitorContext context;
      converter.visit(request->schema().plan(), context);
      *response->mutable_schema()->mutable_schema() =
          spark_connect::SparkVeloxConverter::toSparkType(
              converter.planNode()->outputType());
      return grpc::Status::OK;
    }

    std::string logicalPlanStr;
    facebook::velox::RowTypePtr outputType;
    switch (request->analyze_case()) {
      case spark::connect::AnalyzePlanRequest::kExplain:
        veloxPlanStats =
            plan(request->explain().plan(), logicalPlanStr, outputType);
        break;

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
  return grpc::Status(
      grpc::StatusCode::UNIMPLEMENTED, "Config() method not implemented yet.");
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
