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

#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/io/async/AsyncSignalHandler.h>
#include <grpcpp/grpcpp.h> // @manual=//grpc_fb/cpp:grpc
#include <signal.h>
#include <string>

#include "axiom/application/QueryIdGenerator.h"
#include "axiom/common/ConfigRegistry.h"
#include "axiom/connectors/ConnectorSession.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/pyspark/QueryPlanner.h"
#include "axiom/pyspark/runners/Runner.h"
#include "axiom/spark_connect/SparkConf.h"
#include "axiom/spark_connect/SparkToAxiom.h"
#include "axiom/spark_connect/third-party/protos/base.grpc.pb.h" // @manual=fbcode//axiom/spark_connect/third-party/protos:spark_connect_proto-cpp
#include "velox/common/memory/Memory.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/core/QueryCtx.h"
#include "velox/type/Type.h"

namespace facebook::axiom::optimizer {
struct PlanAndStats;
}

namespace facebook::axiom::optimizer {
class FunctionRegistry;
} // namespace facebook::axiom::optimizer

namespace axiom::collagen {

class CollagenService final
    : public spark::connect::SparkConnectService::Service {
 public:
  CollagenService(
      runner::RunnerFactory runnerFactory,
      std::string catalog,
      std::string schema,
      std::string pythonEnvironment,
      std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>
          functionRegistry,
      std::shared_ptr<
          const facebook::axiom::logical_plan::TableFunctionRegistry>
          tableFunctions);

  ~CollagenService() = default;

  // External grpc API:
  grpc::Status ExecutePlan(
      grpc::ServerContext* context,
      const spark::connect::ExecutePlanRequest* request,
      grpc::ServerWriter<spark::connect::ExecutePlanResponse>* writer) override;

  grpc::Status AnalyzePlan(
      grpc::ServerContext* context,
      const spark::connect::AnalyzePlanRequest* request,
      spark::connect::AnalyzePlanResponse* response) override;

  grpc::Status Config(
      grpc::ServerContext* context,
      const spark::connect::ConfigRequest* request,
      spark::connect::ConfigResponse* response) override;

  grpc::Status AddArtifacts(
      grpc::ServerContext* context,
      grpc::ServerReader<spark::connect::AddArtifactsRequest>* request,
      spark::connect::AddArtifactsResponse* response) override;

 private:
  using PlanAndStats = facebook::axiom::optimizer::PlanAndStats;

  // A query: the session properties of the optimizer, the connector context
  // its planning and execution share, its runner, which holds the query's
  // QueryCtx, and the session settings its plan is translated with.
  struct Query {
    facebook::axiom::connector::Properties optimizerProperties;
    facebook::axiom::connector::ConnectorContextPtr connectorContext;
    std::unique_ptr<runner::Runner> runner;
    // The database unqualified table names resolve in.
    std::string schema;
    // Selects Spark's ANSI coercion rules over its legacy ones.
    bool ansiEnabled{false};
    // The URI of the environment the query's Python UDFs run in: the session's
    // spark.pyspark.python, else the server's default.
    std::string pythonEnvironment;
  };

  // A Spark session's state.
  struct Session {
    // The session's settings.
    spark_connect::SparkConf conf;
    // The database unqualified table names resolve in. Starts as the server's
    // schema; spark.catalog.setCurrentDatabase changes it.
    std::string schema;
  };

  // An Axiom logical plan translated from Spark Connect, and the table options
  // of its write, if it writes.
  struct Translation {
    // The plan to optimize.
    facebook::axiom::logical_plan::LogicalPlanNodePtr plan;

    // The table options of the write. Empty for a query.
    spark_connect::SparkToAxiom::WriteTarget writeTarget;
  };

  // Starts the query of Spark Connect 'plan' for 'user' in Spark session
  // 'sessionId', with the session's settings and, over them, the connector
  // properties 'plan' sets.
  Query startQuery(
      const spark::connect::Plan& plan,
      const std::string& sessionId,
      const std::string& user);

  // Returns a new connector context for a query of 'user' with connector
  // properties 'properties'.
  facebook::axiom::connector::ConnectorContextPtr newConnectorContext(
      const std::string& user,
      facebook::axiom::connector::ConnectorProperties properties);

  // Translates Spark Connect 'plan' to an Axiom logical plan for 'query',
  // which startQuery() started for 'plan': with its session settings, folding
  // constant expressions with its QueryCtx.
  Translation translate(const spark::connect::Plan& plan, const Query& query)
      const;

  // Returns the planner of 'translation' for 'query'.
  QueryPlanner planner(const Translation& translation, const Query& query)
      const;

  // Returns what df.explain prints for 'request', in the mode it asks for.
  std::string explainText(const spark::connect::AnalyzePlanRequest& request);

  // Returns what Axiom's EXPLAIN prints for 'request', a command whose
  // extension is an AxiomExplain. Fails on any other extension.
  std::string axiomExplainText(
      const spark::connect::ExecutePlanRequest& request);

  // Answers 'request', whose plan is a spark.catalog request:
  // setCurrentDatabase or currentDatabase. Fails on any other request, and on
  // a database the catalog does not have.
  facebook::velox::RowVectorPtr catalogResult(
      const spark::connect::ExecutePlanRequest& request);

  // Returns 'read' of the state of session 'sessionId', or of the default
  // state if the session has none.
  template <typename TRead>
  auto readSession(const std::string& sessionId, TRead read) const;

  // Returns session 'sessionId' of 'sessions', adding it with the default
  // state if it has none.
  Session& sessionOf(
      folly::F14FastMap<std::string, Session>& sessions,
      const std::string& sessionId) const;

  // Makes each query's runner.
  const runner::RunnerFactory runnerFactory_;
  // Catalog name (e.g., "tpch", "local-hive", "test").
  const std::string catalog_;
  // URI of the Python environment Python UDFs run in when the session doesn't
  // set spark.pyspark.python. Empty fails such a session's Python UDFs.
  const std::string pythonEnvironment_;

  // The session properties of the optimizer, Velox, Velox's Spark functions
  // and each connector.
  const std::shared_ptr<const facebook::axiom::ConfigRegistry> configRegistry_;

  // The state of a new session: Spark's default settings, and the server's
  // schema (e.g., "tiny" for TPCH) as its current database.
  const Session defaultSession_;

  // Names each query.
  facebook::axiom::application::QueryIdGenerator queryIdGenerator_;

  // The state of each Spark session, by session ID.
  // TODO: Remove a session's state when the session ends. Spark Connect 3.4
  // has no request that ends a session, so they accumulate.
  folly::Synchronized<folly::F14FastMap<std::string, Session>> sessions_;

  // Function semantics the optimizer plans with.
  const std::shared_ptr<const facebook::axiom::optimizer::FunctionRegistry>
      functionRegistry_;

  // Table functions a DataFrame can call (table_function.proto).
  const std::shared_ptr<
      const facebook::axiom::logical_plan::TableFunctionRegistry>
      tableFunctions_;

  using MemoryPool = facebook::velox::memory::MemoryPool;

  std::shared_ptr<MemoryPool> rootPool_{
      facebook::velox::memory::memoryManager()->addRootPool()};
  std::shared_ptr<MemoryPool> pool_{rootPool_->addLeafChild("collagen_server")};
};

class CollagenSignalHandler : public folly::AsyncSignalHandler {
 public:
  explicit CollagenSignalHandler(folly::EventBase* eb, grpc::Server* server)
      : folly::AsyncSignalHandler(eb), server_(server) {
    // Catch only SIGTERM.
    registerSignalHandler(SIGTERM);
  }

  void signalReceived(int signum) noexcept override {
    LOG(INFO) << "CollagenSignalHandler received signal: " << signum
              << ". Shutting down...";
    server_->Shutdown();
  }

 private:
  grpc::Server* server_;
};

} // namespace axiom::collagen
