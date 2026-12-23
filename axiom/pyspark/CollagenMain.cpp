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

#include "axiom/pyspark/CollagenMain.h"

#include <folly/executors/GlobalExecutor.h>
#include <folly/executors/IOExecutor.h>
#include <folly/io/async/EventBase.h>
#include <gflags/gflags.h>
#include <glog/logging.h>

#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/functions/sparksql/SparkFunctions.h"
#include "axiom/logical_plan/TableFunction.h"
#include "axiom/pyspark/runners/LocalRunner.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/memory/Memory.h"
#include "velox/functions/axiom/Register.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"
#include "velox/functions/prestosql/window/WindowFunctionsRegistration.h"
#include "velox/functions/sparksql/aggregates/Register.h"
#include "velox/functions/sparksql/registration/Register.h"
#include "velox/functions/sparksql/window/WindowFunctionsRegistration.h"
#include "velox/serializers/PrestoSerializer.h"

DEFINE_int32(port, 12345, "TCP port to listen to.");
DEFINE_string(catalog, "tpch", "Default catalog.");
DEFINE_string(schema, "", "Default schema.");
DEFINE_string(
    etc_dir,
    "",
    "Directory of catalog .properties files, one per catalog, as in "
    "etc/catalog of a Presto server.");
DEFINE_string(
    python_environment,
    "",
    "URI of the Python environment Python UDFs run in, such as "
    "file:///usr/bin/python3, when the session doesn't set "
    "spark.pyspark.python. If both are empty, a plan with a Python UDF fails.");
DEFINE_int32(num_workers, 4, "Number of in-process workers");
DEFINE_int32(num_drivers, 4, "Number of drivers per worker");

namespace axiom::collagen {

CollagenMain::CollagenMain()
    : catalog_(FLAGS_catalog),
      schema_(FLAGS_schema),
      port_(FLAGS_port),
      etcDir_(FLAGS_etc_dir),
      pythonEnvironment_(FLAGS_python_environment),
      numWorkers_(FLAGS_num_workers),
      numDrivers_(FLAGS_num_drivers) {}

void CollagenMain::init() {
  LOG(INFO) << "Starting Collagen service with catalog=" << catalog_
            << ", schema=" << schema_;

  initMemory();
  registerFileSystems();
  registerCatalogs();
  auto tableFunctions =
      std::make_shared<facebook::axiom::logical_plan::TableFunctionRegistry>();
  registerFunctions(*tableFunctions);

  std::string serverAddress(fmt::format("0.0.0.0:{}", port_));
  auto functionRegistry =
      facebook::axiom::functions::sparksql::SparkFunctions::makeRegistry();
  functionRegistry->registerInternalPrefix("axiom_");
  service_ = std::make_unique<CollagenService>(
      runner::makeLocalRunnerFactory(numWorkers_, numDrivers_),
      catalog_,
      schema_,
      pythonEnvironment_,
      std::move(functionRegistry),
      std::move(tableFunctions));

  grpc::ServerBuilder builder;
  builder.AddListeningPort(serverAddress, grpc::InsecureServerCredentials());
  builder.RegisterService(service_.get());

  server_ = builder.BuildAndStart();
}

void CollagenMain::run() {
  auto eventBase =
      folly::getKeepAliveToken(folly::getGlobalIOExecutor()->getEventBase());
  CollagenSignalHandler handler(eventBase.get(), server_.get());
  server_->Wait();
}

void CollagenMain::initMemory() {
  facebook::velox::memory::MemoryManager::initialize(
      facebook::velox::memory::MemoryManager::Options{});
}

void CollagenMain::registerFileSystems() {
  facebook::velox::filesystems::registerLocalFileSystem();
}

std::unique_ptr<facebook::axiom::Connectors> CollagenMain::makeConnectors() {
  return std::make_unique<facebook::axiom::Connectors>(
      facebook::velox::connector::ConnectorRegistry::global(),
      facebook::axiom::connector::ConnectorMetadataRegistry::global());
}

void CollagenMain::registerCatalogs() {
  makeConnectors()->registerCatalogs(etcDir_);
  VELOX_USER_CHECK_NOT_NULL(
      facebook::axiom::connector::ConnectorMetadataRegistry::global().find(
          catalog_),
      "Catalog not found: {}",
      catalog_);
}

void CollagenMain::registerFunctions(
    facebook::axiom::logical_plan::TableFunctionRegistry& /*tableFunctions*/) {
  // Velox's Spark aggregate and window functions lack count, bool_or, lead,
  // lag and others. The Presto ones provide them, and the Spark ones override
  // the rest.
  facebook::velox::functions::sparksql::registerFunctions("");
  facebook::velox::aggregate::prestosql::registerAllAggregateFunctions();
  facebook::velox::functions::aggregate::sparksql::registerAggregateFunctions(
      "");
  facebook::velox::window::prestosql::registerAllWindowFunctions();
  facebook::velox::functions::window::sparksql::registerWindowFunctions("");
  facebook::velox::serializer::presto::PrestoVectorSerde::registerVectorSerde();
  facebook::velox::functions::axiom::registerFunctions("axiom_");
}

} // namespace axiom::collagen
