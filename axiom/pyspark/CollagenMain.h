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

#include <grpcpp/grpcpp.h> // @manual=//grpc_fb/cpp:grpc
#include <memory>
#include <string>

#include "axiom/cli/Connectors.h"
#include "axiom/pyspark/CollagenService.h"

namespace axiom::collagen {

/// Runs the Collagen server, configured by command-line flags.
class CollagenMain {
 public:
  CollagenMain();

  virtual ~CollagenMain() = default;

  virtual void init();

  void run();

 protected:
  virtual void initMemory();

  virtual void registerFileSystems();

  // Registers the functions a query can call: scalar, aggregate and window
  // functions in Velox's global registries, and table functions in
  // 'tableFunctions'.
  virtual void registerFunctions(
      facebook::axiom::logical_plan::TableFunctionRegistry& tableFunctions);

  // Returns the helper that registers the catalogs of --etc_dir and the
  // default catalogs into the global registries.
  virtual std::unique_ptr<facebook::axiom::Connectors> makeConnectors();

  // Registers the catalogs, and checks that 'catalog_' is one of them.
  void registerCatalogs();

  const std::string catalog_;
  const std::string schema_;
  const int port_;
  const std::string etcDir_;
  const std::string pythonEnvironment_;
  const int numWorkers_;
  const int numDrivers_;

  std::unique_ptr<CollagenService> service_;
  std::unique_ptr<grpc::Server> server_;
};

} // namespace axiom::collagen
