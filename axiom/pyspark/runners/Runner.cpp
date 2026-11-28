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

#include "axiom/pyspark/runners/Runner.h"
#include "velox/common/base/Exceptions.h"

namespace axiom::collagen::runner {
namespace {

struct RegisteredRunner {
  TRunnerFactory factory;
  ::facebook::axiom::optimizer::MultiFragmentPlan::Options planOptions;
};

std::unordered_map<std::string, RegisteredRunner>& runnerFactories() {
  static std::unordered_map<std::string, RegisteredRunner> factories;
  return factories;
}

const RegisteredRunner& registeredRunner(const std::string& runnerId) {
  auto it = runnerFactories().find(runnerId);
  VELOX_CHECK(
      it != runnerFactories().end(),
      "RunnerFactory with name '{}' not registered.",
      runnerId);
  return it->second;
}

} // namespace

Runner::Runner(
    const std::string& runId,
    ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
    ::facebook::axiom::optimizer::FinishWrite finishWrite,
    std::shared_ptr<::facebook::velox::memory::MemoryPool> pool)
    : runId_(runId),
      plan_(std::move(plan)),
      finishWrite_(std::move(finishWrite)),
      rootPool_(std::move(pool)) {
  VELOX_CHECK_NOT_NULL(rootPool_, "Memory pool cannot be null");
  VELOX_CHECK_NOT_NULL(plan_, "Plan cannot be null");
}

void registerRunnerFactory(
    const std::string& runnerId,
    TRunnerFactory factory,
    const ::facebook::axiom::optimizer::MultiFragmentPlan::Options&
        planOptions) {
  bool status = runnerFactories()
                    .insert({runnerId, {std::move(factory), planOptions}})
                    .second;
  VELOX_CHECK(
      status, "RunnerFactory with name '{}' is already registered.", runnerId);
}

std::unique_ptr<Runner> buildRunner(
    const std::string& runnerId,
    const std::string& runId,
    ::facebook::axiom::optimizer::MultiFragmentPlanPtr plan,
    ::facebook::axiom::optimizer::FinishWrite finishWrite,
    std::shared_ptr<::facebook::velox::memory::MemoryPool> pool) {
  return registeredRunner(runnerId).factory(
      runId, std::move(plan), std::move(finishWrite), std::move(pool));
}

const ::facebook::axiom::optimizer::MultiFragmentPlan::Options& planOptions(
    const std::string& runnerId) {
  return registeredRunner(runnerId).planOptions;
}

} // namespace axiom::collagen::runner
