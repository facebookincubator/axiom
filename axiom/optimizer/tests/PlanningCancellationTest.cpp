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

#include <folly/CancellationToken.h>
#include <folly/OperationCancelled.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer::test {
namespace {

class PlanningCancellationTest : public QueryTestBase {
 protected:
  void configureTestConnector() override {
    testConnector_->addTable("t", velox::ROW("a", velox::BIGINT()));
  }
};

// A pending cancellation skips the scheduler. A cancellation requested by the
// scheduler stops planning at the same checkpoint.
TEST_F(PlanningCancellationTest, yieldBoundary) {
  for (bool cancelBeforeYield : {true, false}) {
    SCOPED_TRACE(cancelBeforeYield);
    folly::CancellationSource source;
    const auto connectorContext = makeContext().connectorContext;
    connectorContext->setCancellationToken(source.getToken());
    const OptimizerSession session{
        connectorContext,
        functionRegistry(),
        std::make_shared<velox::ConcurrentRuntimeStatWriter>(),
        {},
        {}};
    int32_t numYields{0};
    planningYield_ = [&] {
      ++numYields;
      source.requestCancellation();
    };
    const auto context = scopedQueryGraphContext();
    const auto guard = queryCtx()->scopedCancellation(session);
    for (int i = 1; i < 256; ++i) {
      queryCtx()->checkpoint();
    }
    if (cancelBeforeYield) {
      source.requestCancellation();
    }
    EXPECT_THROW(queryCtx()->checkpoint(), folly::OperationCancelled);
    EXPECT_EQ(numYields, cancelBeforeYield ? 0 : 1);
  }
}

// A long translation yields to the scheduler even without a cancellation
// token. Cancellation during a yield stops translation before it resumes.
TEST_F(PlanningCancellationTest, duringTranslation) {
  std::string sql = "SELECT a";
  for (int i = 1; i <= 512; ++i) {
    sql += ", a + " + std::to_string(i);
  }
  const auto plan = parseSelect(sql + " FROM t");
  int32_t numYields{0};
  planningYield_ = [&] { ++numYields; };
  planVelox(plan);
  EXPECT_GT(numYields, 0);

  folly::CancellationSource source;
  cancellationToken_ = source.getToken();
  numYields = 0;
  planningYield_ = [&] {
    ++numYields;
    source.requestCancellation();
  };
  afterPass_ = [](Optimizer::Pass, NodeCP) {
    FAIL() << "Translation finished";
  };
  EXPECT_THROW(planVelox(plan), folly::OperationCancelled);
  EXPECT_EQ(numYields, 1);
}

// The test connector drops the pending CREATE table when the write is aborted.
TEST_F(PlanningCancellationTest, abortWriteDuringEmission) {
  testConnector_->addTable("target", velox::ROW("b", velox::BIGINT()));
  const auto plan =
      makePlanBuilder()
          .tableScan("t")
          .project({"a + 1 as b"})
          .tableWrite("target", logical_plan::WriteKind::kCreate, {"b"})
          .build();
  folly::CancellationSource source;
  cancellationToken_ = source.getToken();
  testConnector_->setOnBeginWrite([&] { source.requestCancellation(); });

  EXPECT_THROW(planVelox(plan), folly::OperationCancelled);
  EXPECT_EQ(testConnector_->findTable({kDefaultSchema, "target"}), nullptr);
}

// Cancellation at the last pass boundary also stops plan emission.
TEST_F(PlanningCancellationTest, beforeEmission) {
  folly::CancellationSource source;
  cancellationToken_ = source.getToken();
  afterPass_ = [&](Optimizer::Pass pass, NodeCP) {
    if (pass == Optimizer::Pass::kPlanPhysical) {
      source.requestCancellation();
    }
  };

  EXPECT_THROW(
      planVelox(parseSelect("SELECT a FROM t")), folly::OperationCancelled);
}

// Planning stops at the first pass boundary after the query is cancelled.
TEST_F(PlanningCancellationTest, betweenPasses) {
  folly::CancellationSource source;
  cancellationToken_ = source.getToken();
  std::vector<Optimizer::Pass> passes;
  afterPass_ = [&](Optimizer::Pass pass, NodeCP /*root*/) {
    passes.push_back(pass);
    source.requestCancellation();
  };

  EXPECT_THROW(
      planVelox(parseSelect("SELECT a FROM t")), folly::OperationCancelled);
  EXPECT_THAT(passes, testing::ElementsAre(Optimizer::Pass::kTranslate));
}

} // namespace
} // namespace facebook::axiom::optimizer::test
