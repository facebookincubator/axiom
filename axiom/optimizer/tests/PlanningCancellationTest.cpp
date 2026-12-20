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
