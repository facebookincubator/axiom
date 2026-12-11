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

#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;

class ExchangeSerdeTest : public test::QueryTestBase {
 protected:
  void configureTestConnector() override {
    testConnector_->addTable("t", ROW({"c", "v"}, {VARCHAR(), BIGINT()}));
  }
};

// The threshold selects zero, one, or two CompactRow exchanges. A
// client-facing result always uses Presto.
TEST_F(ExchangeSerdeTest, compactRowThreshold) {
  struct TestCase {
    int32_t minChannels;
    std::string aggregationSerde;
    std::string gatherSerde;
  };

  const std::vector<TestCase> cases = {
      {6, "Presto", "Presto"},
      {5, "CompactRow", "Presto"},
      {2, "CompactRow", "CompactRow"},
  };
  const auto logicalPlan = parseSelect(
      "SELECT sum(subtotal) "
      "FROM (SELECT c, sum(v) AS subtotal FROM t GROUP BY c)");

  for (const auto& testCase : cases) {
    SCOPED_TRACE(testCase.minChannels);
    const auto optimizerOptions = OptimizerOptions::from({{
        std::string(OptimizerOptions::kMinColumnarChannelsForCompactRow),
        std::to_string(testCase.minChannels),
    }});
    for (const bool remoteOutput : {false, true}) {
      SCOPED_TRACE(remoteOutput ? "remote output" : "local output");
      const auto plan = planVelox(
          logicalPlan,
          {
              .maxRemotePartitions = 2,
              .maxLocalPartitions = 2,
              .remoteOutput = remoteOutput,
          },
          optimizerOptions);
      auto matcher =
          matchScan("t")
              .distributedAggregation(
                  {"c"},
                  {"sum(v) as subtotal"},
                  velox::core::ShuffleOptions{
                      .serdeKind = testCase.aggregationSerde})
              .distributedAggregation(
                  {},
                  {"sum(subtotal)"},
                  velox::core::ShuffleOptions{
                      .serdeKind = testCase.gatherSerde})
              .partitionedOutputSingleIf(remoteOutput, {.serdeKind = "Presto"});
      AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, matcher.build());
    }
  }
}

// The plan's shuffle options apply to every exchange between stages, whatever
// the row type. A client-facing result keeps the in-memory transport and the
// Presto serde.
TEST_F(ExchangeSerdeTest, shuffleOptions) {
  const velox::core::ShuffleOptions durable{
      .transportKind = std::string(velox::core::TransportKind::kMaterialized),
      .serdeKind = "CompactRow",
  };
  const auto logicalPlan = parseSelect(
      "SELECT sum(subtotal) "
      "FROM (SELECT c, sum(v) AS subtotal FROM t GROUP BY c)");

  for (const bool remoteOutput : {false, true}) {
    SCOPED_TRACE(remoteOutput ? "remote output" : "local output");
    const auto plan = planVelox(
        logicalPlan,
        {
            .maxRemotePartitions = 2,
            .maxLocalPartitions = 2,
            .remoteOutput = remoteOutput,
            .shuffleOptions = durable,
        });
    auto matcher =
        matchScan("t")
            .distributedAggregation({"c"}, {"sum(v) as subtotal"}, durable)
            .distributedAggregation({}, {"sum(subtotal)"}, durable)
            .partitionedOutputSingleIf(remoteOutput, {.serdeKind = "Presto"});
    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, matcher.build());
  }
}

} // namespace
} // namespace facebook::axiom::optimizer
