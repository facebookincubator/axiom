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

#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include "axiom/cli/Connectors.h"
#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/optimizer/tests/QueryTestBase.h"
#include "axiom/sql/presto/PrestoParser.h"

namespace facebook::axiom::optimizer::test {
namespace {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

class TpchConnectorQueryTest : public QueryTestBase {
 protected:
  static constexpr auto kTpchConnectorId = "tpch";

  void SetUp() override {
    QueryTestBase::SetUp();
    connectors_ = std::make_unique<Connectors>(
        velox::connector::ConnectorRegistry::global(),
        connector::ConnectorMetadataRegistry::global());
    connectors_->registerTpchConnector(kTpchConnectorId);
  }

  void TearDown() override {
    connectors_.reset();
    connector::ConnectorMetadataRegistry::global().erase(kTpchConnectorId);
    velox::connector::ConnectorRegistry::global().erase(kTpchConnectorId);
    QueryTestBase::TearDown();
  }

  std::unique_ptr<Connectors> connectors_;

  lp::LogicalPlanNodePtr parseSql(std::string_view sql) {
    return parseSelect(sql, kTpchConnectorId, "tiny");
  }

  // Run "SELECT count(*) FROM <table>" query and return the result.
  int64_t runCountStar(std::string_view tableName) {
    const auto query = fmt::format("SELECT count(*) FROM {}", tableName);

    auto logicalPlan = parseSql(query);
    auto result = runVelox(logicalPlan);
    VELOX_CHECK_EQ(result.results.size(), 1);

    auto rowVector = result.results.at(0);
    VELOX_CHECK_EQ(rowVector->size(), 1);

    const auto value = rowVector->childAt(0)->variantAt(0);
    VELOX_CHECK(!value.isNull());

    return value.value<int64_t>();
  }
};

TEST_F(TpchConnectorQueryTest, lambda) {
  auto query =
      "SELECT n_regionkey, transform(array_agg(n_nationkey), x -> x * 2) FROM nation "
      "WHERE all_match(sequence(1, n_nationkey), x -> x < 3) "
      "GROUP BY 1";

  auto expected = makeRowVector({
      makeFlatVector<int64_t>({0, 1}),
      makeArrayVectorFromJson<int64_t>({"[0]", "[2, 4]"}),
  });
  checkSame(parseSql(query), {expected});
}

TEST_F(TpchConnectorQueryTest, scaleFactors) {
  ASSERT_EQ(15'000, runCountStar("orders"));
  ASSERT_EQ(15'000, runCountStar("tiny.orders"));
  ASSERT_EQ(15'000, runCountStar("tpch.tiny.orders"));

  ASSERT_EQ(1'500'000, runCountStar("sf1.orders"));
  ASSERT_EQ(1'500'000, runCountStar("tpch.sf1.orders"));
}

// The connector applies the filters it accepts and reports no statistics. A
// scan returns all of the table's rows, and the rows a filtered scan returns
// are unknown.
TEST_F(TpchConnectorQueryTest, scanEstimate) {
  const auto estimate = [&](std::string_view sql) {
    SCOPED_TRACE(sql);
    std::optional<float> cardinality;
    verifyOptimization(
        *parseSql(sql),
        Optimizer::Pass::kPlanPhysical,
        [&](NodeCP root) {
          cardinality = EstimateProvider{}.estimate(root).cardinality;
        },
        {.maxRemotePartitions = 1, .maxLocalPartitions = 1});
    return cardinality;
  };

  EXPECT_EQ(estimate("SELECT * FROM nation"), 25);
  EXPECT_EQ(
      estimate("SELECT * FROM nation WHERE n_regionkey = 1"), std::nullopt);
}

} // namespace
} // namespace facebook::axiom::optimizer::test
