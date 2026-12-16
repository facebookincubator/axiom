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

#include "axiom/optimizer/MultiFragmentPlan.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/TestIndexStorageConnector.h"
#include "velox/vector/VectorStream.h"

#include <gtest/gtest.h>

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
using namespace velox::exec::test;

class MultiFragmentPlanTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
  }

  PlanBuilder startValues() {
    return PlanBuilder(idGenerator_)
        .values({BaseVector::create<RowVector>(
            ROW("a", BIGINT()), 1, pool_.get())});
  }

  core::PlanNodePtr values() {
    return startValues().planNode();
  }

  core::PlanNodePtr partitionedOutput(int32_t numPartitions) {
    return startValues().partitionedOutput({"a"}, numPartitions).planNode();
  }

  core::PlanNodePtr exchange() {
    return PlanBuilder(idGenerator_).exchange(ROW("a", BIGINT())).planNode();
  }

  // Creates a single-stage plan with the given type.
  MultiFragmentPlan makeSingleFragmentPlan(
      velox::core::StageType type,
      std::optional<int32_t> numRemotePartitions = std::nullopt,
      const MultiFragmentPlan::Options& options = defaultOptions()) {
    return MultiFragmentPlan(
        {{.id = 1,
          .type = type,
          .numRemotePartitions = numRemotePartitions,
          .plan = values()}},
        {},
        options);
  }

  // Wraps the Velox handle of 'scan' in a ConnectorReadHandle, as the scan's
  // record must.
  static connector::ConnectorReadHandlePtr makeReadHandle(
      const core::TableScanNode& scan) {
    return std::make_shared<connector::ConnectorReadHandle>(scan.tableHandle());
  }

  // Returns a single-stage plan of 'plan', a node whose sources are scans,
  // with a record for each scan.
  static MultiFragmentPlan makeScanSourcesPlan(const core::PlanNodePtr& plan) {
    FragmentScans scans;
    for (const auto& source : plan->sources()) {
      const auto* scan = source->as<core::TableScanNode>();
      scans.scans[scan->id()].readHandle = makeReadHandle(*scan);
    }
    return MultiFragmentPlan(
        {{.id = 1, .type = core::StageType::kSingle, .plan = plan}},
        {{1, std::move(scans)}},
        MultiFragmentPlan::Options::singleNode());
  }

  // Returns the ids listScansInDependencyOrder() lists for the plan
  // makeScanSourcesPlan() makes of 'plan', and checks that each comes with its
  // record.
  static std::vector<core::PlanNodeId> scanIdsInDependencyOrder(
      const core::PlanNodePtr& plan) {
    const auto multiFragmentPlan = makeScanSourcesPlan(plan);
    std::vector<core::PlanNodeId> scanIds;
    multiFragmentPlan.listScansInDependencyOrder(
        1, [&](const core::PlanNodeId& scanId, const FragmentScan& scan) {
          EXPECT_EQ(&scan, &multiFragmentPlan.scansOf(1).scans.at(scanId));
          scanIds.push_back(scanId);
        });
    return scanIds;
  }

  static MultiFragmentPlan::Options defaultOptions() {
    return {
        .queryId = "test",
        .maxRemotePartitions = 10,
    };
  }

  std::shared_ptr<core::PlanNodeIdGenerator> idGenerator_ =
      std::make_shared<core::PlanNodeIdGenerator>();

  std::shared_ptr<memory::MemoryPool> pool_ =
      memory::memoryManager()->addLeafPool();
};

TEST_F(MultiFragmentPlanTest, validSingleFragment) {
  EXPECT_NO_THROW(makeSingleFragmentPlan(
      velox::core::StageType::kSource,
      std::nullopt,
      MultiFragmentPlan::Options::singleNode()));
}

TEST_F(MultiFragmentPlanTest, validDistributedPlan) {
  auto options = defaultOptions();
  options.remoteOutput = true;

  const auto exchangeNode = exchange();
  const MultiFragmentPlan plan(
      {
          {.id = 1,
           .type = velox::core::StageType::kSource,
           .plan = partitionedOutput(4)},
          {.id = 2,
           .type = velox::core::StageType::kFixed,
           .numRemotePartitions = 4,
           .plan = exchangeNode,
           .inputs = {{exchangeNode->id(), 1}}},
      },
      {},
      options);
  EXPECT_EQ(plan.stagePlan().root().id, 2);
}

TEST_F(MultiFragmentPlanTest, invalidStages) {
  VELOX_ASSERT_USER_THROW(
      makeSingleFragmentPlan(velox::core::StageType::kFixed),
      "kFixed stage must have numRemotePartitions set: 1");
}

TEST_F(MultiFragmentPlanTest, scans) {
  const auto scanNode = std::dynamic_pointer_cast<const core::TableScanNode>(
      PlanBuilder(idGenerator_).tableScan(ROW("a", BIGINT())).planNode());
  ASSERT_NE(scanNode, nullptr);
  const auto& scanId = scanNode->id();
  auto makePlan = [&](FragmentScans scans) {
    return MultiFragmentPlan(
        {{.id = 1, .type = core::StageType::kSingle, .plan = scanNode}},
        {{1, std::move(scans)}},
        MultiFragmentPlan::Options::singleNode());
  };

  {
    FragmentScans scans;
    scans.scans[scanId].readHandle = makeReadHandle(*scanNode);
    EXPECT_EQ(makePlan(std::move(scans)).scansOf(1).scans.size(), 1);
  }

  VELOX_ASSERT_THROW(
      makePlan({}),
      fmt::format("Scan must have a record in fragment 1: {}", scanId));

  {
    FragmentScans scans;
    scans.scans[scanId].readHandle = makeReadHandle(*scanNode);
    scans.scans["not-a-scan"];
    VELOX_ASSERT_THROW(
        makePlan(std::move(scans)),
        "Scan records must name scans of fragment 1");
  }

  {
    FragmentScans scans;
    scans.scans[scanId];
    VELOX_ASSERT_THROW(
        makePlan(std::move(scans)),
        fmt::format(
            "Scan record must have a read handle in fragment 1: {}", scanId));
  }

  {
    const auto otherScan = std::dynamic_pointer_cast<const core::TableScanNode>(
        PlanBuilder(idGenerator_).tableScan(ROW("a", BIGINT())).planNode());
    FragmentScans scans;
    scans.scans[scanId].readHandle = makeReadHandle(*otherScan);
    VELOX_ASSERT_THROW(
        makePlan(std::move(scans)),
        fmt::format(
            "Scan record's read handle must wrap the scan's Velox handle in fragment 1: {}",
            scanId));
  }
}

// The grouped scans of a fragment are read by the fragment's partitioning.
TEST_F(MultiFragmentPlanTest, groupedScans) {
  const auto scanNode = std::dynamic_pointer_cast<const core::TableScanNode>(
      PlanBuilder(idGenerator_).tableScan(ROW("a", BIGINT())).planNode());
  const auto& scanId = scanNode->id();
  auto makePlan = [&](int32_t numPartitions) {
    FragmentScans scans;
    auto& scan = scans.scans[scanId];
    scan.readHandle = makeReadHandle(*scanNode);
    scan.groupedPartitionType = std::make_shared<connector::TestPartitionType>(
        numPartitions, std::vector<TypePtr>{BIGINT()}, ROW("a", BIGINT()));
    auto options = defaultOptions();
    options.remoteOutput = true;
    return MultiFragmentPlan(
        {{.id = 1,
          .type = core::StageType::kFixed,
          .numRemotePartitions = 4,
          .plan = scanNode}},
        {{1, std::move(scans)}},
        options);
  };

  EXPECT_EQ(makePlan(4).scansOf(1).numGroupedScans(), 1);
  VELOX_ASSERT_THROW(
      makePlan(2),
      "Grouped scans must share the numRemotePartitions of fragment 1");
}

// A join's build side comes before its probe side, and a union's legs come in
// order.
TEST_F(MultiFragmentPlanTest, listScansInDependencyOrder) {
  auto scan = [&](std::string_view column) {
    return PlanBuilder(idGenerator_)
        .tableScan(ROW(std::string(column), BIGINT()))
        .planNode();
  };

  {
    auto join = PlanBuilder(idGenerator_)
                    .tableScan(ROW("a", BIGINT()))
                    .hashJoin({"a"}, {"b"}, scan("b"), "", {"a", "b"})
                    .planNode();
    const std::vector<core::PlanNodeId> expected{
        join->sources()[1]->id(), join->sources()[0]->id()};
    EXPECT_EQ(scanIdsInDependencyOrder(join), expected);
  }

  {
    auto unionAll = PlanBuilder(idGenerator_)
                        .localPartitionRoundRobin({scan("a"), scan("a")})
                        .planNode();
    const std::vector<core::PlanNodeId> expected{
        unionAll->sources()[0]->id(), unionAll->sources()[1]->id()};
    EXPECT_EQ(scanIdsInDependencyOrder(unionAll), expected);
  }
}

// A lookup source that takes splits, the join's build side, comes before the
// scans of its probe side. One that takes none is not listed.
TEST_F(MultiFragmentPlanTest, listLookupScansInDependencyOrder) {
  auto makeJoin = [&](bool needsIndexSplit) {
    auto lookupSource = std::make_shared<core::TableScanNode>(
        idGenerator_->next(),
        ROW("b", BIGINT()),
        std::make_shared<TestIndexTableHandle>(
            "test-index",
            /*indexTable=*/nullptr,
            /*asyncLookup=*/false,
            needsIndexSplit),
        velox::connector::ColumnHandleMap{});
    return PlanBuilder(idGenerator_)
        .tableScan(ROW("a", BIGINT()))
        .indexLookupJoin(
            {"a"},
            {"b"},
            lookupSource,
            /*joinConditions=*/{},
            /*filter=*/"",
            /*hasMarker=*/false,
            {"a", "b"})
        .planNode();
  };

  {
    const auto join = makeJoin(/*needsIndexSplit=*/true);
    const std::vector<core::PlanNodeId> expected{
        join->sources()[1]->id(), join->sources()[0]->id()};
    EXPECT_EQ(scanIdsInDependencyOrder(join), expected);
  }

  {
    const auto join = makeJoin(/*needsIndexSplit=*/false);
    const std::vector<core::PlanNodeId> expected{join->sources()[0]->id()};
    EXPECT_EQ(scanIdsInDependencyOrder(join), expected);
  }
}

TEST_F(MultiFragmentPlanTest, scansOfMissingStage) {
  auto scansOf = [](int32_t stageId) {
    folly::F14FastMap<int32_t, FragmentScans> scans;
    scans[stageId].scans["0"].samplePercentage = 50;
    return scans;
  };
  auto makePlan = [&](int32_t stageId) {
    return MultiFragmentPlan(
        {{.id = 1, .type = velox::core::StageType::kSingle, .plan = values()}},
        scansOf(stageId),
        defaultOptions());
  };
  VELOX_ASSERT_THROW(
      makePlan(2), "Scans name a stage that is not in the plan: 2");
  VELOX_ASSERT_THROW(
      makePlan(0), "Scans name a stage that is not in the plan: 0");
  VELOX_ASSERT_THROW(
      MultiFragmentPlan({}, scansOf(1), defaultOptions()),
      "Scans name a stage that is not in the plan: 1");
}

TEST_F(MultiFragmentPlanTest, emptyFragments) {
  const MultiFragmentPlan plan({}, {}, defaultOptions());
  EXPECT_TRUE(plan.empty());
  EXPECT_TRUE(plan.stages().empty());
  VELOX_ASSERT_THROW(plan.stagePlan(), "Plan has no stages");
}

TEST_F(MultiFragmentPlanTest, maxRemotePartitions) {
  VELOX_ASSERT_THROW(
      makeSingleFragmentPlan(velox::core::StageType::kFixed, 20),
      "Fragment numRemotePartitions exceeds maxRemotePartitions");
}

TEST_F(MultiFragmentPlanTest, sourceWithWidthHint) {
  auto options = defaultOptions();
  options.remoteOutput = true;
  EXPECT_NO_THROW(
      makeSingleFragmentPlan(velox::core::StageType::kSource, 5, options));
}

TEST_F(MultiFragmentPlanTest, rootFragmentType) {
  auto options = defaultOptions();
  options.remoteOutput = false;

  VELOX_ASSERT_THROW(
      makeSingleFragmentPlan(velox::core::StageType::kFixed, 4, options),
      "Root fragment must be kSingle or kCoordinator");

  VELOX_ASSERT_THROW(
      makeSingleFragmentPlan(
          velox::core::StageType::kSource, std::nullopt, options),
      "Root fragment must be kSingle or kCoordinator");

  // kSource is allowed as root fragment with maxRemotePartitions == 1.
  EXPECT_NO_THROW(makeSingleFragmentPlan(
      velox::core::StageType::kSource,
      std::nullopt,
      MultiFragmentPlan::Options::singleNode()));

  // kFixed is allowed as root fragment with remoteOutput.
  options.remoteOutput = true;
  EXPECT_NO_THROW(
      makeSingleFragmentPlan(velox::core::StageType::kFixed, 4, options));
}

} // namespace
} // namespace facebook::axiom::optimizer
