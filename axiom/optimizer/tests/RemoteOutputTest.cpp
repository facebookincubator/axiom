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

#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

class RemoteOutputTest : public test::QueryTestBase {};

TEST_F(RemoteOutputTest, scan) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = parseSelect("SELECT * FROM t");

  // Multi-worker with remote output: results stay distributed, each worker
  // wraps output in a PartitionedOutputNode for remote consumption.
  {
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 2,
         .maxLocalPartitions = 2,
         .remoteOutput = true});
    auto matcher = matchScan("t").partitionedOutputSingle().build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, matcher);
  }

  // Multi-worker without remote output: a gather stage is added to collect
  // results onto a single node.
  {
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 2,
         .maxLocalPartitions = 2,
         .remoteOutput = false});
    auto matcher = matchScan("t").gather().build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, matcher);
  }

  // Single worker with remote output: PartitionedOutputNode is still added
  // to enable remote consumption even though there is only one worker.
  {
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 1,
         .maxLocalPartitions = 2,
         .remoteOutput = true});
    auto matcher = matchScan("t").partitionedOutputSingle().build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, matcher);
  }

  // Single worker without remote output: no extra nodes are added, results
  // are consumed locally.
  {
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 1,
         .maxLocalPartitions = 2,
         .remoteOutput = false});
    auto matcher = matchScan("t").build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, matcher);
  }
}

TEST_F(RemoteOutputTest, globalAggregation) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = parseSelect("SELECT sum(b) FROM t");

  for (bool remoteOutput : {false, true}) {
    SCOPED_TRACE(remoteOutput ? "remoteOutput=true" : "remoteOutput=false");
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 2,
         .maxLocalPartitions = 2,
         .remoteOutput = remoteOutput});

    auto builder = matchScan("t").distributedAggregation({}, {"sum(b)"});
    builder.partitionedOutputSingleIf(remoteOutput);

    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, builder.build());
  }
}

TEST_F(RemoteOutputTest, groupByAggregation) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = parseSelect("SELECT sum(b) FROM t GROUP BY a");

  for (bool remoteOutput : {false, true}) {
    SCOPED_TRACE(remoteOutput ? "remoteOutput=true" : "remoteOutput=false");
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 2,
         .maxLocalPartitions = 2,
         .remoteOutput = remoteOutput});

    auto builder = matchScan("t")
                       .distributedAggregation({"a"}, {"sum(b) as sum"})
                       .project({"sum"});
    if (remoteOutput) {
      builder.partitionedOutputSingle();
    } else {
      builder.gather();
    }

    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, builder.build());
  }
}

TEST_F(RemoteOutputTest, repeatedOutputName) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = parseSelect("SELECT a AS x, b AS x FROM t");

  for (bool remoteOutput : {false, true}) {
    SCOPED_TRACE(remoteOutput ? "remoteOutput=true" : "remoteOutput=false");
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 2,
         .maxLocalPartitions = 2,
         .remoteOutput = remoteOutput});

    auto builder = matchScan("t");
    if (remoteOutput) {
      builder.project({"a as x", "b as x"}).partitionedOutputSingle();
    } else {
      builder.gather().project({"a as x", "b as x"});
    }

    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, builder.build());
  }
}

TEST_F(RemoteOutputTest, sameColumnTwice) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = parseSelect("SELECT a, a FROM t");

  for (bool remoteOutput : {false, true}) {
    SCOPED_TRACE(remoteOutput ? "remoteOutput=true" : "remoteOutput=false");
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 2,
         .maxLocalPartitions = 2,
         .remoteOutput = remoteOutput});

    auto builder = matchScan("t");
    if (remoteOutput) {
      builder.project({"a", "a"}).partitionedOutputSingle();
    } else {
      builder.gather().project({"a", "a"});
    }

    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, builder.build());
  }
}

TEST_F(RemoteOutputTest, tableWrite) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  testConnector_->addTable("w", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan = lp::PlanBuilder(makeContext())
                         .tableScan("t")
                         .tableWrite("w", lp::WriteKind::kInsert, {"a", "b"})
                         .build();

  for (bool remoteOutput : {false, true}) {
    SCOPED_TRACE(remoteOutput ? "remoteOutput=true" : "remoteOutput=false");
    auto plan = planVelox(
        logicalPlan,
        {.maxRemotePartitions = 2,
         .maxLocalPartitions = 2,
         .remoteOutput = remoteOutput});

    // The writers run in a stage of scaled writers, fed by an arbitrary
    // exchange.
    auto builder =
        matchScan("t").arbitrary().tableWrite().localGather().tableWriteMerge();
    // The final TableWriteMerge runs on a separate coordinator fragment fed by
    // a shuffle.
    builder.shuffle().tableWriteMerge();

    // With remote output the output fragment's root is capped by a single
    // PartitionedOutputNode so the written-row count can be consumed remotely.
    // Without this cap the streaming scheduler rejects the plan (the output
    // fragment must be rooted at a PartitionedOutputNode).
    builder.partitionedOutputSingleIf(remoteOutput);

    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, builder.build());
  }
}

} // namespace
} // namespace facebook::axiom::optimizer
