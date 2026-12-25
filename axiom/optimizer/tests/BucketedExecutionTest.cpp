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

#include <fmt/format.h>
#include <gtest/gtest.h>
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/OptimizerMetrics.h"
#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

class BucketedExecutionTest : public test::QueryTestBase {
 protected:
  std::shared_ptr<connector::TestTable> addBucketedTable(
      const std::string& name,
      const std::vector<std::string>& bucketColumns,
      int32_t numBuckets,
      const RowTypePtr& schema =
          ROW({{"customer_id", BIGINT()}, {"amount", DOUBLE()}}),
      int64_t numRows = 1'000'000) {
    auto table = testConnector_->addTable(
        name,
        schema,
        velox::ROW({}),
        connector::TestBucketSpec{bucketColumns, numBuckets});
    std::unordered_map<std::string, connector::ColumnStatistics> stats;
    for (const auto& column : schema->names()) {
      stats[column] = {.numDistinct = numRows / 10};
    }
    testConnector_->setStats(name, numRows, stats);
    return table;
  }

  std::shared_ptr<connector::TestTable> addUnbucketedTable(
      const std::string& name,
      const RowTypePtr& schema =
          ROW({{"customer_id", BIGINT()}, {"amount", DOUBLE()}}),
      int64_t numRows = 1'000'000) {
    auto table = testConnector_->addTable(name, schema);
    std::unordered_map<std::string, connector::ColumnStatistics> stats;
    for (const auto& column : schema->names()) {
      stats[column] = {.numDistinct = numRows / 10};
    }
    testConnector_->setStats(name, numRows, stats);
    return table;
  }
};

// Verifies that the optimizer asks the connector to confirm a scan's bucketing
// only for scans the chosen plan reads by bucket, and replans a scan the
// connector rejects without bucket-aware routing.
TEST_F(BucketedExecutionTest, scanPartitioning) {
  auto unverified = addBucketedTable("t", {"customer_id"}, 128);
  unverified->mutableLayout()->setScanPartitionType(nullptr);
  auto verified = addBucketedTable(
      "u", {"id"}, 128, ROW({{"id", BIGINT()}, {"name", VARCHAR()}}));
  auto grouped = addBucketedTable("w", {"customer_id"}, 128);
  auto unbucketed = addUnbucketedTable("v");

  const auto numCalls = [](const std::shared_ptr<connector::TestTable>& table) {
    return table->mutableLayout()->numScanPartitionTypeCalls();
  };

  {
    SCOPED_TRACE("Grouped aggregation asks only when planned on many workers");
    const auto logicalPlan =
        parseSelect("SELECT customer_id, sum(amount) FROM w GROUP BY 1");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("w")
            .localAggregation({"customer_id"}, {"sum(amount)"})
            .build());
    EXPECT_EQ(numCalls(grouped), 0);

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("w")
            .localAggregation({"customer_id"}, {"sum(amount)"})
            .fragment({.width = 4, .bucketedScans = 1})
            .gather()
            .build());
    EXPECT_EQ(numCalls(grouped), 1);
    EXPECT_TRUE(statsWriter_.runtimeStats().contains(
        std::string(OptimizerMetrics::kScanPartitionTypeWallNanos)));
  }

  {
    SCOPED_TRACE("Rejected scan is replanned with a shuffle");
    const auto logicalPlan =
        parseSelect("SELECT customer_id, sum(amount) FROM t GROUP BY 1");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .partialAggregation({"customer_id"}, {"sum(amount)"})
            .shuffle({"customer_id"})
            .localPartition({"customer_id"})
            .finalAggregation()
            .gather()
            .build());
    EXPECT_EQ(numCalls(unverified), 1);
  }

  {
    SCOPED_TRACE("Different answer replans the scan with that bucketing");
    // One bucket co-locates nothing, so the replanned scan is read plainly.
    auto changed = addBucketedTable("x", {"customer_id"}, 128);
    changed->mutableLayout()->setScanPartitionType(
        addBucketedTable("x_one", {"customer_id"}, 1)
            ->mutableLayout()
            ->partitionType());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(
            parseSelect("SELECT customer_id, sum(amount) FROM x GROUP BY 1")),
        matchScan("x")
            .partialAggregation({"customer_id"}, {"sum(amount)"})
            .shuffle({"customer_id"})
            .localPartition({"customer_id"})
            .finalAggregation()
            .gather()
            .build());
    EXPECT_EQ(numCalls(changed), 1);
  }

  {
    SCOPED_TRACE("Join shuffles the rejected side onto the verified side");
    const auto unverifiedBefore = numCalls(unverified);
    const auto verifiedBefore = numCalls(verified);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(
            parseSelect("SELECT * FROM t JOIN u ON t.customer_id = u.id")),
        matchScan("u")
            .hashJoinInner(matchScan("t").shuffle({"customer_id"}))
            .project({"customer_id", "amount", "customer_id AS id", "name"})
            .fragment({.width = 4, .bucketedScans = 1})
            .gather()
            .build());
    EXPECT_EQ(numCalls(unverified), unverifiedBefore + 1);
    EXPECT_EQ(numCalls(verified), verifiedBefore + 1);
  }

  {
    SCOPED_TRACE("Plain read of the bucket column does not ask");
    const auto verifiedBefore = numCalls(verified);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(parseSelect("SELECT id, name FROM u")),
        matchScan("u").gather().build());
    EXPECT_EQ(numCalls(verified), verifiedBefore);
  }

  {
    SCOPED_TRACE("Unbucketed table does not ask");
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(
            parseSelect("SELECT customer_id, sum(amount) FROM v GROUP BY 1")),
        matchScan("v")
            .partialAggregation({"customer_id"}, {"sum(amount)"})
            .shuffle({"customer_id"})
            .localPartition({"customer_id"})
            .finalAggregation()
            .gather()
            .build());
    EXPECT_EQ(numCalls(unbucketed), 0);
  }
}

TEST_F(BucketedExecutionTest, join) {
  addBucketedTable("j_orders", {"customer_id"}, 128);
  addBucketedTable(
      "j_customers", {"id"}, 128, ROW({{"id", BIGINT()}, {"name", VARCHAR()}}));
  addBucketedTable(
      "j_subset_t", {"t_k"}, 128, ROW({{"t_k", BIGINT()}, {"t_j", BIGINT()}}));
  addBucketedTable(
      "j_subset_u", {"u_k"}, 128, ROW({{"u_k", BIGINT()}, {"u_j", BIGINT()}}));

  {
    const auto logicalPlan = parseSelect(
        "SELECT * FROM j_orders JOIN j_customers ON j_orders.customer_id = j_customers.id");
    auto matcher =
        matchScan("j_customers").hashJoinInner(matchScan("j_orders")).project();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  {
    SCOPED_TRACE("Inputs are bucketed on a subset of join keys");
    const auto logicalPlan = parseSelect(
        "SELECT t_k FROM j_subset_t JOIN j_subset_u ON t_k = u_k AND t_j = u_j");
    auto matcher = matchScan("j_subset_t")
                       .hashJoinInner(
                           matchScan("j_subset_u"),
                           {.keys = {{"t_k = u_k", "t_j = u_j"}}});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  // Each outer join keeps both sides co-bucketed in one fragment. The plan
  // reads j_customers as the probe, which turns the query's RIGHT into a LEFT
  // and its LEFT into a RIGHT.
  {
    const auto logicalPlan = parseSelect(
        "SELECT * FROM j_orders RIGHT JOIN j_customers "
        "ON j_orders.customer_id = j_customers.id");
    auto matcher = matchScan("j_customers").hashJoinLeft(matchScan("j_orders"));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  {
    const auto logicalPlan = parseSelect(
        "SELECT * FROM j_orders FULL OUTER JOIN j_customers "
        "ON j_orders.customer_id = j_customers.id");
    auto matcher = matchScan("j_customers").hashJoinFull(matchScan("j_orders"));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  {
    const auto logicalPlan = parseSelect(
        "SELECT * FROM j_orders LEFT JOIN j_customers "
        "ON j_orders.customer_id = j_customers.id");
    auto matcher =
        matchScan("j_customers").hashJoinRight(matchScan("j_orders"));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  {
    SCOPED_TRACE("Computed column on the null-supplying side");
    const auto logicalPlan = parseSelect(
        "SELECT * FROM j_orders "
        "LEFT JOIN (SELECT id, lower(name) AS name FROM j_customers) c "
        "  ON j_orders.customer_id = c.id");
    auto matcher = matchScan("j_customers")
                       .project()
                       .hashJoinRight(matchScan("j_orders"))
                       .project();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  testConnector_->addTable(
      "j_unbucketed", ROW({{"id", BIGINT()}, {"label", VARCHAR()}}));
  testConnector_->setStats(
      "j_unbucketed", 50'000, {{"id", {.numDistinct = 50'000}}});
  const auto logicalPlan = parseSelect(
      "SELECT * FROM j_orders JOIN j_unbucketed "
      "ON j_orders.customer_id = j_unbucketed.id");
  // The unbucketed side is shuffled into the bucketed fragment by the bucket
  // function, so it joins the grouped scan without moving it.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("j_orders")
          .hashJoinInner(matchScan("j_unbucketed").aliases({"jid"}))
          .project()
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("j_orders")
          .hashJoinInner(
              matchScan("j_unbucketed").aliases({"jid"}).shuffle({"jid"}))
          .project()
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

TEST_F(BucketedExecutionTest, joinChoosesBucketing) {
  addBucketedTable("mixed_bucketed", {"customer_id"}, 128);
  addUnbucketedTable(
      "mixed_hash", ROW({{"id", BIGINT()}, {"value", BIGINT()}}), 50'000);
  optimizerOptions_.broadcastSizeLimit = 1;

  const auto logicalPlan = parseSelect(
      "SELECT customer_id "
      "FROM mixed_bucketed JOIN "
      "(SELECT id FROM mixed_hash GROUP BY id) grouped "
      "ON customer_id = id");

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("mixed_bucketed")
          .hashJoinInner(
              matchScan("mixed_hash").singleAggregation({"id"}, {}),
              {.keys = {{"customer_id = id"}}})
          .build());

  // The grouped side offers standard hash partitioning, while the scan offers
  // connector bucketing. Moving the smaller grouped side keeps the bucketed
  // scan in place.
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("mixed_bucketed")
          .hashJoinInner(
              matchScan("mixed_hash")
                  .distributedAggregation({"id"}, {})
                  .shuffle({"id"}),
              {.keys = {{"customer_id = id"}}})
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

TEST_F(BucketedExecutionTest, semijoin) {
  addBucketedTable("sj_orders", {"customer_id"}, 128);
  addBucketedTable(
      "sj_customers",
      {"id"},
      128,
      ROW({{"id", BIGINT()}, {"name", VARCHAR()}}));

  {
    const auto logicalPlan = parseSelect(
        "SELECT * FROM sj_orders WHERE customer_id IN "
        "(SELECT id FROM sj_customers)");
    auto matcher = matchScan("sj_orders")
                       .hashJoinLeftSemiFilter(matchScan("sj_customers"));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  {
    const auto logicalPlan = parseSelect(
        "SELECT * FROM sj_orders WHERE customer_id NOT IN "
        "(SELECT id FROM sj_customers)");
    // A bucketed existence side would confine a null key to one bucket, so the
    // null-aware anti join shuffles both sides and replicates null keys.
    // TODO: Co-bucket null-aware existence joins with replication.
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("sj_orders")
            .hashJoinAnti(matchScan("sj_customers"), {.nullAware = true})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("sj_orders")
            .shuffle({"customer_id"})
            .hashJoinAnti(
                matchScan("sj_customers")
                    .partialAggregation({"id"}, {})
                    .shuffle({"id"}, /*replicateNullsAndAny=*/true),
                {.nullAware = true})
            .gather()
            .build());
  }
}

TEST_F(BucketedExecutionTest, aggregation) {
  testConnector_->addTable(
      "a_orders",
      ROW(
          {{"customer_id", BIGINT()},
           {"order_date", BIGINT()},
           {"amount", DOUBLE()}}),
      velox::ROW({}),
      connector::TestBucketSpec{{"customer_id"}, 128});
  testConnector_->setStats(
      "a_orders",
      1'000'000,
      {{"customer_id", {.numDistinct = 100'000}},
       {"order_date", {.numDistinct = 365}},
       {"amount", {.numDistinct = 500'000}}});

  {
    const auto logicalPlan = lp::PlanBuilder(makeContext())
                                 .tableScan("a_orders")
                                 .aggregate({"customer_id"}, {"sum(amount)"})
                                 .build();
    auto matcher = matchScan("a_orders")
                       .localAggregation({"customer_id"}, {"sum(amount)"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }

  // The bucket key is a prefix of the grouping keys, so each group still lands
  // whole on one task.
  {
    const auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("a_orders")
            .aggregate({"customer_id", "order_date"}, {"sum(amount)"})
            .build();
    auto matcher =
        matchScan("a_orders")
            .localAggregation({"customer_id", "order_date"}, {"sum(amount)"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }

  {
    const auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("a_orders")
            .aggregate(
                {"customer_id"},
                {"sum(amount)", "count(*)", "min(amount)", "max(amount)"})
            .build();
    auto matcher =
        matchScan("a_orders")
            .localAggregation(
                {"customer_id"},
                {"sum(amount)", "count(*)", "min(amount)", "max(amount)"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }

  {
    const auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("a_orders")
            .aggregate({"customer_id"}, {"count(distinct amount)"})
            .build();
    auto matcher = matchScan("a_orders")
                       .localPartition({"customer_id"})
                       .singleAggregation();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }

  {
    const auto logicalPlan = parseSelect(
        "SELECT customer_id, sum(amount) AS total FROM a_orders "
        "GROUP BY customer_id HAVING sum(amount) > 1000");
    auto matcher = matchScan("a_orders")
                       .localAggregation({"customer_id"}, {"sum(amount)"})
                       .filter();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }

  {
    const auto logicalPlan =
        lp::PlanBuilder(makeContext(), /*allowAmbiguousOutputNames=*/true)
            .tableScan("a_orders")
            .aggregate(
                {"customer_id"}, {"array_agg(amount ORDER BY order_date)"})
            .build();
    auto matcher = matchScan("a_orders")
                       .localPartition({"customer_id"})
                       .singleAggregation();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }

  // LIMIT atop a bucketed aggregation keeps the bucketed annotation on
  // the source fragment.
  {
    const auto logicalPlan = lp::PlanBuilder(makeContext())
                                 .tableScan("a_orders")
                                 .aggregate({"customer_id"}, {"sum(amount)"})
                                 .limit(0, 100)
                                 .build();
    auto matcher = matchScan("a_orders")
                       .localAggregation({"customer_id"}, {"sum(amount)"})
                       .localLimit(0, 100);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1})
            .gather()
            .finalLimit(0, 100)
            .build());
  }

  // Grouping by a non-bucket key falls through to partial+final. The table's
  // bucketing on customer_id does not co-locate order_date groups, so the plan
  // does not read it grouped.
  {
    const auto logicalPlan = lp::PlanBuilder(makeContext())
                                 .tableScan("a_orders")
                                 .aggregate({"order_date"}, {"sum(amount)"})
                                 .build();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("a_orders")
            .localAggregation({"order_date"}, {"sum(amount)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("a_orders")
            .notBucketed()
            .distributedAggregation({"order_date"}, {"sum(amount)"})
            .gather()
            .build());
  }
}

TEST_F(BucketedExecutionTest, select) {
  {
    addBucketedTable("s_one", {"customer_id"}, 1);
    const auto logicalPlan = lp::PlanBuilder(makeContext())
                                 .tableScan("s_one")
                                 .aggregate({"customer_id"}, {"sum(amount)"})
                                 .build();
    // One bucket holds every row, so pairing rows by it co-locates nothing.
    // The table is read plainly and the aggregation shuffles, spreading it
    // over the workers rather than running it on one task.
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("s_one")
            .localAggregation({"customer_id"}, {"sum(amount)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("s_one")
            .distributedAggregation({"customer_id"}, {"sum(amount)"})
            .fragment({.width = 4})
            .gather()
            .build());
  }

  // gcd(128, 64) = 64.
  {
    addBucketedTable("s_down_a", {"customer_id"}, 128);
    addBucketedTable(
        "s_down_b",
        {"customer_id"},
        64,
        ROW({{"customer_id", BIGINT()}, {"amount", DOUBLE()}}),
        500'000);
    const auto logicalPlan = parseSelect(
        "SELECT * FROM s_down_a JOIN s_down_b "
        "ON s_down_a.customer_id = s_down_b.customer_id");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("s_down_a")
            .hashJoinInner(matchScan("s_down_b"))
            .project()
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("s_down_a")
            .hashJoinInner(matchScan("s_down_b"))
            .fragment({.width = 4, .bucketedScans = 2})
            .gather()
            .project()
            .build());
  }

  testConnector_->addTable(
      "s_composite",
      ROW(
          {{"region", BIGINT()},
           {"customer_id", BIGINT()},
           {"amount", DOUBLE()}}),
      velox::ROW({}),
      connector::TestBucketSpec{{"region", "customer_id"}, 128});
  testConnector_->setStats(
      "s_composite",
      1'000'000,
      {{"region", {.numDistinct = 10}},
       {"customer_id", {.numDistinct = 100'000}},
       {"amount", {.numDistinct = 500'000}}});
  {
    const auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan("s_composite")
            .aggregate({"region", "customer_id"}, {"sum(amount)"})
            .build();
    auto matcher =
        matchScan("s_composite")
            .localAggregation({"region", "customer_id"}, {"sum(amount)"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }

  // Strict subset of bucket keys: bucketing on (region, customer_id) does not
  // co-locate groups of region alone, so the aggregation falls through to
  // partial+shuffle+final and nothing reads the table grouped.
  {
    const auto logicalPlan = lp::PlanBuilder(makeContext())
                                 .tableScan("s_composite")
                                 .aggregate({"region"}, {"sum(amount)"})
                                 .build();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("s_composite")
            .localAggregation({"region"}, {"sum(amount)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("s_composite")
            .notBucketed()
            .distributedAggregation({"region"}, {"sum(amount)"})
            .gather()
            .build());
  }
}

TEST_F(BucketedExecutionTest, unionall) {
  // gcd(128, 4) = 4.
  addBucketedTable("u_a", {"customer_id"}, 128);
  addBucketedTable(
      "u_b",
      {"customer_id"},
      4,
      ROW({{"customer_id", BIGINT()}, {"amount", DOUBLE()}}),
      500'000);
  {
    const auto logicalPlan = parseSelect(
        "SELECT customer_id, sum(amount) FROM ("
        "  SELECT customer_id, amount FROM u_a"
        "  UNION ALL"
        "  SELECT customer_id, amount FROM u_b"
        ") GROUP BY customer_id");
    // gcd(128, 4) = 4, so both legs are read by the same 4 bucket groups and
    // the union needs no shuffle.
    auto matcher = matchScan("u_a")
                       .localPartition(matchScan("u_b").project())
                       .localAggregation({"customer_id"}, {"sum(amount)"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  // Different bucket keys (same type, same count) — TestConnector treats these
  // as copartition-compatible since it only checks key types and partition
  // counts, not column names. Both scans land in the same bucketed fragment.
  // Production connectors that distinguish key identity would not co-fragment.
  addBucketedTable("u_diff_cust", {"customer_id"}, 16);
  addBucketedTable(
      "u_diff_acct",
      {"account_id"},
      16,
      ROW({{"account_id", BIGINT()}, {"amount", DOUBLE()}}),
      500'000);
  {
    const auto logicalPlan = parseSelect(
        "SELECT customer_id, sum(amount) FROM ("
        "  SELECT customer_id, amount FROM u_diff_cust"
        "  UNION ALL"
        "  SELECT account_id AS customer_id, amount FROM u_diff_acct"
        ") GROUP BY customer_id");
    auto matcher = matchScan("u_diff_cust")
                       .localPartition(matchScan("u_diff_acct").project())
                       .localAggregation({"customer_id"}, {"sum(amount)"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }
}

TEST_F(BucketedExecutionTest, mixedJoinOneBucketed) {
  addBucketedTable("m_orders", {"customer_id"}, 8);
  addUnbucketedTable("m_extras");

  const auto logicalPlan = parseSelect(
      "SELECT * FROM m_orders JOIN m_extras "
      "ON m_orders.customer_id = m_extras.customer_id");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("m_orders")
          .hashJoinInner(matchScan("m_extras").aliases({"mcid"}))
          .project()
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("m_orders")
          .hashJoinInner(
              matchScan("m_extras").aliases({"mcid"}).shuffle({"mcid"}))
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .project()
          .build());
}

TEST_F(BucketedExecutionTest, mixedJoinTwoBucketedOneNot) {
  addBucketedTable("m2_orders", {"customer_id"}, 8);
  addBucketedTable(
      "m2_customers", {"id"}, 8, ROW({{"id", BIGINT()}, {"name", VARCHAR()}}));
  addUnbucketedTable("m2_extras");

  const auto logicalPlan = parseSelect(
      "SELECT * FROM m2_orders "
      "JOIN m2_customers ON m2_orders.customer_id = m2_customers.id "
      "JOIN m2_extras ON m2_orders.customer_id = m2_extras.customer_id");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("m2_customers")
          .hashJoinInner(matchScan("m2_orders"))
          .hashJoinInner(matchScan("m2_extras").aliases({"m2cid"}))
          .project()
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("m2_customers")
          .hashJoinInner(matchScan("m2_orders"))
          .hashJoinInner(
              matchScan("m2_extras").aliases({"m2cid"}).shuffle({"m2cid"}))
          .fragment({.width = 4, .bucketedScans = 2})
          .gather()
          .project()
          .build());
}

TEST_F(BucketedExecutionTest, mixedJoinOneBucketedTwoNot) {
  addBucketedTable("m3_orders", {"customer_id"}, 8);
  addUnbucketedTable("m3_extras1");
  addUnbucketedTable("m3_extras2");

  const auto logicalPlan = parseSelect(
      "SELECT * FROM m3_orders "
      "JOIN m3_extras1 ON m3_orders.customer_id = m3_extras1.customer_id "
      "JOIN m3_extras2 ON m3_orders.customer_id = m3_extras2.customer_id");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("m3_orders")
          .hashJoinInner(matchScan("m3_extras1").aliases({"e1cid"}))
          .hashJoinInner(matchScan("m3_extras2").aliases({"e2cid"}))
          .project()
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("m3_orders")
          .hashJoinInner(
              matchScan("m3_extras1").aliases({"e1cid"}).shuffle({"e1cid"}))
          .hashJoinInner(
              matchScan("m3_extras2").aliases({"e2cid"}).shuffle({"e2cid"}))
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .project()
          .build());
}

TEST_F(BucketedExecutionTest, windowOnBucketKey) {
  addBucketedTable("w_orders", {"customer_id"}, 16);
  // The window partitions by the bucket key, so each partition is already
  // whole on one task.
  {
    const auto logicalPlan = parseSelect(
        "SELECT customer_id, amount, "
        "row_number() OVER (PARTITION BY customer_id ORDER BY amount) AS rn "
        "FROM w_orders");
    auto matcher =
        matchScan("w_orders").localPartition({"customer_id"}).window();
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }

  // A bounded ranking needs no shuffle either. Each driver keeps its top rows
  // per partition before the exchange that co-locates them across drivers.
  {
    const auto logicalPlan = parseSelect(
        "SELECT * FROM ("
        "  SELECT customer_id, amount, "
        "    row_number() OVER (PARTITION BY customer_id ORDER BY amount) AS rn "
        "  FROM w_orders"
        ") WHERE rn <= 2");
    auto matcher = matchScan("w_orders")
                       .partialTopNRowNumber({"customer_id"}, {"amount"}, 2)
                       .localPartition({"customer_id"})
                       .topNRowNumber({"customer_id"}, {"amount"}, 2);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 1}).gather().build());
  }
}

TEST_F(BucketedExecutionTest, threeWayCoBucketed) {
  addBucketedTable("tw_a", {"customer_id"}, 16);
  addBucketedTable("tw_b", {"customer_id"}, 8);
  addBucketedTable("tw_c", {"customer_id"}, 4);
  const auto logicalPlan = parseSelect(
      "SELECT * FROM tw_a "
      "JOIN tw_b ON tw_a.customer_id = tw_b.customer_id "
      "JOIN tw_c ON tw_a.customer_id = tw_c.customer_id");
  // Bucket counts 16, 8 and 4 all divide down to a common 4, so all three
  // scans share one fragment with no shuffle.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("tw_a")
          .hashJoinInner(matchScan("tw_b"))
          .hashJoinInner(matchScan("tw_c"))
          .project()
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("tw_a")
          .hashJoinInner(matchScan("tw_b"))
          .hashJoinInner(matchScan("tw_c"))
          .fragment({.width = 4, .bucketedScans = 3})
          .gather()
          .project()
          .build());
}

// A chain of inner joins on a shared bucket key fuses into one bucketed
// fragment: all three scans local, no remote hash exchange.
TEST_F(BucketedExecutionTest, innerJoinChainFuses) {
  addBucketedTable("t", {"k"}, 16, ROW("k", BIGINT()));
  addBucketedTable("u", {"k"}, 16, ROW("k", BIGINT()));
  addBucketedTable("v", {"k"}, 16, ROW("k", BIGINT()));

  // Both syntactic and reordered join orderings fuse into one bucketed
  // fragment.
  const std::string sql =
      "SELECT t.k FROM t, "
      "(SELECT v.k FROM u, v WHERE u.k = v.k) sub "
      "WHERE t.k = sub.k";
  auto logicalPlan = parseSelect(sql);

  {
    // In syntactic order the plan co-buckets all three scans into one fragment
    // as t ⋈ (u ⋈ v).
    optimizerOptions_.syntacticJoinOrder = true;
    auto matcher = matchScan("t").hashJoinInner(
        matchScan("u").hashJoinInner(matchScan("v")));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 3}).gather().build());
  }

  {
    // Under cost-based ordering the plan joins (t ⋈ u) ⋈ v and co-buckets all
    // three into one fragment.
    optimizerOptions_.syntacticJoinOrder = false;
    auto matcher = matchScan("t")
                       .hashJoinInner(matchScan("u"))
                       .hashJoinInner(matchScan("v"));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 3}).gather().build());
  }
}

// Same shape with a LEFT join. The outer t.k = v.k rejects a null v.k, so the
// LEFT reduces to INNER and the chain fuses as above.
TEST_F(BucketedExecutionTest, leftJoinChainFuses) {
  addBucketedTable("t", {"k"}, 16, ROW("k", BIGINT()));
  addBucketedTable("u", {"k"}, 16, ROW("k", BIGINT()));
  addBucketedTable("v", {"k"}, 16, ROW("k", BIGINT()));

  const std::string sql =
      "SELECT t.k FROM t, "
      "(SELECT v.k FROM u LEFT JOIN v ON u.k = v.k) sub "
      "WHERE t.k = sub.k";
  auto logicalPlan = parseSelect(sql);

  {
    // In syntactic order the plan co-buckets all three as t ⋈ (u ⋈ v).
    optimizerOptions_.syntacticJoinOrder = true;
    auto matcher = matchScan("t").hashJoinInner(
        matchScan("u").hashJoinInner(matchScan("v")));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 3}).gather().build());
  }

  {
    // Under cost-based ordering it co-buckets all three as (t ⋈ u) ⋈ v.
    optimizerOptions_.syntacticJoinOrder = false;
    auto matcher = matchScan("t")
                       .hashJoinInner(matchScan("u"))
                       .hashJoinInner(matchScan("v"));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 3}).gather().build());
  }
}

TEST_F(BucketedExecutionTest, bucketedAggThenBucketedJoin) {
  addBucketedTable("ab_orders", {"customer_id"}, 16);
  addBucketedTable(
      "ab_customers", {"id"}, 16, ROW({{"id", BIGINT()}, {"name", VARCHAR()}}));
  const auto logicalPlan = parseSelect(
      "SELECT x.customer_id, x.cnt, ab_customers.name FROM ("
      "  SELECT customer_id, COUNT(*) AS cnt FROM ab_orders "
      "  GROUP BY customer_id"
      ") x JOIN ab_customers ON x.customer_id = ab_customers.id");
  // The aggregation keeps its input's bucketing, so the join above it pairs
  // with the other bucketed table without a shuffle.
  auto matcher =
      matchScan("ab_customers")
          .hashJoinInner(matchScan("ab_orders")
                             .localAggregation({"customer_id"}, {"count(*)"}));
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
}

TEST_F(BucketedExecutionTest, fullJoinCoBucketed) {
  addBucketedTable(
      "t", {"t_k"}, 16, ROW({{"t_k", BIGINT()}, {"t_j", BIGINT()}}));
  addBucketedTable(
      "u", {"u_k"}, 16, ROW({{"u_k", BIGINT()}, {"u_j", BIGINT()}}));
  addBucketedTable(
      "u_mismatch", {"u_j"}, 16, ROW({{"u_k", BIGINT()}, {"u_j", BIGINT()}}));
  addUnbucketedTable("u_plain", ROW({{"u_k", BIGINT()}, {"u_j", BIGINT()}}));

  {
    SCOPED_TRACE("Full join on bucket keys");
    const auto logicalPlan = parseSelect(
        "SELECT coalesce(t_k, u_k) AS k, COUNT(*) AS cnt "
        "FROM t FULL OUTER JOIN u ON t_k = u_k GROUP BY 1");
    // The full join retains the bucketing both sides share on the coalesce of
    // its key pair, so the aggregation above it needs no shuffle.
    auto matcher = matchScan("t")
                       .hashJoinFull(matchScan("u"), {.keys = {{"t_k = u_k"}}})
                       .project({"coalesce(t_k, u_k) as k"})
                       .localAggregation({"k"}, {"count(*) as cnt"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
  }

  {
    SCOPED_TRACE("Bucket keys belong to different join equalities");
    const auto logicalPlan = parseSelect(
        "SELECT coalesce(t_k, u_k) AS k "
        "FROM t FULL OUTER JOIN u_mismatch u "
        "ON t_k = u_k AND t_j = u_j");
    // Bucketing on opposite equality pairs does not co-locate matching rows,
    // so one input must be realigned.
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .hashJoinFull(
                matchScan("u_mismatch"), {.keys = {{"t_k = u_k", "t_j = u_j"}}})
            .project({"coalesce(t_k, u_k) as k"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .hashJoinFull(
                matchScan("u_mismatch").shuffle({"u_k"}),
                {.keys = {{"t_k = u_k", "t_j = u_j"}}})
            .project({"coalesce(t_k, u_k) as k"})
            .fragment({.width = 4, .bucketedScans = 1})
            .gather()
            .build());
  }

  {
    SCOPED_TRACE("Only the left input is bucketed on a join key");
    const auto logicalPlan = parseSelect(
        "SELECT coalesce(t_k, u_k) AS k, COUNT(*) AS cnt "
        "FROM t FULL OUTER JOIN u_plain u "
        "ON t_j = u_j AND t_k = u_k GROUP BY 1");
    // The unbucketed side is aligned on the corresponding key despite the ON
    // clause order, and the aggregation reuses the full join's partitioning.
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchScan("t")
            .hashJoinFull(
                matchScan("u_plain"), {.keys = {{"t_j = u_j", "t_k = u_k"}}})
            .project({"coalesce(t_k, u_k) as k"})
            .localAggregation({"k"}, {"count(*) as cnt"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchScan("t")
            .hashJoinFull(
                matchScan("u_plain").shuffle({"u_k"}),
                {.keys = {{"t_j = u_j", "t_k = u_k"}}})
            .project({"coalesce(t_k, u_k) as k"})
            .localAggregation({"k"}, {"count(*) as cnt"})
            .fragment({.width = 4, .bucketedScans = 1})
            .gather()
            .build());
  }
}

TEST_F(BucketedExecutionTest, bucketedAggThenBroadcastJoin) {
  addBucketedTable("bc_orders", {"customer_id"}, 16);
  addUnbucketedTable(
      "bc_dim",
      ROW({{"customer_id", BIGINT()}, {"label", VARCHAR()}}),
      /*numRows=*/1'000);
  const auto logicalPlan = parseSelect(
      "SELECT x.customer_id, x.cnt, bc_dim.label FROM ("
      "  SELECT customer_id, COUNT(*) AS cnt FROM bc_orders "
      "  GROUP BY customer_id"
      ") x JOIN bc_dim ON x.customer_id = bc_dim.customer_id");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("bc_orders")
          .localAggregation({"customer_id"}, {"count(*)"})
          .hashJoinInner(matchScan("bc_dim").aliases({"bcid"}))
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("bc_orders")
          .localAggregation({"customer_id"}, {"count(*)"})
          .hashJoinInner(
              matchScan("bc_dim").aliases({"bcid"}).shuffle({"bcid"}))
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

TEST_F(BucketedExecutionTest, broadcastJoinThenBucketedAgg) {
  addBucketedTable("bj_orders", {"customer_id"}, 16);
  addUnbucketedTable(
      "bj_dim",
      ROW({{"amount", DOUBLE()}, {"label", VARCHAR()}}),
      /*numRows=*/1'000);
  const auto logicalPlan = parseSelect(
      "SELECT bj_orders.customer_id, COUNT(*) "
      "FROM bj_orders JOIN bj_dim ON bj_orders.amount = bj_dim.amount "
      "GROUP BY bj_orders.customer_id");
  // The join is on a non-bucket key but its build side is broadcast, so the
  // probe's rows stay put and the aggregation above still reads bj_orders by
  // its buckets.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("bj_orders")
          .hashJoinInner(matchScan("bj_dim"))
          .localAggregation({"customer_id"}, {"count(*)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("bj_orders")
          .hashJoinInner(matchScan("bj_dim").broadcast())
          .localAggregation({"customer_id"}, {"count(*)"})
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

// A GROUP BY on the bucket key over a join with an input that sits on one task
// (an UNNEST of a literal) broadcasts that input and reads the bucketed table
// by its buckets, so it needs no shuffle. Gathering the table onto the
// input's task would also avoid one, but loses the table's parallelism.
TEST_F(BucketedExecutionTest, groupByOverBroadcastJoin) {
  addBucketedTable("gb_orders", {"customer_id"}, 16);

  const std::string query =
      "SELECT customer_id, count(x) "
      "FROM gb_orders LEFT JOIN "
      "(SELECT x FROM UNNEST(SEQUENCE(1, 10000)) AS t(x)) "
      "ON CAST(amount AS BIGINT) = x "
      "GROUP BY customer_id";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("gb_orders")
          .project()
          .hashJoinLeft(matchValues().unnest())
          .localAggregation({"customer_id"}, {"count(e) as count"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("gb_orders")
          .project()
          .hashJoinLeft(matchValues().unnest().broadcast())
          .localAggregation({"customer_id"}, {"count(e) as count"})
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

// Same with the bucketed table's array column unnested before the join: the
// unnest keeps the table's rows in place, so the table is still read by its
// buckets.
TEST_F(BucketedExecutionTest, groupByOverUnnestJoin) {
  addBucketedTable(
      "gu_orders",
      {"customer_id"},
      16,
      ROW({{"customer_id", BIGINT()}, {"items", ARRAY(BIGINT())}}),
      /*numRows=*/1'000);

  const std::string query =
      "SELECT customer_id, count(x) "
      "FROM gu_orders CROSS JOIN UNNEST(items) AS u(item) LEFT JOIN "
      "(SELECT x FROM UNNEST(SEQUENCE(1, 10000)) AS t(x)) ON item = x "
      "GROUP BY customer_id";
  SCOPED_TRACE(query);
  const auto logicalPlan = parseSelect(query);

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("gu_orders")
          .unnest()
          .hashJoinLeft(matchValues().unnest())
          .localAggregation({"customer_id"}, {"count(e) as count"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("gu_orders")
          .unnest()
          .hashJoinLeft(matchValues().unnest().broadcast())
          .localAggregation({"customer_id"}, {"count(e) as count"})
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

TEST_F(BucketedExecutionTest, greedyBucketedWithDimensions) {
  constexpr int kNumDims = 20;

  std::vector<std::string> factColumns{"customer_id"};
  std::vector<TypePtr> factTypes{BIGINT()};
  for (int i = 0; i < kNumDims; ++i) {
    factColumns.push_back(fmt::format("dim_key_{}", i));
    factTypes.push_back(BIGINT());
  }
  auto factSchema = ROW(std::move(factColumns), std::move(factTypes));

  addBucketedTable("g_fact_a", {"customer_id"}, 128, factSchema);
  addBucketedTable("g_fact_b", {"customer_id"}, 128, factSchema);

  for (int i = 0; i < kNumDims; ++i) {
    addUnbucketedTable(
        fmt::format("g_dim_{}", i),
        ROW({{"d_id", BIGINT()}, {"d_val", VARCHAR()}}),
        100);
  }

  std::string sql =
      "SELECT g_fact_a.customer_id FROM g_fact_a JOIN g_fact_b "
      "ON g_fact_a.customer_id = g_fact_b.customer_id";
  for (int i = 0; i < kNumDims; ++i) {
    sql += fmt::format(
        " JOIN g_dim_{0} ON g_fact_a.dim_key_{0} = g_dim_{0}.d_id", i);
  }

  // The fact tables are read by their buckets in a fragment of full width.
  const auto plan = toDistributedPlan(parseSelect(sql));
  bool found = false;
  for (const auto& fragment : plan->stages()) {
    if (plan->scansOf(fragment.id).numGroupedScans() == 0) {
      continue;
    }
    EXPECT_EQ(fragment.type, velox::core::StageType::kFixed);
    EXPECT_EQ(fragment.numRemotePartitions, 4);
    found = true;
  }
  EXPECT_TRUE(found);
}

// Bucketings that cannot be copartitioned (gcd(16, 9) = 1) leave the join with
// no bucketed pairing to exploit.
TEST_F(BucketedExecutionTest, incompatibleBucketingOnManyWorkers) {
  addBucketedTable("s_incompat_a", {"customer_id"}, 16);
  addBucketedTable(
      "s_incompat_b",
      {"id"},
      9,
      ROW({{"id", BIGINT()}, {"name", VARCHAR()}}),
      100'000);

  const auto logicalPlan = parseSelect(
      "SELECT * FROM s_incompat_a JOIN s_incompat_b "
      "ON s_incompat_a.customer_id = s_incompat_b.id");

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("s_incompat_a")
          .hashJoinInner(matchScan("s_incompat_b"))
          .project()
          .build());

  // The original bucketings cannot be paired, so the smaller side is
  // repartitioned to the larger side's bucketing.
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("s_incompat_a")
          .hashJoinInner(matchScan("s_incompat_b")
                             .aliases({"customer_id"})
                             .shuffle({"customer_id"}))
          .project()
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

// Joining tables whose bucketings cannot be copartitioned plans on a single
// worker, as one ungrouped fragment.
TEST_F(BucketedExecutionTest, incompatibleBucketingOnOneWorker) {
  addBucketedTable("w1_t", {"customer_id"}, 16);
  addBucketedTable(
      "w1_u", {"id"}, 9, ROW({{"id", BIGINT()}, {"name", VARCHAR()}}), 100'000);

  auto plan = planVelox(
      parseSelect(
          "SELECT * FROM w1_t JOIN w1_u "
          "ON w1_t.customer_id = w1_u.id"),
      {.maxRemotePartitions = 1, .maxLocalPartitions = 4},
      optimizerOptions_);

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      plan.plan,
      matchScan("w1_t")
          .hashJoinInner(matchScan("w1_u"))
          .project()
          .notBucketed()
          .output(velox::core::StageType::kSingle)
          .build());
}

// Two tables bucketed on different members of a two-key join must not be
// treated as a co-bucketed pair: their buckets align on different columns, so
// co-locating them would put matching rows on different tasks.
TEST_F(BucketedExecutionTest, joinKeysMustCorrespondToBucketing) {
  const auto schema = ROW({{"k", BIGINT()}, {"j", BIGINT()}, {"v", DOUBLE()}});
  addBucketedTable("jk_t", {"k"}, 8, schema);
  addBucketedTable("jk_u", {"j"}, 8, schema);

  optimizerOptions_.syntacticJoinOrder = true;
  optimizerOptions_.broadcastSizeLimit = 0;
  const auto logicalPlan = parseSelect(
      "SELECT a.v AS a_v, b.v AS b_v FROM jk_t a JOIN jk_u b "
      "ON a.k = b.k AND a.j = b.j");

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("jk_t")
          .hashJoinInner(
              matchScan("jk_u").aliases({"k_0", "j_1", "v_2"}),
              {.keys = {{"k = k_0", "j = j_1"}}})
          .project({"v as a_v", "v_2 as b_v"})
          .build());

  // Keep one bucketing and move the other side onto the corresponding key.
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("jk_t")
          .hashJoinInner(
              matchScan("jk_u").aliases({"k_0", "j_1", "v_2"}).shuffle({"k_0"}),
              {.keys = {{"k = k_0", "j = j_1"}}})
          .project({"v as a_v", "v_2 as b_v"})
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

TEST_F(BucketedExecutionTest, joinKeepsBucketedSide) {
  addUnbucketedTable("mixed_t", ROW("a", BIGINT()));
  addUnbucketedTable("mixed_u", ROW("b", BIGINT()));
  addBucketedTable("mixed_w", {"k"}, 8, ROW("k", BIGINT()));

  optimizerOptions_.syntacticJoinOrder = true;
  optimizerOptions_.broadcastSizeLimit = 0;
  const auto logicalPlan = parseSelect(
      "SELECT * FROM mixed_t JOIN mixed_u ON a = b "
      "JOIN mixed_w ON a = k");

  // The second join keeps mixed_w's connector bucketing and moves the
  // unbucketed first join onto it.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchScan("mixed_t")
          .hashJoinInner(matchScan("mixed_u"), {.keys = {{"a = b"}}})
          .hashJoinInner(matchScan("mixed_w"), {.keys = {{"a = k"}}})
          .project({"a", "a as b", "a as k"})
          .build());

  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("mixed_t")
          .shuffle({"a"})
          .hashJoinInner(
              matchScan("mixed_u").shuffle({"b"}), {.keys = {{"a = b"}}})
          .shuffle({"a"})
          .hashJoinInner(matchScan("mixed_w"), {.keys = {{"a = k"}}})
          .project({"a", "a as b", "a as k"})
          .fragment({.width = 4, .bucketedScans = 1})
          .gather()
          .build());
}

// A join's keys are written in the query's order, its tables' bucketing in
// theirs. Two tables bucketed alike pair either way round.
TEST_F(BucketedExecutionTest, joinPairsWhateverOrderTheKeysAreWritten) {
  const auto schema = ROW({{"k", BIGINT()}, {"j", BIGINT()}, {"v", DOUBLE()}});
  addBucketedTable("ko_t", {"k", "j"}, 8, schema);
  addBucketedTable("ko_u", {"k", "j"}, 8, schema);

  optimizerOptions_.syntacticJoinOrder = true;
  SCOPE_EXIT {
    optimizerOptions_.syntacticJoinOrder = false;
  };
  const auto logicalPlan = parseSelect(
      "SELECT a.v, b.v FROM ko_t a JOIN ko_u b ON a.j = b.j AND a.k = b.k");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("ko_t").hashJoinInner(matchScan("ko_u")).project().build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("ko_t")
          .hashJoinInner(matchScan("ko_u"))
          .bucketed()
          .fragmentWidth(4)
          .gather()
          .project()
          .build());
}

// An aggregation above a broadcast join reaches through the join to read its
// probe grouped: the build is replicated, so probe rows stay where their
// buckets put them.
TEST_F(BucketedExecutionTest, aggregationOverBroadcastJoinOnProbe) {
  const auto schema = ROW({{"k", BIGINT()}, {"j", BIGINT()}, {"v", DOUBLE()}});
  addBucketedTable("ap_t", {"k"}, 8, schema, 1'000'000);
  addBucketedTable("ap_u", {"j"}, 2, schema, 1'000);

  const auto logicalPlan = parseSelect(
      "SELECT a.k, count(*) FROM ap_t a JOIN ap_u b ON a.j = b.j GROUP BY a.k");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchScan("ap_t")
          // The build is replicated, so reading it by its buckets would cap
          // its width for nothing.
          .hashJoinInner(matchScan("ap_u"))
          .localAggregation({"k"}, {"count(*)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchScan("ap_t")
          // The build is replicated, so reading it by its buckets would cap
          // its width for nothing.
          .hashJoinInner(matchScan("ap_u").notBucketed().broadcast())
          .localAggregation({"k"}, {"count(*)"})
          .bucketed()
          .fragmentWidth(4)
          .gather()
          .build());
}

// Renaming the bucket column does not cost the bucketing.
TEST_F(BucketedExecutionTest, bucketColumnRenamedByProjection) {
  const auto schema = ROW({{"k", BIGINT()}, {"j", BIGINT()}, {"v", DOUBLE()}});
  addBucketedTable("rn_t", {"k"}, 8, schema);

  const auto logicalPlan = parseSelect(
      "SELECT nk, count(*) FROM (SELECT k AS nk, v FROM rn_t) GROUP BY nk");
  auto matcher =
      matchScan("rn_t").localAggregation({"k"}, {"count(*)"}).project();
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matcher.bucketed().fragmentWidth(4).gather().build());
}

} // namespace
} // namespace facebook::axiom::optimizer
