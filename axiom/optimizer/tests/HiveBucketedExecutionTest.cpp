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

#include <fmt/ranges.h>
#include <gtest/gtest.h>
#include "axiom/connectors/hive/HiveConnectorMetadata.h"
#include "axiom/optimizer/tests/HiveQueriesTestBase.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

class HiveBucketedExecutionTest : public test::HiveQueriesTestBase {
 protected:
  static void SetUpTestCase() {
    test::HiveQueriesTestBase::SetUpTestCase();
    createTpchTables({velox::tpch::Table::TBL_CUSTOMER});
  }

  void TearDown() override {
    for (const auto& name : tablesToDrop_) {
      hiveMetadata().dropTableIfExists({kDefaultSchema, name});
    }
    tablesToDrop_.clear();
    HiveQueriesTestBase::TearDown();
  }

  // Creates a table bucketed on 'bucketedBy' into 'bucketCount' buckets,
  // populated by 'selectSql', and verifies the metadata reports 'bucketCount'.
  void createBucketedTable(
      std::string_view name,
      int32_t bucketCount,
      const std::vector<std::string>& bucketedBy,
      std::string_view selectSql) {
    tablesToDrop_.emplace_back(name);
    runCtas(
        fmt::format(
            "CREATE TABLE {} WITH (bucket_count = {}, bucketed_by = ARRAY['{}']) AS {}",
            name,
            bucketCount,
            fmt::join(bucketedBy, "', '"),
            selectSql));

    auto table = hiveMetadata().findTable({kDefaultSchema, std::string{name}});
    ASSERT_NE(table, nullptr);
    ASSERT_FALSE(table->layouts().empty());
    const auto* layout =
        table->primaryLayout()->as<connector::hive::HiveTableLayout>();
    ASSERT_NE(layout, nullptr);
    const auto partitionType = layout->partitionType();
    ASSERT_NE(partitionType, nullptr);
    EXPECT_EQ(partitionType->numPartitions(), bucketCount);
  }

  // Creates an unbucketed table populated by 'selectSql'.
  void createRegularTable(std::string_view name, std::string_view selectSql) {
    tablesToDrop_.emplace_back(name);
    runCtas(fmt::format("CREATE TABLE {} AS {}", name, selectSql));
  }

  std::vector<std::string> tablesToDrop_;
};

TEST_F(HiveBucketedExecutionTest, join) {
  createBucketedTable(
      "t", 16, {"c_nationkey"}, "SELECT c_custkey, c_nationkey FROM customer");
  createBucketedTable(
      "u",
      16,
      {"c_nationkey"},
      "SELECT DISTINCT c_nationkey, cast(c_nationkey as varchar) as label FROM customer");

  {
    auto logicalPlan =
        parseSelect("SELECT * FROM t, u WHERE t.c_nationkey = u.c_nationkey");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t").hashJoinInner(matchHiveScan("u")).project().build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("t")
            .hashJoinInner(matchHiveScan("u"))
            .bucketed()
            .fragmentWidth(4)
            .gather()
            .project()
            .build());
  }

  // RIGHT join: both sides stay co-bucketed in one fragment.
  {
    auto logicalPlan = parseSelect(
        "SELECT * FROM t RIGHT JOIN u ON t.c_nationkey = u.c_nationkey");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t").hashJoinRight(matchHiveScan("u")).project().build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("t")
            .hashJoinRight(matchHiveScan("u"))
            .bucketed()
            .fragmentWidth(4)
            .gather()
            .project()
            .build());
  }

  // FULL join: both sides stay co-bucketed in one fragment.
  {
    auto logicalPlan = parseSelect(
        "SELECT * FROM t FULL OUTER JOIN u ON t.c_nationkey = u.c_nationkey");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t").hashJoinFull(matchHiveScan("u")).project().build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("t")
            .hashJoinFull(matchHiveScan("u"))
            .bucketed()
            .fragmentWidth(4)
            .gather()
            .project()
            .build());
  }

  // LEFT join: both sides stay co-bucketed in one fragment.
  {
    auto logicalPlan = parseSelect(
        "SELECT * FROM t LEFT JOIN u ON t.c_nationkey = u.c_nationkey");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t").hashJoinLeft(matchHiveScan("u")).project().build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("t")
            .hashJoinLeft(matchHiveScan("u"))
            .bucketed()
            .fragmentWidth(4)
            .gather()
            .project()
            .build());
  }

  // Unbucketed right side is repartitioned by bucket into the bucketed join.
  createRegularTable(
      "w",
      "SELECT DISTINCT c_nationkey, cast(c_nationkey as varchar) as label FROM customer");
  auto logicalPlan =
      parseSelect("SELECT * FROM t, w WHERE t.c_nationkey = w.c_nationkey");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchHiveScan("t")
          .hashJoinInner(matchHiveScan("w").aliases({"w_nationkey"}))
          .project()
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchHiveScan("t")
          .hashJoinInner(matchHiveScan("w")
                             .aliases({"w_nationkey"})
                             .shuffle({"w_nationkey"}))
          .bucketed()
          .fragmentWidth(4)
          .gather()
          .project()
          .build());
}

TEST_F(HiveBucketedExecutionTest, rightJoinPartitioning) {
  createBucketedTable(
      "left_table",
      16,
      {"left_key"},
      "SELECT c_custkey, c_nationkey AS left_key FROM customer");
  createBucketedTable(
      "right_table",
      16,
      {"right_key"},
      "SELECT DISTINCT c_nationkey AS right_key FROM customer");
  createBucketedTable(
      "parent_table",
      16,
      {"parent_key"},
      "SELECT DISTINCT c_nationkey AS parent_key, "
      "  c_nationkey + 1 AS parent_value FROM customer");

  const auto logicalPlan = parseSelect(
      "SELECT right_key, count(*) "
      "FROM left_table RIGHT JOIN right_table "
      "  ON left_key = right_key "
      "LEFT JOIN parent_table "
      "  ON right_key = parent_key "
      "  AND (left_key IS NULL OR left_key < parent_value) "
      "GROUP BY right_key");

  // The extra predicate reads left_key from the first join, forcing the left
  // join to remain above the right join. Both joins and the aggregation can
  // then reuse the compatible bucket partitioning.
  auto matcher =
      matchHiveScan("left_table")
          .hashJoinRight(
              matchHiveScan("right_table"),
              {.keys = {{"left_key = right_key"}}})
          .hashJoinLeft(
              matchHiveScan("parent_table"),
              {.keys = {{"right_key = parent_key"}},
               .filter = "is_null(left_key) OR left_key < parent_value"})
          .localAggregation({"right_key"}, {"count(*) as count"});
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matcher.fragment({.width = 4, .bucketedScans = 3}).gather().build());
}

// An outer join between an unbucketed input and two compatibly bucketed inputs
// returns every matching row when the bucket counts differ.
TEST_F(HiveBucketedExecutionTest, joinRepartitionedAndBucketedInputs) {
  const auto tableQuery = [](std::string_view name, int32_t multiplier) {
    return fmt::format(
        "SELECT k AS {0}_key, k * {1} AS {0}_value "
        "FROM UNNEST(sequence(1, 16)) AS _(k)",
        name,
        multiplier);
  };
  createRegularTable("p", tableQuery("p", 10));
  createBucketedTable("b16", 16, {"b16_key"}, tableQuery("b16", 100));
  createBucketedTable("b8", 8, {"b8_key"}, tableQuery("b8", 1'000));
  optimizerOptions_.broadcastSizeLimit = 0;

  const auto logicalPlan = parseSelect(
      "SELECT b16_key, p_value, b8_value "
      "FROM p RIGHT JOIN b16 ON p_key = b16_key "
      "JOIN b8 ON b16_key = b8_key AND (p_key IS NULL OR p_value < b8_value)");

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan),
      matchHiveScan("p")
          .hashJoinRight(matchHiveScan("b16"), {.keys = {{"p_key = b16_key"}}})
          .hashJoinInner(
              matchHiveScan("b8"),
              {
                  .keys = {{"b16_key = b8_key"}},
                  .filter = "is_null(p_key) OR p_value < b8_value",
              })
          .project({"b16_key", "p_value", "b8_value"})
          .build());

  auto distributedPlan = planVelox(
      logicalPlan, {.maxRemotePartitions = 3, .maxLocalPartitions = 4});
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      distributedPlan.plan,
      matchHiveScan("p")
          .shuffle({"p_key"})
          .hashJoinRight(matchHiveScan("b16"), {.keys = {{"p_key = b16_key"}}})
          .hashJoinInner(
              matchHiveScan("b8"),
              {
                  .keys = {{"b16_key = b8_key"}},
                  .filter = "is_null(p_key) OR p_value < b8_value",
              })
          .project({"b16_key", "p_value", "b8_value"})
          .fragment({.width = 3, .bucketedScans = 2})
          .gather()
          .build());

  // TODO: Extend SqlTest to configure worker count and optimizer options, then
  // move this result check to bucketedExecution.sql.
  const auto expected = makeRowVector({
      makeFlatVector<int64_t>(16, [](vector_size_t row) { return row + 1; }),
      makeFlatVector<int64_t>(
          16, [](vector_size_t row) { return (row + 1) * 10; }),
      makeFlatVector<int64_t>(
          16, [](vector_size_t row) { return (row + 1) * 1'000; }),
  });
  runFragmentedPlan(distributedPlan).assertResults(expected);
}

TEST_F(HiveBucketedExecutionTest, semijoin) {
  createBucketedTable(
      "t", 16, {"c_nationkey"}, "SELECT c_custkey, c_nationkey FROM customer");
  createBucketedTable(
      "u",
      16,
      {"c_nationkey"},
      "SELECT DISTINCT c_nationkey FROM customer WHERE c_nationkey < 5");

  {
    auto logicalPlan = parseSelect(
        "SELECT c_custkey, c_nationkey FROM t "
        "WHERE c_nationkey IN (SELECT c_nationkey FROM u)");
    auto matcher =
        matchHiveScan("t").hashJoinLeftSemiFilter(matchHiveScan("u"));
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.bucketed().fragmentWidth(4).gather().build());
  }

  {
    auto logicalPlan = parseSelect(
        "SELECT c_custkey, c_nationkey FROM t "
        "WHERE c_nationkey NOT IN (SELECT c_nationkey FROM u)");
    // A bucketed existence side would confine a null key to one bucket, so the
    // null-aware anti join sends every task the whole existence side.
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t")
            .hashJoinAnti(
                matchHiveScan("u").aliases({"u_nationkey"}),
                {.nullAware = true})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("t")
            .hashJoinAnti(
                matchHiveScan("u")
                    .aliases({"u_nationkey"})
                    .partialAggregation({"u_nationkey"}, {})
                    .broadcast(),
                {.nullAware = true})
            .gather()
            .build());
  }
}

TEST_F(HiveBucketedExecutionTest, aggregation) {
  createBucketedTable("t", 16, {"c_nationkey"}, "SELECT * FROM customer");

  {
    auto logicalPlan =
        parseSelect("SELECT c_nationkey, count(*) FROM t GROUP BY 1");
    auto matcher = matchHiveScan("t").localAggregation(
        {"c_nationkey"}, {"count(*) as cnt"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.bucketed().fragmentWidth(4).gather().build());
  }

  // Composite grouping key that is a superset of the single bucket key.
  {
    auto logicalPlan = parseSelect(
        "SELECT c_nationkey, c_mktsegment, count(*) FROM t GROUP BY 1, 2");
    auto matcher = matchHiveScan("t").localAggregation(
        {"c_nationkey", "c_mktsegment"}, {"count(*) as cnt"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.bucketed().fragmentWidth(4).gather().build());
  }

  // Multiple aggregates over the bucket key.
  {
    auto logicalPlan = parseSelect(
        "SELECT c_nationkey, count(*), min(c_acctbal), max(c_acctbal) FROM t GROUP BY 1");
    auto matcher = matchHiveScan("t").localAggregation(
        {"c_nationkey"},
        {"count(*) as cnt", "min(c_acctbal) as mn", "max(c_acctbal) as mx"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.bucketed().fragmentWidth(4).gather().build());
  }

  // The input is bucketed on the grouping key, so the DISTINCT aggregate runs
  // as one aggregation where the rows are read.
  {
    auto logicalPlan = parseSelect(
        "SELECT c_nationkey, count(DISTINCT c_mktsegment) FROM t "
        "GROUP BY c_nationkey");
    auto matcher =
        matchHiveScan("t")
            .localPartition({"c_nationkey"})
            .singleAggregation(
                {"c_nationkey"}, {"count(DISTINCT c_mktsegment) as cnt"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.bucketed().fragmentWidth(4).gather().build());
  }

  // HAVING becomes a Filter above the aggregation.
  {
    auto logicalPlan = parseSelect(
        "SELECT c_nationkey, count(*) AS cnt FROM t GROUP BY 1 HAVING count(*) > 100");
    auto matcher = matchHiveScan("t")
                       .localAggregation({"c_nationkey"}, {"count(*) as cnt"})
                       .filter("cnt > 100");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.bucketed().fragmentWidth(4).gather().build());
  }

  // Non-bucket grouping key falls through to partial (bucketed) + final
  // (repartitioned) aggregation across two fragments.
  {
    auto logicalPlan =
        parseSelect("SELECT c_mktsegment, count(*) FROM t GROUP BY 1");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t")
            .localAggregation({"c_mktsegment"}, {"count(*)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("t")
            // The grouping keys are not the table's bucket keys, so nothing
            // reads it grouped.
            .notBucketed()
            .distributedAggregation({"c_mktsegment"}, {"count(*)"})
            .gather()
            .build());
  }
}

TEST_F(HiveBucketedExecutionTest, singleBucket) {
  createBucketedTable("t", 1, {"c_nationkey"}, "SELECT * FROM customer");

  auto logicalPlan =
      parseSelect("SELECT c_nationkey, count(*) FROM t GROUP BY 1");
  // One bucket holds every row, so pairing rows by it co-locates nothing. The
  // table is read plainly and the aggregation shuffles, spreading it over the
  // workers rather than running it on one task.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchHiveScan("t")
          .localAggregation({"c_nationkey"}, {"count(*) as cnt"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchHiveScan("t")
          .notBucketed()
          .distributedAggregation({"c_nationkey"}, {"count(*) as cnt"})
          .fragmentWidth(4)
          .gather()
          .build());
}

TEST_F(HiveBucketedExecutionTest, joinDifferentBucketCounts) {
  // 8 divides 16, so the 16-bucket and 8-bucket sides share a compatible
  // bucketing and co-fragment without a shuffle.
  createBucketedTable(
      "t16",
      16,
      {"c_nationkey"},
      "SELECT c_custkey, c_nationkey FROM customer");
  createBucketedTable(
      "t8",
      8,
      {"c_nationkey"},
      "SELECT DISTINCT c_nationkey, cast(c_nationkey as varchar) as label FROM customer");

  auto logicalPlan = parseSelect(
      "SELECT * FROM t16, t8 WHERE t16.c_nationkey = t8.c_nationkey");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchHiveScan("t16")
          .hashJoinInner(matchHiveScan("t8"))
          .project()
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchHiveScan("t16")
          .hashJoinInner(matchHiveScan("t8"))
          .bucketed()
          .fragmentWidth(4)
          .gather()
          .project()
          .build());
}

TEST_F(HiveBucketedExecutionTest, compositeBucketKeys) {
  createBucketedTable(
      "t", 16, {"c_nationkey", "c_mktsegment"}, "SELECT * FROM customer");

  // Grouping by all bucket keys co-fragments.
  {
    auto logicalPlan = parseSelect(
        "SELECT c_nationkey, c_mktsegment, count(*) FROM t GROUP BY 1, 2");
    auto matcher = matchHiveScan("t").localAggregation(
        {"c_nationkey", "c_mktsegment"}, {"count(*) as cnt"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matcher.bucketed().fragmentWidth(4).gather().build());
  }

  // Grouping by a strict subset of the bucket keys needs a reshuffle: partial
  // aggregation in the bucketed fragment, final aggregation after.
  {
    auto logicalPlan =
        parseSelect("SELECT c_nationkey, count(*) FROM t GROUP BY 1");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t")
            .localAggregation({"c_nationkey"}, {"count(*)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("t")
            // The grouping keys are not the table's bucket keys, so nothing
            // reads it grouped.
            .notBucketed()
            .distributedAggregation({"c_nationkey"}, {"count(*)"})
            .gather()
            .build());
  }
}

TEST_F(HiveBucketedExecutionTest, widthClampsToNumWorkers) {
  // 8 buckets, 5 workers: fragment width clamps to 5.
  createBucketedTable(
      "t", 8, {"c_nationkey"}, "SELECT c_custkey, c_nationkey FROM customer");

  {
    auto logicalPlan =
        parseSelect("SELECT c_nationkey, count(*) FROM t GROUP BY 1");
    auto matcher = matchHiveScan("t").localAggregation(
        {"c_nationkey"}, {"count(*) as cnt"});
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan, 5),
        matcher.bucketed().fragmentWidth(5).gather().build());
  }

  createRegularTable(
      "u",
      "SELECT DISTINCT c_nationkey, cast(c_nationkey as varchar) as label FROM customer");

  {
    auto logicalPlan =
        parseSelect("SELECT * FROM t, u WHERE t.c_nationkey = u.c_nationkey");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t")
            .hashJoinInner(matchHiveScan("u").aliases({"u_nationkey"}))
            .project()
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan, 5),
        matchHiveScan("t")
            .hashJoinInner(matchHiveScan("u")
                               .aliases({"u_nationkey"})
                               .shuffle({"u_nationkey"}))
            .bucketed()
            .fragmentWidth(5)
            .gather()
            .project()
            .build());
  }
}

TEST_F(HiveBucketedExecutionTest, copartitionedJoinIndivisibleWorkers) {
  // 3 workers divide neither bucket count (16, 8); the co-bucketed join must
  // still return all matching rows.
  createBucketedTable(
      "t", 16, {"c_nationkey"}, "SELECT c_custkey, c_nationkey FROM customer");
  createBucketedTable(
      "u",
      8,
      {"c_nationkey"},
      "SELECT DISTINCT c_nationkey, cast(c_nationkey AS varchar) AS label FROM customer");

  auto logicalPlan =
      parseSelect("SELECT * FROM t, u WHERE t.c_nationkey = u.c_nationkey");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchHiveScan("t").hashJoinInner(matchHiveScan("u")).project().build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan, 3),
      matchHiveScan("t")
          .hashJoinInner(matchHiveScan("u"))
          .bucketed()
          .fragmentWidth(3)
          .gather()
          .project()
          .build());
}

// A vector search runs where the rows of its index table are: the index table
// is bucketed by cluster_id, and each query's clusters are sent to the workers
// holding their buckets. A worker skips the files of the buckets that hold no
// probed cluster.
TEST_F(HiveBucketedExecutionTest, vectorSearch) {
  // Dropping the table drops its index's tables too.
  tablesToDrop_.emplace_back("t");
  runCreateTable(
      "CREATE TABLE t ("
      "   id BIGINT, "
      "   embedding ARRAY(REAL), "
      "   ds VARCHAR, "
      "   VECTOR INDEX i (embedding) KEY (id) WITH ("
      "       distance_metric = 'cosine', "
      "       index_type = 'flat', "
      "       num_clusters = 16, "
      "       dimension = 2, "
      "       bucket_count = 4)) "
      "WITH (partitioned_by = ARRAY['ds'])");

  // 64 unit vectors, evenly spaced around the circle.
  runVelox(parseInsert(
      "INSERT INTO t "
      "SELECT x, "
      "    ARRAY[CAST(cos(radians(x * 5.625)) AS REAL), "
      "        CAST(sin(radians(x * 5.625)) AS REAL)], "
      "    'a' "
      "FROM UNNEST(sequence(0, 63)) AS _(x)"));
  refreshVectorIndex("REFRESH VECTOR INDEX i ON t WHERE ds = 'a'");

  // The 16 clusters are in 4 buckets.
  const auto* indexLayout = hiveMetadata()
                                .findTable({kDefaultSchema, "t__i__index"})
                                ->primaryLayout()
                                ->as<connector::hive::HiveTableLayout>();
  ASSERT_EQ(indexLayout->numBuckets(), 4);

  // The query is point 0, so the cluster it probes holds it.
  createRegularTable(
      "queries", "SELECT ARRAY[REAL '1', REAL '0'] AS embedding");
  const auto search = parseSelect(
      "SELECT id "
      "FROM TABLE(vector_search("
      "   queries => TABLE(SELECT embedding FROM queries), "
      "   corpus => TABLE(SELECT * FROM t WHERE ds = 'a'), "
      "   embeddings => DESCRIPTOR(embedding), "
      "   metric => 'cosine', "
      "   k => 1, "
      "   hints => MAP(ARRAY['num_probes'], ARRAY['1'])))");

  // Matches the search, capturing the id of the index table's scan in
  // 'indexScanId'. The queries are assigned to their nearest cluster where the
  // codec table is read, then searched against the cluster's local indexes.
  // With 'distributed', the queries go to every worker reading the codec table,
  // and each assignment goes to the worker holding its cluster's bucket.
  const auto matchSearch = [&](bool distributed,
                               core::PlanNodeId& indexScanId) {
    auto matcher = core::PlanMatcherBuilder()
                       .tableScan(
                           "t__i__index",
                           [&](const core::PlanNodePtr& node) {
                             indexScanId = node->id();
                           })
                       .aliases(
                           {"index_codec_id",
                            "index_cluster_id",
                            "local_index",
                            "index_ds"})
                       .vectorSearchJoin(
                           matchHiveScan("t__i__codecs")
                               .aliases({"codec", "codec_id", "ds"})
                               .vectorSearchJoin(
                                   matchHiveScan("queries")
                                       .aliases({"embedding"})
                                       .assignUniqueId("query_id")
                                       .broadcastIf(distributed),
                                   core::JoinType::kInner,
                                   {},
                                   "embedding",
                                   "codec",
                                   1)
                               .aliases(
                                   {"embedding",
                                    "query_id",
                                    "codec_id",
                                    "ds",
                                    "cluster_id"})
                               .shuffleIf(distributed, {"cluster_id"}),
                           core::JoinType::kInner,
                           {"index_ds = ds",
                            "index_codec_id = codec_id",
                            "index_cluster_id = cluster_id"},
                           "embedding",
                           "local_index",
                           1)
                       .aliases({"query_id", "id", "score"});
    if (distributed) {
      matcher.partialTopNRowNumber({"query_id"}, {"score DESC"}, 1)
          .fragment({.width = 4, .bucketedScans = 1})
          .shuffle({"query_id"})
          .localPartition({"query_id"});
    }
    matcher.topNRowNumber({"query_id"}, {"score DESC"}, 1, /*rankColumn=*/false)
        .project({"id"});
    return matcher;
  };

  // One worker reads every bucket, and skips the files of the 3 whose clusters
  // no query probes.
  {
    core::PlanNodeId indexScanId;
    auto plan =
        planVelox(search, {.maxRemotePartitions = 1, .maxLocalPartitions = 1});
    ASSERT_EQ(plan.plan->stages().size(), 1);
    AXIOM_ASSERT_PLAN(
        plan.plan->stages().at(0).plan,
        matchSearch(/*distributed=*/false, indexScanId).build());
    const auto result = runFragmentedPlan(plan);
    EXPECT_EQ(result.getOnlyResult<int64_t>(), 0);
    const auto stats = result.planNodeStats(indexScanId);
    EXPECT_EQ(stats.customSum("processedSplits"), 1);
    EXPECT_EQ(stats.customSum("skippedSplits"), 3);
  }

  // Each worker is assigned one bucket, and gets the queries of its clusters.
  // Only the worker whose bucket holds the probed cluster reads its file; the
  // others get no queries and read nothing.
  {
    core::PlanNodeId indexScanId;
    auto plan = planVelox(search);
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        plan.plan,
        matchSearch(/*distributed=*/true, indexScanId).gather().build());
    const auto result = runFragmentedPlan(plan);
    EXPECT_EQ(result.getOnlyResult<int64_t>(), 0);
    const auto stats = result.planNodeStats(indexScanId);
    EXPECT_EQ(stats.customSum("processedSplits"), 1);
    EXPECT_FALSE(stats.hasCustomStat("skippedSplits"));
  }
}

TEST_F(HiveBucketedExecutionTest, unionall) {
  createBucketedTable(
      "t", 16, {"c_nationkey"}, "SELECT c_nationkey, c_custkey FROM customer");
  createBucketedTable(
      "u", 16, {"c_custkey"}, "SELECT c_nationkey, c_custkey FROM customer");

  auto logicalPlan = parseSelect(
      "SELECT c_nationkey, count(*) FROM ("
      "  SELECT c_nationkey FROM t"
      "  UNION ALL"
      "  SELECT c_custkey AS c_nationkey FROM u"
      ") GROUP BY 1");
  // Each leg contributes its own bucket column as the union key (t:
  // c_nationkey, u: c_custkey), and they hash identically, so the legs
  // co-bucket and the aggregation needs no shuffle.
  auto matcher = matchHiveScan("t")
                     .localPartition(matchHiveScan("u").project())
                     .localAggregation({"c_nationkey"}, {"count(*)"});
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4), matcher.build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matcher.fragment({.width = 4, .bucketedScans = 2}).gather().build());
}

// A join between tables whose bucket counts coarsen to different widths runs
// on one side's buckets; everything else joining it is shuffled onto them.
TEST_F(HiveBucketedExecutionTest, bucketCountsThatScaleDifferently) {
  createBucketedTable(
      "t", 16, {"c_nationkey"}, "SELECT c_custkey, c_nationkey FROM customer");
  createBucketedTable(
      "u",
      2,
      {"c_nationkey"},
      "SELECT DISTINCT c_nationkey, "
      "rpad(cast(c_nationkey AS varchar), 100, 'x') AS label FROM customer");
  createRegularTable("v", "SELECT c_custkey, c_nationkey FROM customer");

  // The unbucketed table is shuffled onto the wider table's buckets.
  {
    const auto logicalPlan = parseSelect(
        "SELECT t.c_custkey, u.label, count(*) FROM t, u, v "
        "WHERE t.c_nationkey = u.c_nationkey AND t.c_nationkey = v.c_nationkey "
        "GROUP BY t.c_custkey, u.label");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("t")
            .hashJoinInner(matchHiveScan("u").aliases({"uk"}))
            .hashJoinInner(matchHiveScan("v").aliases({"vk"}))
            .localAggregation({"c_custkey", "label"}, {"count(*)"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("t")
            .hashJoinInner(matchHiveScan("u").aliases({"uk"}).shuffle({"uk"}))
            .hashJoinInner(matchHiveScan("v").aliases({"vk"}).shuffle({"vk"}))
            .fragment({.width = 4, .bucketedScans = 1})
            .distributedAggregation({"c_custkey", "label"}, {"count(*)"})
            .gather()
            .build());
  }

  // Aggregating the wider table first keeps its width; the result is then
  // shuffled onto the narrower table's buckets.
  {
    const auto logicalPlan = parseSelect(
        "SELECT x.c_nationkey, x.cnt, u.label FROM "
        "(SELECT c_nationkey, count(*) AS cnt FROM t GROUP BY c_nationkey) x, u "
        "WHERE x.c_nationkey = u.c_nationkey");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
        matchHiveScan("u")
            .hashJoinInner(matchHiveScan("t").localAggregation(
                {"c_nationkey"}, {"count(*)"})

                               )
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(logicalPlan),
        matchHiveScan("u")
            .hashJoinInner(matchHiveScan("t")
                               .localAggregation({"c_nationkey"}, {"count(*)"})
                               .fragment({.width = 4, .bucketedScans = 1})
                               .shuffle({"c_nationkey"}))
            .fragment({.width = 2, .bucketedScans = 1})
            .gather()
            .build());
  }
}

// A union of a bucketed and an unbucketed leg cannot be read by buckets: the
// unbucketed leg has none, so the union has none either.
TEST_F(HiveBucketedExecutionTest, unionAllWithUnbucketedLeg) {
  createBucketedTable(
      "t", 16, {"c_nationkey"}, "SELECT c_nationkey, c_custkey FROM customer");
  createRegularTable("u", "SELECT c_nationkey, c_custkey FROM customer");

  const auto logicalPlan = parseSelect(
      "SELECT c_nationkey, count(*) FROM ("
      "  SELECT c_nationkey FROM t"
      "  UNION ALL"
      "  SELECT c_nationkey FROM u"
      ") GROUP BY 1");
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(logicalPlan, /*numDrivers=*/4),
      matchHiveScan("t")
          .localPartition(matchHiveScan("u").project())
          .localAggregation({"c_nationkey"}, {"count(*)"})
          .build());
  AXIOM_ASSERT_DISTRIBUTED_PLAN(
      toDistributedPlan(logicalPlan),
      matchHiveScan("t")
          .localPartition(matchHiveScan("u").project())
          .notBucketed()
          .distributedAggregation({"c_nationkey"}, {"count(*)"})
          .gather()
          .build());
}

} // namespace
} // namespace facebook::axiom::optimizer
