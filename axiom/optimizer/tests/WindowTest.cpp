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

#include "axiom/optimizer/tests/QueryTestBase.h"

#include <fmt/format.h>

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;

class WindowTest : public test::QueryTestBase {
 protected:
  velox::core::PlanNodePtr toSingleNodePlan(
      std::string_view sql,
      int32_t numDrivers = 1) {
    auto logicalPlan = parseSelect(sql);
    return QueryTestBase::toSingleNodePlan(logicalPlan, numDrivers);
  }

  MultiFragmentPlanPtr toDistributedPlan(std::string_view sql) {
    auto logicalPlan = parseSelect(sql);
    return planVelox(logicalPlan).plan;
  }
};

TEST_F(WindowTest, singleFunction) {
  // No extra columns to drop, so no final project.
  auto plan = toSingleNodePlan(
      "SELECT n_name, row_number() OVER (ORDER BY n_name) as rn "
      "FROM nation");

  auto matcher = matchScan("nation")
                     .window({"row_number() OVER (ORDER BY n_name)"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, partitionBy) {
  // Project drops unused columns (n_nationkey).
  auto plan = toSingleNodePlan(
      "SELECT n_name, n_regionkey, "
      "sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name) as s "
      "FROM nation");

  auto matcher =
      matchScan("nation")
          .window(
              {"sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name) as s"})
          .project({"n_name", "n_regionkey", "s"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, constantKeysAfterJoin) {
  for (const auto& [windowClause, expectedWindow] : {
           std::pair{
               "PARTITION BY n.n_regionkey",
               "sum(n_nationkey) OVER () as total"},
           std::pair{
               "ORDER BY n.n_regionkey, n.n_nationkey",
               "sum(n_nationkey) OVER (ORDER BY n_nationkey) as total"},
       }) {
    const std::string query = fmt::format(
        "SELECT n.n_nationkey, sum(n.n_nationkey) OVER ({}) AS total "
        "FROM nation n JOIN (VALUES BIGINT '1') v(k) "
        "ON n.n_regionkey = v.k",
        windowClause);
    SCOPED_TRACE(query);

    auto plan = toSingleNodePlan(query);
    auto matcher = matchScan("nation")
                       .filter("n_regionkey = 1")
                       .project({"n_nationkey"})
                       .window({expectedWindow})
                       .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_F(WindowTest, multipleFunctionsSameSpec) {
  // Multiple window functions with the same partition/order spec should be
  // grouped into a single Window operator.
  {
    SCOPED_TRACE("Same partition and order keys");
    auto plan = toSingleNodePlan(
        "SELECT n_name, "
        "row_number() OVER (PARTITION BY n_regionkey ORDER BY n_name) as rn, "
        "sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name) as s "
        "FROM nation");

    auto matcher =
        matchScan("nation")
            .window(
                {"row_number() OVER (PARTITION BY n_regionkey ORDER BY n_name)",
                 "sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name)"})
            .project()
            .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // A literal partition key changes no result, so it does not separate
  // windows either.
  {
    SCOPED_TRACE("Literal partition key");
    auto plan = toSingleNodePlan(
        "SELECT sum(n_nationkey) OVER (PARTITION BY 1) AS s, "
        "count(*) OVER () AS c "
        "FROM nation");

    auto matcher =
        matchScan("nation")
            .window({"sum(n_nationkey) OVER () as s", "count() OVER () as c"})
            .project({"s", "c"})
            .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }

  // A RANGE frame that measures a bound on its ORDER BY key keeps the key even
  // when it equals a partition key, under a column of its own, so its window
  // forms its own group.
  {
    SCOPED_TRACE("RANGE frame with a boundary value");
    auto plan = toSingleNodePlan(
        "SELECT "
        "sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_regionkey "
        "  RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS s, "
        "count(*) OVER (PARTITION BY n_regionkey ORDER BY n_regionkey) AS c "
        "FROM nation");

    auto matcher =
        matchScan("nation")
            .project({
                "n_nationkey",
                "n_regionkey",
                "n_regionkey - 1 as frameStart",
                "n_regionkey as k",
            })
            .window(
                {"sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY k "
                 "RANGE BETWEEN frameStart PRECEDING AND CURRENT ROW) as s"})
            .project({"n_regionkey", "s"})
            .window({"count() OVER (PARTITION BY n_regionkey) as c"})
            .project({"s", "c"})
            .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

TEST_F(WindowTest, stackedWindows) {
  // Window functions from stacked projects (inner subquery + outer window)
  // merge into the same DT when the outer window doesn't reference the inner
  // window's output. The two windows have different specs (ORDER BY vs none),
  // so they produce separate Window operators.
  auto plan = toSingleNodePlan(
      "SELECT n_name, rn, s FROM ("
      "  SELECT n_name, n_nationkey, "
      "    row_number() OVER (ORDER BY n_name) as rn, "
      "    sum(n_nationkey) OVER () as s "
      "  FROM nation"
      ")");

  auto matcher = matchScan("nation")
                     .window({"row_number() OVER (ORDER BY n_name)"})
                     .window({"sum(n_nationkey) OVER ()"})
                     .project({"n_name", "rn", "s"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, stackedWindowsSameSpec) {
  // Window functions from stacked projects with the same spec are combined
  // into a single Window operator.
  auto plan = toSingleNodePlan(
      "SELECT n_name, rn, s FROM ("
      "  SELECT n_name, n_nationkey, "
      "    row_number() OVER (ORDER BY n_name) as rn, "
      "    sum(n_nationkey) OVER (ORDER BY n_name) as s "
      "  FROM nation"
      ")");

  auto matcher = matchScan("nation")
                     .window(
                         {"row_number() OVER (ORDER BY n_name)",
                          "sum(n_nationkey) OVER (ORDER BY n_name)"})
                     .project({"n_name", "rn", "s"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, differentPartitionKeys) {
  // Window functions with different partition keys produce separate Window
  // operators.
  auto plan = toSingleNodePlan(
      "SELECT n_name, "
      "row_number() OVER (PARTITION BY n_regionkey ORDER BY n_name) as rn, "
      "sum(n_nationkey) OVER (ORDER BY n_name) as s "
      "FROM nation");

  // First project drops n_regionkey (not needed by second window).
  // Second project drops n_nationkey (not in SELECT).
  auto matcher =
      matchScan("nation")
          .window(
              {"row_number() OVER (PARTITION BY n_regionkey ORDER BY n_name)"})
          .project({"n_nationkey", "n_name", "rn"})
          .window({"sum(n_nationkey) OVER (ORDER BY n_name)"})
          .project({"n_name", "rn", "s"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, differentOrderTypes) {
  // Window functions with same order keys but different sort orders (ASC vs
  // DESC) must produce separate Window operators.
  auto plan = toSingleNodePlan(
      "SELECT n_name, "
      "row_number() OVER (PARTITION BY n_regionkey ORDER BY n_name ASC) as rn, "
      "sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name DESC) as s "
      "FROM nation");

  auto matcher =
      matchScan("nation")
          .window(
              {"row_number() OVER (PARTITION BY n_regionkey ORDER BY n_name ASC)"})
          .window(
              {"sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name DESC)"})
          .project({"n_name", "rn", "s"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, frameBounds) {
  // A constant frame bound stays a literal in the frame; nothing precomputes
  // it into a column.
  auto plan = toSingleNodePlan(
      "SELECT n_name, "
      "sum(n_nationkey) OVER ("
      "  PARTITION BY n_regionkey ORDER BY n_name "
      "  ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"
      ") as s "
      "FROM nation");

  auto matcher =
      matchScan("nation")
          .window(
              {"sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name "
               "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"})
          .project()
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, expressionFrameBounds) {
  // Precompute projection materializes expression frame bounds.
  auto plan = toSingleNodePlan(
      "SELECT n_name, "
      "sum(n_nationkey) OVER ("
      "  PARTITION BY n_regionkey ORDER BY n_name "
      "  ROWS BETWEEN n_regionkey PRECEDING AND n_regionkey + 1 FOLLOWING"
      ") as s "
      "FROM nation");

  // Precompute project materializes expression frame bounds. Use aliases to
  // capture the auto-generated column names for symbol propagation.
  auto matcher =
      matchScan("nation")
          .project({
              "n_nationkey",
              "n_name",
              "n_regionkey",
              "n_regionkey + 1 as frameEnd",
          })
          .window(
              {"sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name "
               "ROWS BETWEEN n_regionkey PRECEDING AND frameEnd FOLLOWING)"})
          .project()
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, expressionInputs) {
  // All inputs to window function are expressions: function args, partition
  // keys, sorting keys, frame start and end. Partition key and frame end share
  // the expression n_regionkey + 1 which is computed once.
  auto plan = toSingleNodePlan(
      "SELECT n_name, "
      "sum(n_nationkey * 2) OVER ("
      "  PARTITION BY n_regionkey + 1 ORDER BY upper(n_name) "
      "  ROWS BETWEEN n_regionkey PRECEDING AND n_regionkey + 1 FOLLOWING"
      ") as s "
      "FROM nation");

  // The expression n_regionkey + 1 appears once in the precompute project,
  // shared by the partition key and the frame end. Use aliases to capture
  // auto-generated names for symbol propagation.
  auto matcher =
      matchScan("nation")
          .project({
              "n_name",
              "n_regionkey",
              "n_nationkey * 2 as sumArg",
              "n_regionkey + 1 as partKey",
              "upper(n_name) as orderKey",
          })
          .window({"sum(sumArg) OVER (PARTITION BY partKey ORDER BY orderKey "
                   "ROWS BETWEEN n_regionkey PRECEDING AND partKey FOLLOWING)"})
          .project({"n_name", "s"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A window stores its input rows, and on several workers a shuffle sends them
// to it. A fixed-width value or a subfield of a variable-width column, computed
// below the window, stays computed below it, so the shuffle and the window
// carry the value. Any other value is computed above the window, which carries
// the columns it reads.
TEST_F(WindowTest, narrowInputs) {
  testConnector_->addTable(
      "t",
      ROW({
          {"k", BIGINT()},
          {"x", BIGINT()},
          {"m", MAP(BIGINT(), ARRAY(BIGINT()))},
      }));

  // A fixed-width value and a subfield: the window carries 'a' and 'b'.
  {
    const auto query =
        "SELECT a, b, lead(x) OVER (PARTITION BY k ORDER BY x) AS y "
        "FROM (SELECT k, x, cardinality(m) AS a, m[1] AS b FROM t)";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("t")
            .project({"k", "x", "cardinality(m) as a", "m[1] as b"})
            .window({"lead(x) OVER (PARTITION BY k ORDER BY x) as y"})
            .project({"a", "b", "y"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(query),
        matchScan("t")
            .project({"k", "x", "cardinality(m) as a", "m[1] as b"})
            .shuffle({"k"})
            .localPartition({"k"})
            .window({"lead(x) OVER (PARTITION BY k ORDER BY x) as y"})
            .project({"a", "b", "y"})
            .gather()
            .build());
  }

  // Values computed above the window, which carries 'm' and 'x':
  // - 'a' can be wider than 'm';
  // - 'b' reads only fixed-width columns;
  // - 'c' is narrow, but 'a' still reads 'm'.
  {
    const auto query =
        "SELECT a, b, c, lead(x) OVER (PARTITION BY k ORDER BY x) AS y "
        "FROM (SELECT k, x, repeat(m, 3) AS a, x + 1 AS b, cardinality(m) AS c FROM t)";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("t")
            .window({"lead(x) OVER (PARTITION BY k ORDER BY x) as y"})
            .project(
                {"repeat(m, 3) as a", "x + 1 as b", "cardinality(m) as c", "y"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(query),
        matchScan("t")
            .shuffle({"k"})
            .localPartition({"k"})
            .window({"lead(x) OVER (PARTITION BY k ORDER BY x) as y"})
            .project(
                {"repeat(m, 3) as a", "x + 1 as b", "cardinality(m) as c", "y"})
            .gather()
            .build());
  }

  // 'a' is narrow and is also the window's order key: the window carries
  // 'a' in place of 'm'.
  {
    const auto query =
        "SELECT a, lead(x) OVER (PARTITION BY k ORDER BY a) AS y "
        "FROM (SELECT k, x, cardinality(m) AS a FROM t)";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("t")
            .project({"k", "x", "cardinality(m) as a"})
            .window({"lead(x) OVER (PARTITION BY k ORDER BY a) as y"})
            .project({"a", "y"})
            .build());
  }

  // The window's order key 's' is computed from 'm'. The window computes it
  // below and stores its value, so 'm' drops and the window carries 'a' and
  // 's'.
  {
    const auto query =
        "SELECT a, lead(x) OVER (PARTITION BY k ORDER BY s) AS y "
        "FROM ("
        "  SELECT k, x, cardinality(m) AS a, array_join(map_keys(m), ',') AS s "
        "  FROM t"
        ")";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("t")
            .project(
                {"k",
                 "x",
                 "cardinality(m) as a",
                 "array_join(map_keys(m), ',') as s"})
            .window({"lead(x) OVER (PARTITION BY k ORDER BY s) as y"})
            .project({"a", "y"})
            .build());
  }

  // 'a' is narrow, but the window function reads 'm', so the window carries
  // 'm' and 'a' is computed above it.
  {
    const auto query =
        "SELECT a, f "
        "FROM ("
        "  SELECT a, first_value(m) OVER (PARTITION BY k ORDER BY x) AS f "
        "  FROM (SELECT k, x, m, cardinality(m) AS a FROM t)"
        ")";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("t")
            .window({"first_value(m) OVER (PARTITION BY k ORDER BY x) as f"})
            .project({"cardinality(m) as a", "f"})
            .build());
  }
}

// A filter on a rank keeps up to a number of rows per partition, which can be
// most of the rows. A narrow value computed below the filter stays below it,
// so the filter and its shuffle carry the value in place of the wide column.
TEST_F(WindowTest, rankFilterOverNarrowValues) {
  testConnector_->addTable(
      "t",
      ROW({
          {"k", BIGINT()},
          {"x", BIGINT()},
          {"m", MAP(BIGINT(), ARRAY(BIGINT()))},
      }));

  {
    const auto query =
        "SELECT a, r "
        "FROM ("
        "  SELECT a, row_number() OVER (PARTITION BY k ORDER BY x) AS r "
        "  FROM (SELECT k, x, cardinality(m) AS a FROM t)"
        ") "
        "WHERE r <= 2";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("t")
            .project({"k", "x", "cardinality(m) as a"})
            .topNRowNumber({"k"}, {"x"}, 2)
            .project({"a", "r"})
            .build());

    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(query),
        matchScan("t")
            .project({"k", "x", "cardinality(m) as a"})
            .partialTopNRowNumber({"k"}, {"x"}, 2)
            .shuffle({"k"})
            .localPartition({"k"})
            .topNRowNumber({"k"}, {"x"}, 2)
            .project({"a", "r"})
            .gather()
            .build());
  }

  {
    const auto query =
        "SELECT a, r "
        "FROM ("
        "  SELECT a, row_number() OVER (PARTITION BY k) AS r "
        "  FROM (SELECT k, cardinality(m) AS a FROM t)"
        ") "
        "WHERE r <= 2";
    SCOPED_TRACE(query);

    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("t")
            .project({"k", "cardinality(m) as a"})
            .rowNumber({"k"}, 2)
            .project({"a", "r"})
            .build());
  }
}

TEST_F(WindowTest, windowAfterFilter) {
  auto plan = toSingleNodePlan(
      "SELECT n_name, "
      "row_number() OVER (ORDER BY n_name) as rn "
      "FROM nation WHERE n_regionkey = 1");

  // Project drops n_regionkey after filter (not needed by the window).
  auto matcher = matchScan("nation")
                     .filter("n_regionkey = 1")
                     .project({"n_name"})
                     .window({"row_number() OVER (ORDER BY n_name)"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, filterOnWindowOutput) {
  // Filter on a non-ranking window function output forces a DT boundary.
  // The filter stays because sum() is not a ranking function.
  auto plan = toSingleNodePlan(
      "SELECT * FROM ("
      "  SELECT n_name, sum(n_regionkey) OVER (ORDER BY n_name) as s "
      "  FROM nation"
      ") WHERE s > 10");

  auto matcher = matchScan("nation")
                     .window({"sum(n_regionkey) OVER (ORDER BY n_name) as s"})
                     .filter("s > 10")
                     .project({"n_name", "s"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, windowOnWindowInArgs) {
  // Window function that references another window function's output in its
  // args forces a DT boundary.
  auto plan = toSingleNodePlan(
      "SELECT n_name, s FROM ("
      "  SELECT *, "
      "  sum(rn) OVER (ORDER BY n_name) as s "
      "  FROM ("
      "    SELECT n_name, "
      "    row_number() OVER (ORDER BY n_name) as rn "
      "    FROM nation"
      "  )"
      ")");

  // Two DTs: first computes row_number, second computes sum over rn.
  auto matcher = matchScan("nation")
                     .window({"row_number() OVER (ORDER BY n_name)"})
                     .window({"sum(rn) OVER (ORDER BY n_name) as s"})
                     .project({"n_name", "s"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, windowOnWindowInFrameBounds) {
  // Window function that references another window function's output in its
  // frame bounds forces a DT boundary.
  auto plan = toSingleNodePlan(
      "SELECT n_name, s FROM ("
      "  SELECT *, "
      "  sum(n_nationkey) OVER ("
      "    ORDER BY n_name "
      "    ROWS BETWEEN rn PRECEDING AND CURRENT ROW"
      "  ) as s "
      "  FROM ("
      "    SELECT n_name, n_nationkey, "
      "    row_number() OVER (ORDER BY n_name) as rn "
      "    FROM nation"
      "  )"
      ")");

  // Two DTs: first computes row_number, second computes sum with frame bound.
  auto matcher =
      matchScan("nation")
          .window({"row_number() OVER (ORDER BY n_name) as rn"})
          .window({"sum(n_nationkey) OVER (ORDER BY n_name "
                   "ROWS BETWEEN rn PRECEDING AND CURRENT ROW) as s"})
          .project({"n_name", "s"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// Window subquery as a join input must be wrapped in a nested DT.
// Without wrapping, the join and window end up in the same DT, and the
// window computes over the joined result instead of the subquery's rows.
TEST_F(WindowTest, underJoin) {
  auto plan = toSingleNodePlan(
      "SELECT n_name, dt.s "
      "FROM nation "
      "JOIN ("
      "  SELECT n_regionkey, SUM(n_nationkey) OVER (ORDER BY n_regionkey) AS s "
      "  FROM nation"
      ") dt ON nation.n_regionkey = dt.n_regionkey");

  // The window must be inside a nested DT (below the join), not above it.
  auto matcher =
      matchScan("nation")
          .hashJoin(
              matchScan("nation").window().project(), core::JoinType::kInner)
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(WindowTest, distributed) {
  // Distributed plan should have repartitioning for window.
  auto logicalPlan = parseSelect(
      "SELECT n_name, "
      "sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name) as s "
      "FROM nation");

  auto distributedPlan = planVelox(logicalPlan);

  // TODO: n_nationkey and n_regionkey are carried through gather
  // unnecessarily. Drop them after the Window once
  // https://github.com/facebookincubator/velox/issues/16551 is fixed.
  auto matcher =
      matchScan("nation")
          .shuffle({"n_regionkey"})
          .localPartition({"n_regionkey"})
          .window(
              {"sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name)"})
          .project()
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan.plan, matcher);
}

TEST_F(WindowTest, distributedMultipleShuffles) {
  // Window functions with different partition keys require separate shuffles.
  auto logicalPlan = parseSelect(
      "SELECT n_name, "
      "sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name) as s, "
      "row_number() OVER (PARTITION BY n_nationkey ORDER BY n_name) as rn "
      "FROM nation");

  auto distributedPlan = planVelox(logicalPlan);

  auto matcher =
      matchScan("nation")
          .shuffle({"n_nationkey"})
          .localPartition({"n_nationkey"})
          .window(
              {"row_number() OVER (PARTITION BY n_nationkey ORDER BY n_name)"})
          .shuffle({"n_regionkey"})
          .localPartition({"n_regionkey"})
          .window(
              {"sum(n_nationkey) OVER (PARTITION BY n_regionkey ORDER BY n_name)"})
          .project()
          .gather()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan.plan, matcher);
}

// A window or row numbering and an aggregation, one above the other, where one
// partitions on a subset of the other's keys, shuffle once: the node below
// partitions on the subset.
TEST_F(WindowTest, partitionSubset) {
  testConnector_->addTable("t", ROW({"a", "b", "c"}, BIGINT()));

  {
    const std::string query =
        "SELECT a, b, rank() OVER (PARTITION BY a ORDER BY s) AS r "
        "FROM (SELECT a, b, sum(c) AS s FROM t GROUP BY a, b)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query, /*numDrivers=*/4),
        matchScan("t")
            .partialAggregation({"a", "b"}, {"sum(c) as s"})
            .localPartition({"a"})
            .finalAggregation({"a", "b"}, {"sum(s) as s"})
            .window({"rank() OVER (PARTITION BY a ORDER BY s) as r"})
            .project({"a", "b", "r"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(query),
        matchScan("t")
            .partialAggregation({"a", "b"}, {"sum(c) as s"})
            .shuffle({"a"})
            .localPartition({"a"})
            .finalAggregation({"a", "b"}, {"sum(s) as s"})
            .window({"rank() OVER (PARTITION BY a ORDER BY s) as r"})
            .project({"a", "b", "r"})
            .gather()
            .build());
  }

  {
    const std::string query =
        "SELECT a, count(*) AS n, max(r) AS m "
        "FROM ("
        "  SELECT a, row_number() OVER (PARTITION BY a, b ORDER BY c) AS r "
        "  FROM t"
        ") "
        "GROUP BY a";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query, /*numDrivers=*/4),
        matchScan("t")
            .localPartition({"a"})
            .window({"row_number() OVER (PARTITION BY a, b ORDER BY c) as r"})
            .project({"a", "r"})
            .singleAggregation({"a"}, {"count(*) as n", "max(r) as m"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(query),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .window({"row_number() OVER (PARTITION BY a, b ORDER BY c) as r"})
            .project({"a", "r"})
            .singleAggregation({"a"}, {"count(*) as n", "max(r) as m"})
            .gather()
            .build());
  }

  {
    const std::string query =
        "SELECT a, count(*) AS n, max(r) AS m "
        "FROM (SELECT a, row_number() OVER (PARTITION BY a, b) AS r FROM t) "
        "GROUP BY a";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query, /*numDrivers=*/4),
        matchScan("t")
            .localPartition({"a"})
            .rowNumber({"a", "b"})
            .project({"a", "r"})
            .singleAggregation({"a"}, {"count(*) as n", "max(r) as m"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(query),
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .rowNumber({"a", "b"})
            .project({"a", "r"})
            .singleAggregation({"a"}, {"count(*) as n", "max(r) as m"})
            .gather()
            .build());
  }

  {
    const std::string query =
        "SELECT a, count(*) AS n "
        "FROM ("
        "  SELECT a, row_number() OVER (PARTITION BY a, b ORDER BY c) AS r "
        "  FROM t"
        ") "
        "WHERE r <= 2 "
        "GROUP BY a";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query, /*numDrivers=*/4),
        matchScan("t")
            .partialTopNRowNumber({"a", "b"}, {"c"}, 2)
            .localPartition({"a"})
            .topNRowNumber({"a", "b"}, {"c"}, 2, /*rankColumn=*/false)
            .project({"a"})
            .singleAggregation({"a"}, {"count(*) as n"})
            .build());
    AXIOM_ASSERT_DISTRIBUTED_PLAN(
        toDistributedPlan(query),
        matchScan("t")
            .partialTopNRowNumber({"a", "b"}, {"c"}, 2)
            .shuffle({"a"})
            .localPartition({"a"})
            .topNRowNumber({"a", "b"}, {"c"}, 2, /*rankColumn=*/false)
            .project({"a"})
            .singleAggregation({"a"}, {"count(*) as n"})
            .gather()
            .build());
  }
}

TEST_F(WindowTest, nonRedundantOrderByWithPartitionKeys) {
  // With partition keys, ORDER BY is NOT redundant because the window only
  // sorts within each partition, not globally.
  constexpr auto sql =
      "SELECT n_name, "
      "sum(n_regionkey) OVER (PARTITION BY n_regionkey ORDER BY n_name) as s "
      "FROM nation ORDER BY n_name LIMIT 10";

  auto plan = toSingleNodePlan(sql);
  auto matcher =
      matchScan("nation")
          .window(
              {"sum(n_regionkey) OVER (PARTITION BY n_regionkey ORDER BY n_name)"})
          .project({"n_name", "s"})
          .topN(10)
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);

  auto distributedPlan = toDistributedPlan(sql);
  // Each worker also limits its rows before the merge exchange.
  auto distributedMatcher =
      matchScan("nation")
          .shuffle({"n_regionkey"})
          .localPartition({"n_regionkey"})
          .window(
              {"sum(n_regionkey) OVER (PARTITION BY n_regionkey ORDER BY n_name)"})
          .project({"n_name", "s"})
          .topN(10)
          .localMerge({"n_name"})
          .finalLimit(0, 10)
          .shuffleMerge()
          .finalLimit(0, 10)
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan, distributedMatcher);
}

TEST_F(WindowTest, nonRedundantOrderByWithDifferentKeys) {
  // Query ORDER BY does not match window ORDER BY — ORDER BY is preserved.
  constexpr auto sql =
      "SELECT n_name, n_nationkey, sum(n_regionkey) OVER (ORDER BY n_name) "
      "FROM nation ORDER BY n_nationkey LIMIT 10";

  auto plan = toSingleNodePlan(sql);
  auto matcher = matchScan("nation")
                     .window({"sum(n_regionkey) OVER (ORDER BY n_name)"})
                     .project()
                     .topN(10)
                     .project()
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);

  // No partition keys, so everything after the gather runs on its one task.
  auto distributedPlan = toDistributedPlan(sql);
  auto distributedMatcher =
      matchScan("nation")
          .gather()
          .localGather()
          .window({"sum(n_regionkey) OVER (ORDER BY n_name)"})
          .project()
          .topN(10)
          .project()
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan, distributedMatcher);
}

TEST_F(WindowTest, redundantOrderByMultipleWindowsSameOrderBy) {
  // Multiple window functions with the same ORDER BY and no partition keys —
  // query ORDER BY is redundant.
  constexpr auto sql =
      "SELECT n_name, "
      "sum(n_regionkey) OVER (ORDER BY n_name) as s, "
      "avg(n_nationkey) OVER (ORDER BY n_name) as a "
      "FROM nation ORDER BY n_name LIMIT 10";

  // The window already emits rows in n_name order, so the query ORDER BY needs
  // no sort.
  auto plan = toSingleNodePlan(sql);
  auto matcher = matchScan("nation")
                     .window(
                         {"sum(n_regionkey) OVER (ORDER BY n_name)",
                          "avg(n_nationkey) OVER (ORDER BY n_name)"})
                     .project()
                     .finalLimit(0, 10)
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);

  // No partition keys, so everything after the gather runs on its one task.
  auto distributedPlan = toDistributedPlan(sql);
  auto distributedMatcher = matchScan("nation")
                                .gather()
                                .localGather()
                                .window(
                                    {"sum(n_regionkey) OVER (ORDER BY n_name)",
                                     "avg(n_nationkey) OVER (ORDER BY n_name)"})
                                .project()
                                .finalLimit(0, 10)
                                .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan, distributedMatcher);
}

TEST_F(WindowTest, nonRedundantOrderByMultipleWindowsDifferentOrderBy) {
  // Multiple window functions with different ORDER BY — query ORDER BY is NOT
  // redundant.
  constexpr auto sql =
      "SELECT n_name, "
      "sum(n_regionkey) OVER (ORDER BY n_name) as s, "
      "avg(n_nationkey) OVER (ORDER BY n_nationkey) as a "
      "FROM nation ORDER BY n_name LIMIT 10";

  auto plan = toSingleNodePlan(sql);
  auto matcher = matchScan("nation")
                     .window({"sum(n_regionkey) OVER (ORDER BY n_name)"})
                     .project()
                     .window({"avg(n_nationkey) OVER (ORDER BY n_nationkey)"})
                     .project()
                     .topN(10)
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);

  // No partition keys, so everything after the gather runs on its one task.
  auto distributedPlan = toDistributedPlan(sql);
  auto distributedMatcher =
      matchScan("nation")
          .gather()
          .localGather()
          .window({"sum(n_regionkey) OVER (ORDER BY n_name)"})
          .project()
          .window({"avg(n_nationkey) OVER (ORDER BY n_nationkey)"})
          .project()
          .topN(10)
          .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan, distributedMatcher);
}

TEST_F(WindowTest, windowOutputAsGroupByKey) {
  // Window function output used as GROUP BY key in outer query. The window
  // must be computed before the aggregation.
  auto plan = toSingleNodePlan(
      "SELECT n_regionkey, max_key, sum(n_nationkey) "
      "FROM (SELECT n_regionkey, n_nationkey, max(n_regionkey) OVER (ORDER BY n_nationkey) AS max_key FROM nation) "
      "GROUP BY 1, 2");

  auto matcher =
      matchScan("nation")
          .window({"max(n_regionkey) OVER (ORDER BY n_nationkey) as max_key"})
          .singleAggregation({"n_regionkey", "max_key"}, {"sum(n_nationkey)"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// An aggregation above a window streams on the window's partition key, and not
// on a column the window's input is sorted on.
TEST_F(WindowTest, aggregationAboveWindow) {
  testConnector_->addTable("t", ROW({"x", "y"}, BIGINT()));

  {
    const auto query =
        "SELECT x, count(*) AS c, max(s) AS m "
        "FROM ("
        "  SELECT x, sum(x) OVER (PARTITION BY y) AS s "
        "  FROM (SELECT x, y FROM t ORDER BY x LIMIT 10)"
        ") "
        "GROUP BY x";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .topN(10)
            .window({"sum(x) OVER (PARTITION BY y) as s"})
            .project({"x", "s"})
            .singleAggregation({"x"}, {"count(*) as c", "max(s) as m"})
            .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }

  {
    const auto query =
        "SELECT y, count(*) AS c, max(s) AS m "
        "FROM ("
        "  SELECT y, sum(x) OVER (PARTITION BY y) AS s "
        "  FROM (SELECT x, y FROM t ORDER BY x LIMIT 10)"
        ") "
        "GROUP BY y";
    SCOPED_TRACE(query);

    auto matcher =
        matchScan("t")
            .topN(10)
            .window({"sum(x) OVER (PARTITION BY y) as s"})
            .project({"y", "s"})
            .streamingAggregation({"y"}, {"count(*) as c", "max(s) as m"})
            .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }
}

// A computed key that a window partitions or orders on stays one column above
// it: an aggregation grouping on the key reads the column, so the rows the
// window partitioned need no second shuffle.
TEST_F(WindowTest, reusedKey) {
  testConnector_->addTable("t", ROW({"x", "y"}, BIGINT()));

  {
    const auto query =
        "SELECT k, max(rn) AS m "
        "FROM ("
        "  SELECT k, row_number() OVER (PARTITION BY k) AS rn "
        "  FROM (SELECT x % 2 AS k FROM t)"
        ") "
        "GROUP BY k";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .project({"mod(x, 2) as k"})
                       .rowNumber({"k"})
                       .singleAggregation({"k"}, {"max(rn) as m"})
                       .project({"k", "m"})
                       .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);

    auto distributedMatcher = matchScan("t")
                                  .project({"mod(x, 2) as k"})
                                  .shuffle({"k"})
                                  .localPartition({"k"})
                                  .rowNumber({"k"})
                                  .singleAggregation({"k"}, {"max(rn) as m"})
                                  .project({"k", "m"})
                                  .gather()
                                  .build();
    AXIOM_ASSERT_DISTRIBUTED_PLAN(toDistributedPlan(query), distributedMatcher);
  }

  {
    const auto query =
        "SELECT k, max(r) AS m "
        "FROM ("
        "  SELECT k, rank() OVER (ORDER BY k) AS r "
        "  FROM (SELECT x % 2 AS k FROM t)"
        ") "
        "GROUP BY k";
    SCOPED_TRACE(query);

    auto matcher = matchScan("t")
                       .project({"mod(x, 2) as k"})
                       .window({"rank() OVER (ORDER BY k) as r"})
                       .singleAggregation({"k"}, {"max(r) as m"})
                       .project({"k", "m"})
                       .build();
    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matcher);
  }
}

// Dependent window functions must be split into separate Window nodes.
// When a window function's input expression references another window
// function's output, they cannot share a Window node — the referenced
// output isn't available until its Window runs.
TEST_F(WindowTest, dependentWindowFunctions) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  {
    auto query =
        "SELECT sum(n) OVER (ORDER BY a) "
        "FROM ("
        "    SELECT a, lag(b) OVER (ORDER BY a) + a AS n FROM t"
        ")";

    auto plan = toSingleNodePlan(query);

    auto matcher = matchScan("t")
                       .window({"lag(b) OVER (ORDER BY a) as w"})
                       .project({"a", "a + w as n"})
                       .window({"sum(n) OVER (ORDER BY a)"})
                       .project()
                       .build();

    AXIOM_ASSERT_PLAN(plan, matcher);

    // No partition keys — all windows gather to a single node.
    auto distributedPlan = toDistributedPlan(query);

    auto distributedMatcher = matchScan("t")
                                  .gather()
                                  .localGather()
                                  .window({"lag(b) OVER (ORDER BY a) as w"})
                                  .project({"a", "a + w as n"})
                                  .window({"sum(n) OVER (ORDER BY a)"})
                                  .project()
                                  .build();

    AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan, distributedMatcher);
  }

  {
    // lag(pct) references pct, which is a scalar expression over two window
    // outputs with different specs (one with ORDER BY, one without). The
    // outer lag shares partition/order keys with the first sum, so without
    // a DT boundary it would be grouped before the second sum runs.
    auto query =
        "SELECT lag(pct) OVER (PARTITION BY a ORDER BY b) "
        "FROM ("
        "  SELECT a, b,"
        "    floor(sum(b) OVER (PARTITION BY a ORDER BY b) * 100.0"
        "      / sum(b) OVER (PARTITION BY a)) AS pct"
        "  FROM t"
        ")";

    auto plan = toSingleNodePlan(query);

    auto matcher =
        matchScan("t")
            .window({"sum(b) OVER (PARTITION BY a ORDER BY b) as cum_sum"})
            .window({"sum(b) OVER (PARTITION BY a) as total_sum"})
            .project(
                {"a",
                 "b",
                 "floor(cast(cum_sum as double) * 100.0 / cast(total_sum as double)) as pct"})
            .window({"lag(pct) OVER (PARTITION BY a ORDER BY b) as lag_pct"})
            .project({"lag_pct"})
            .build();

    AXIOM_ASSERT_PLAN(plan, matcher);

    // Distributed plan: one shuffle and one local partition on 'a' serve all
    // three windows, which share that partition key.
    auto distributedPlan = toDistributedPlan(query);

    auto distributedMatcher =
        matchScan("t")
            .shuffle({"a"})
            .localPartition({"a"})
            .window({"sum(b) OVER (PARTITION BY a ORDER BY b) as cum_sum"})
            .window({"sum(b) OVER (PARTITION BY a) as total_sum"})
            .project(
                {"a",
                 "b",
                 "floor(cast(cum_sum as double) * 100.0 / cast(total_sum as double)) as pct"})
            .window({"lag(pct) OVER (PARTITION BY a ORDER BY b) as lag_pct"})
            .project({"lag_pct"})
            .gather()
            .build();

    AXIOM_ASSERT_DISTRIBUTED_PLAN(distributedPlan, distributedMatcher);
  }
}

// Window ORDER BY references a column from the right side of a LEFT JOIN
// whose WHERE further filters the right side.
TEST_F(WindowTest, leftJoinWithWindowOrderingByRightSideColumn) {
  testConnector_->addTable("t", ROW("x", BIGINT()));
  testConnector_->addTable("u", ROW({"x", "y"}, BIGINT()));

  auto plan = toSingleNodePlan(
      "SELECT ROW_NUMBER() OVER (ORDER BY u.y) AS rn "
      "FROM t "
      "LEFT JOIN u ON u.x = t.x "
      "WHERE t.x = u.x");

  auto matcher = matchScan("u")
                     .hashJoinInner(matchScan("t"))
                     .window({"row_number() OVER (ORDER BY y)"})
                     .project()
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A deterministic predicate on a partition key keeps or drops a partition
// whole, so it may push below the window. A nondeterministic one instead thins
// the partition, changing what the window function reads, so it stays above.
TEST_F(WindowTest, nondeterministicFilterOnPartitionKey) {
  auto plan = toSingleNodePlan(
      "SELECT n_regionkey, s FROM ("
      "  SELECT n_regionkey, sum(n_nationkey) OVER (PARTITION BY n_regionkey) "
      "  AS s FROM nation"
      ") WHERE n_regionkey > rand()");

  auto matcher =
      matchScan("nation")
          .window({"sum(n_nationkey) OVER (PARTITION BY n_regionkey) as s"})
          .filter("n_regionkey::double > rand()")
          .project({"n_regionkey", "s"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

} // namespace
} // namespace facebook::axiom::optimizer
