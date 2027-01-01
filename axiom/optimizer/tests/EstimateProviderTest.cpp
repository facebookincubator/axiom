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
#include <folly/String.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer::test {
namespace {

// Asserts that the constraint has the expected min and max bounds.
// Use std::nullopt for either bound to assert it is absent.
#define AXIOM_ASSERT_RANGE(constraint, expectedMin, expectedMax) \
  do {                                                           \
    std::optional<int64_t> _min = (expectedMin);                 \
    std::optional<int64_t> _max = (expectedMax);                 \
    if (_min.has_value()) {                                      \
      ASSERT_NE((constraint).min, nullptr);                      \
      EXPECT_EQ((constraint).min->value<int64_t>(), *_min);      \
    } else {                                                     \
      ASSERT_EQ((constraint).min, nullptr);                      \
    }                                                            \
    if (_max.has_value()) {                                      \
      ASSERT_NE((constraint).max, nullptr);                      \
      EXPECT_EQ((constraint).max->value<int64_t>(), *_max);      \
    } else {                                                     \
      ASSERT_EQ((constraint).max, nullptr);                      \
    }                                                            \
  } while (false)

// Asserts that the constraint has no min or max bounds.
#define AXIOM_ASSERT_NORANGE(constraint)  \
  do {                                    \
    ASSERT_EQ((constraint).min, nullptr); \
    ASSERT_EQ((constraint).max, nullptr); \
  } while (false)

class EstimateProviderTest : public optimizer::test::QueryTestBase {
 protected:
  void configureTestConnector() override {
    // No statistics for 'e'.
    testConnector_->addTable("t", velox::ROW({"a", "b", "e"}, velox::BIGINT()))
        ->setStats(
            10'000,
            {
                // 1'000 values from 0 to 999, no nulls.
                {"a",
                 {
                     .min = velox::Variant(int64_t{0}),
                     .max = velox::Variant(int64_t{999}),
                     .numDistinct = 1'000,
                 }},
                // 10 values; half of the rows are null.
                {"b",
                 {
                     .nullPct = 50,
                     .numDistinct = 10,
                 }},
            });
    // No column statistics: every NDV of 'u' is unknown.
    testConnector_->addTable("u", velox::ROW({"c", "d"}, velox::BIGINT()))
        ->setStats(1'000, {});
    // 1e19 rows: a cross join of three copies exceeds the float range. 'f' has
    // 5e18 values.
    testConnector_->addTable("huge", velox::ROW({"f"}, velox::BIGINT()))
        ->setStats(
            10'000'000'000'000'000'000ULL,
            {{"f", {.numDistinct = 5'000'000'000'000'000'000LL}}});
    // 500 distinct rows 'r'. Field 'x' has 100 values from 0 to 99; field 'y'
    // has no statistics.
    testConnector_
        ->addTable(
            "v", velox::ROW({"r"}, {velox::ROW({"x", "y"}, velox::BIGINT())}))
        ->setStats(
            1'000,
            {{"r",
              {
                  .numDistinct = 500,
                  .children =
                      {
                          {
                              .min = velox::Variant(int64_t{0}),
                              .max = velox::Variant(int64_t{99}),
                              .numDistinct = 100,
                          },
                          {},
                      },
              }}});
  }

  // Same as the overload below, for the plan 'sql' parses to.
  void verifyEstimate(
      std::string_view sql,
      std::optional<float> cardinality,
      const std::function<void(NodeCP root, const Estimate& estimate)>& check) {
    SCOPED_TRACE(sql);
    verifyEstimate(*parseSelect(sql), cardinality, check);
  }

  // Same as the overload below, for the plan 'sql' parses to.
  void verifyEstimate(
      std::string_view sql,
      const MultiFragmentPlan::Options& options,
      std::optional<float> cardinality,
      const std::function<void(NodeCP root, const Estimate& estimate)>& check) {
    SCOPED_TRACE(sql);
    verifyEstimate(*parseSelect(sql), options, cardinality, check);
  }

  // Same as the overload below, on one worker with one driver.
  void verifyEstimate(
      const logical_plan::LogicalPlanNode& plan,
      std::optional<float> cardinality,
      const std::function<void(NodeCP root, const Estimate& estimate)>& check) {
    verifyEstimate(
        plan,
        {.maxRemotePartitions = 1, .maxLocalPartitions = 1},
        cardinality,
        check);
  }

  // Plans 'plan' to just before and just after physical planning, checks that
  // the plan's root has 'cardinality' rows at both, and calls 'check' with the
  // root and its estimate at both: an estimate does not depend on placement.
  // Physical planning places the plan on the workers and drivers of 'options'.
  void verifyEstimate(
      const logical_plan::LogicalPlanNode& plan,
      const MultiFragmentPlan::Options& options,
      std::optional<float> cardinality,
      const std::function<void(NodeCP root, const Estimate& estimate)>& check) {
    forEachPlacement(plan, options, [&](NodeCP root, const Estimate& estimate) {
      EXPECT_EQ(estimate.cardinality, cardinality);
      check(root, estimate);
    });
  }

  // Calls 'check' with the root of 'plan' and its estimate, planned to just
  // before and just after physical planning on the workers and drivers of
  // 'options'.
  void forEachPlacement(
      const logical_plan::LogicalPlanNode& plan,
      const MultiFragmentPlan::Options& options,
      const std::function<void(NodeCP root, const Estimate& estimate)>& check) {
    for (const auto pass :
         {Optimizer::Pass::kLowerRepeat, Optimizer::Pass::kPlanPhysical}) {
      SCOPED_TRACE(
          pass == Optimizer::Pass::kLowerRepeat ? "before placement"
                                                : "after placement");
      verifyOptimization(
          plan,
          pass,
          [&](NodeCP root) {
            EstimateProvider estimateProvider;
            check(root, estimateProvider.estimate(root));
          },
          options);
    }
  }

  // Returns the cardinality and max cardinality estimated for the root of the
  // plan 'sql' parses to, which are the same before and after placement on 4
  // workers with 4 drivers each.
  std::pair<std::optional<float>, std::optional<float>> estimateRows(
      std::string_view sql) {
    SCOPED_TRACE(sql);
    std::vector<std::pair<std::optional<float>, std::optional<float>>> rows;
    forEachPlacement(
        *parseSelect(sql),
        {.maxRemotePartitions = 4, .maxLocalPartitions = 4},
        [&](NodeCP /*root*/, const Estimate& estimate) {
          rows.emplace_back(estimate.cardinality, estimate.maxCardinality);
        });
    VELOX_CHECK_EQ(rows.size(), 2);
    EXPECT_EQ(rows[0], rows[1]);
    return rows[0];
  }

  // Returns the cardinality estimated for the first node of 'type' in the plan
  // 'sql' parses to, after 'pass'.
  std::optional<float>
  estimateNodeRows(std::string_view sql, Optimizer::Pass pass, NodeType type) {
    SCOPED_TRACE(sql);
    std::optional<float> rows;
    verifyOptimization(*parseSelect(sql), pass, [&](NodeCP root) {
      NodeCP node = findNode(root, type);
      VELOX_CHECK_NOT_NULL(node, "No node: {}", NodeTypeName::toName(type));
      EstimateProvider estimateProvider;
      rows = estimateProvider.estimate(node).cardinality;
    });
    return rows;
  }

  // Returns the estimated statistics of the output column of 'root'
  // named 'name'.
  static const Value&
  column(NodeCP root, const Estimate& estimate, std::string_view name) {
    for (ColumnCP column : root->outputColumns()) {
      if (column->outputName() == name) {
        return value(estimate.constraints, column);
      }
    }
    std::vector<std::string> names;
    for (ColumnCP column : root->outputColumns()) {
      names.push_back(column->outputName());
    }
    VELOX_FAIL(
        "No output column: {}; outputs are {}", name, folly::join(", ", names));
  }

  // Returns the first node of 'type' in the tree under 'root', depth first.
  static NodeCP findNode(NodeCP root, NodeType type) {
    if (root->is(type)) {
      return root;
    }
    for (NodeCP input : root->inputs()) {
      if (NodeCP found = findNode(input, type)) {
        return found;
      }
    }
    return nullptr;
  }
};

TEST_F(EstimateProviderTest, scan) {
  verifyEstimate(
      "SELECT a, b FROM t", 10'000, [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        AXIOM_ASSERT_NORANGE(b);
        EXPECT_EQ(b.nullFraction, 0.5f);
      });

  verifyEstimate(
      "SELECT c FROM u", 1'000, [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& c = column(root, estimate, "c");
        EXPECT_EQ(c.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(c);
        EXPECT_EQ(c.nullFraction, 0);
      });
}

TEST_F(EstimateProviderTest, filter) {
  // One of 1'000 values of 'a': 10'000 / 1'000 = 10 rows, each with 'a' = 5.
  verifyEstimate(
      "SELECT a FROM t WHERE a = 5",
      10,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1);
        AXIOM_ASSERT_RANGE(a, 5, 5);
        EXPECT_EQ(a.nullFraction, 0);
      });

  // Half of the rows have a null 'b'; the other half keep its 10 values.
  verifyEstimate(
      "SELECT b FROM t WHERE b IS NOT NULL",
      5'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        EXPECT_EQ(b.nullFraction, 0);
      });

  // The selectivity is unknown without the NDV of 'c'.
  verifyEstimate(
      "SELECT c FROM u WHERE c = 5",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& c = column(root, estimate, "c");
        EXPECT_EQ(c.cardinality, 1);
        AXIOM_ASSERT_RANGE(c, 5, 5);
        EXPECT_EQ(c.nullFraction, 0);
      });

  // An assertion fails the query on a row where its other disjuncts are false
  // or null, so it keeps every row and they hold on all of them. A call fails
  // wherever its first argument does, so a cast of 'fail' asserts too. With two
  // failing disjuncts, 'a < 100' still holds on every row.
  for (std::string_view sql : {
           "SELECT a FROM t WHERE a < 100 OR fail('a is too large') IS NULL",
           "SELECT a FROM t "
           "WHERE a < 100 OR CAST(fail('a is too large') AS BOOLEAN)",
           "SELECT a FROM t "
           "WHERE a < 100 OR fail('a is too large') IS NULL "
           "  OR fail('a is negative') IS NULL",
       }) {
    verifyEstimate(sql, 10'000, [&](NodeCP root, const Estimate& estimate) {
      const Value& a = column(root, estimate, "a");
      EXPECT_EQ(a.cardinality, 100);
      AXIOM_ASSERT_RANGE(a, 0, 99);
    });
  }

  // With two disjuncts left, the assertion guarantees only their OR, and an OR
  // narrows no column: 'a' keeps its 1'000 values from 0 to 999.
  verifyEstimate(
      "SELECT a FROM t "
      "WHERE a < 100 OR b > 0 OR fail('a is too large') IS NULL",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
      });
}

TEST_F(EstimateProviderTest, projection) {
  // A comparison has at most two values, whatever the NDVs it compares.
  verifyEstimate(
      "SELECT a = b AS c FROM t",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& c = column(root, estimate, "c");
        EXPECT_EQ(c.cardinality, 2);
      });

  // A predicate is true in as many rows as a filter on it keeps: 'a = 5' in 1
  // of every 1'000, and it is never null, as 'a' is not.
  verifyEstimate(
      "SELECT a = 5 AS p FROM t",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& p = column(root, estimate, "p");
        ASSERT_TRUE(p.trueFraction.has_value());
        EXPECT_FLOAT_EQ(p.trueFraction.value(), 0.001f);
        EXPECT_EQ(p.nullFraction, 0);
      });

  // A lambda's inputs are the columns it reads from outside: 'a', 1'000
  // values.
  verifyEstimate(
      "SELECT transform(ARRAY[CAST(1 AS BIGINT)], x -> x + a) AS y FROM t",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& y = column(root, estimate, "y");
        EXPECT_EQ(y.cardinality, 1'000);
      });

  // A NULL has no distinct non-null values, as a constant or as an element of
  // a constant array.
  verifyEstimate(
      "SELECT "
      "  CAST(NULL AS BIGINT) AS z, "
      "  element_at(ARRAY[CAST(NULL AS BIGINT)], a % 1 + 1) AS w "
      "FROM t",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& z = column(root, estimate, "z");
        EXPECT_EQ(z.cardinality, 0);
        EXPECT_EQ(z.nullFraction, 1);
        EXPECT_EQ(column(root, estimate, "w").cardinality, 0);
      });

  // A conditional returns one of its results, so its statistics are those of
  // a union of its results, whatever its conditions or CASE subject read: 'e',
  // which has no statistics. A null result adds no value or bound but makes the
  // conditional nullable. A result with unknown statistics leaves the
  // conditional's unknown. How often each result is returned is unknown, so
  // its null fraction is known only where the results' agree. A coalesce is
  // null only where every argument is. A result that appears more than once
  // counts once.
  verifyEstimate(
      "SELECT "
      "  CASE WHEN e > 0 THEN 'x' WHEN e < 0 THEN 'y' ELSE 'z' END AS s, "
      "  CASE e WHEN 1 THEN 'x' ELSE 'y' END AS c, "
      "  if(e > 0, 'x') AS i, "
      "  CASE "
      "    WHEN e > 0 THEN a "
      "    WHEN e < 0 THEN CAST(5 AS BIGINT) "
      "    ELSE CAST(2000 AS BIGINT) "
      "  END AS m, "
      "  coalesce(e, CAST(5 AS BIGINT)) AS u, "
      "  CASE WHEN e > 0 THEN a ELSE NULL END AS n, "
      "  coalesce(b, CASE WHEN e > 0 THEN a ELSE NULL END) AS k, "
      "  CASE WHEN e > 0 THEN b WHEN e < 0 THEN a ELSE b END AS q "
      "FROM t",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& s = column(root, estimate, "s");
        EXPECT_EQ(s.cardinality, 3);
        EXPECT_FALSE(s.nullable);
        EXPECT_EQ(s.nullFraction, 0);

        EXPECT_EQ(column(root, estimate, "c").cardinality, 2);

        const Value& i = column(root, estimate, "i");
        EXPECT_EQ(i.cardinality, 1);
        EXPECT_TRUE(i.nullable);
        EXPECT_EQ(i.nullFraction, std::nullopt);

        // 'a' has 1'000 values from 0 to 999: 5 is one of them, 2'000 is not.
        const Value& m = column(root, estimate, "m");
        EXPECT_EQ(m.cardinality, 1'001);
        AXIOM_ASSERT_RANGE(m, 0, 2'000);

        // 5 is never null, so neither is the coalesce.
        const Value& u = column(root, estimate, "u");
        EXPECT_EQ(u.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(u);
        EXPECT_FALSE(u.nullable);
        EXPECT_EQ(u.nullFraction, 0);

        // Half of 'b' is null, and 'n' is null where 'e' is not positive,
        // which is unknown.
        const Value& k = column(root, estimate, "k");
        EXPECT_EQ(k.cardinality, 1'010);
        EXPECT_TRUE(k.nullable);
        EXPECT_EQ(k.nullFraction, std::nullopt);

        // 'b' has 10 values and 'a' 1'000.
        EXPECT_EQ(column(root, estimate, "q").cardinality, 1'010);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(n, 0, 999);
        EXPECT_TRUE(n.nullable);
      });
}

TEST_F(EstimateProviderTest, aggregate) {
  verifyEstimate(
      "SELECT count(*) AS n FROM t",
      1,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, 1);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  // A grouping key keeps its statistics.
  verifyEstimate(
      "SELECT a, count(*) AS n FROM t GROUP BY a",
      1'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, 1'000);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  // The nulls of a grouping key form one more group: 10 + 1 = 11 groups, one
  // of them null.
  verifyEstimate(
      "SELECT b, count(*) AS n FROM t GROUP BY b",
      11,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        AXIOM_ASSERT_NORANGE(b);
        EXPECT_EQ(b.nullFraction, 1.0f / 11);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, 11);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  // 1'000 * (10 + 1) = 11'000 groups, capped at 10'000 rows. 'b' is null in
  // 1 of its 11 groups.
  verifyEstimate(
      "SELECT a, b, count(*) AS n FROM t GROUP BY a, b",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(3, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        AXIOM_ASSERT_NORANGE(b);
        EXPECT_EQ(b.nullFraction, 1.0f / 11);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, 10'000);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  // The input's row count is unknown without the NDV of 'e', but 'b' forms at
  // most 10 + 1 groups, including null.
  verifyEstimate(
      "SELECT b, count(*) AS n FROM t WHERE e = 5 GROUP BY b",
      11,
      [&](NodeCP root, const Estimate& estimate) {
        EXPECT_EQ(column(root, estimate, "b").cardinality, 10);
      });

  // The group count is unknown without the NDV of 'e', but 'b' is still null
  // in 1 of its 11 groups.
  verifyEstimate(
      "SELECT b, e, count(*) AS n FROM t GROUP BY b, e",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(3, root->outputColumns().size());

        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        AXIOM_ASSERT_NORANGE(b);
        EXPECT_EQ(b.nullFraction, 1.0f / 11);

        const Value& e = column(root, estimate, "e");
        EXPECT_EQ(e.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(e);
        EXPECT_EQ(e.nullFraction, 0);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  // An all-null key forms a single group, of no distinct non-null values.
  verifyEstimate(
      "SELECT x, count(*) AS n "
      "FROM (SELECT CAST(NULL AS BIGINT) AS x, a FROM t) "
      "GROUP BY x",
      1,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 0);
        AXIOM_ASSERT_NORANGE(x);
        EXPECT_EQ(x.nullFraction, 1);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, 1);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  verifyEstimate(
      "SELECT c, count(*) AS n FROM u GROUP BY c",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& c = column(root, estimate, "c");
        EXPECT_EQ(c.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(c);
        EXPECT_EQ(c.nullFraction, 0);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });
}

// A GroupId emits each input row once per grouping set.
TEST_F(EstimateProviderTest, groupId) {
  EXPECT_EQ(
      estimateNodeRows(
          "SELECT a, b, count(*) FROM t GROUP BY GROUPING SETS ((a), (b))",
          Optimizer::Pass::kPlanPhysical,
          NodeType::kGroupId),
      20'000);
}

// With several drivers, an aggregation splits into a partial step and a final
// one. The final step's results have the statistics the aggregation has before
// the split: max(a) is one of the filtered values of 'a', and so are the keys
// of map_agg(a, b).
TEST_F(EstimateProviderTest, finalAggregate) {
  const MultiFragmentPlan::Options fourDrivers{
      .maxRemotePartitions = 1,
      .maxLocalPartitions = 4,
  };
  verifyEstimate(
      "SELECT max(a) AS m FROM t WHERE a < 100",
      fourDrivers,
      1,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& m = column(root, estimate, "m");
        EXPECT_EQ(m.cardinality, 1);
        AXIOM_ASSERT_RANGE(m, 0, 99);
      });

  verifyEstimate(
      "SELECT k FROM (SELECT map_agg(a, b) AS m FROM t WHERE a < 100) "
      "CROSS JOIN UNNEST(m) AS r(k, v)",
      fourDrivers,
      10,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& k = column(root, estimate, "k");
        EXPECT_EQ(k.cardinality, 10);
        AXIOM_ASSERT_RANGE(k, 0, 99);
      });
}

TEST_F(EstimateProviderTest, join) {
  // 10'000 * 10'000 / 1'000 = 100'000 rows: each pair matches on one of 1'000
  // values.
  verifyEstimate(
      "SELECT t.a, t.b FROM t JOIN (SELECT a AS k FROM t) v ON t.a = v.k",
      100'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        AXIOM_ASSERT_NORANGE(b);
        EXPECT_EQ(b.nullFraction, 0.5f);
      });

  // A row whose 'b' is null matches nothing: 5'000 * 5'000 / 10 = 2'500'000
  // rows.
  EXPECT_EQ(
      estimateRows("SELECT t1.b FROM t t1 JOIN t t2 ON t1.b = t2.b").first,
      2'500'000);

  // A full join of the same inputs emits the same 100'000 rows: every row
  // matches.
  EXPECT_EQ(
      estimateRows(
          "SELECT t.a, v.k FROM t FULL JOIN (SELECT a AS k FROM t) v "
          "ON t.a = v.k")
          .first,
      100'000);

  // The NDVs of 'u' are unknown.
  verifyEstimate(
      "SELECT t.a, u.d FROM t JOIN u ON t.a = u.c",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& d = column(root, estimate, "d");
        EXPECT_EQ(d.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(d);
        EXPECT_EQ(d.nullFraction, 0);
      });

  // A null-extended column has an unknown null fraction.
  verifyEstimate(
      "SELECT t.a, u.d FROM t LEFT JOIN u ON t.a = u.c",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& d = column(root, estimate, "d");
        EXPECT_EQ(d.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(d);
        EXPECT_EQ(d.nullFraction, std::nullopt);
      });

  // A null-extended column keeps the NDV and range its input narrowed it to:
  // 10 values from 0 to 9, not the 1'000 of 'a' in the table. It is null on the
  // 9'900 rows of 't' whose 'a' is none of those 10 values.
  verifyEstimate(
      "SELECT t.a, w.x "
      "FROM t LEFT JOIN (SELECT a AS x FROM t WHERE a < 10) w ON t.a = w.x",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& x = value(estimate.constraints, root->outputColumns()[1]);
        EXPECT_EQ(x.cardinality, 10);
        AXIOM_ASSERT_RANGE(x, 0, 9);
        EXPECT_THAT(x.nullFraction, testing::Optional(testing::FloatEq(0.99f)));
      });
  verifyEstimate(
      "SELECT w.x, t.a "
      "FROM (SELECT a AS x FROM t WHERE a < 10) w RIGHT JOIN t ON w.x = t.a",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& x = value(estimate.constraints, root->outputColumns()[0]);
        EXPECT_EQ(x.cardinality, 10);
        AXIOM_ASSERT_RANGE(x, 0, 9);
        EXPECT_THAT(x.nullFraction, testing::Optional(testing::FloatEq(0.99f)));
      });

  // The rows that match nothing are the rows a null test on the null-extended
  // side keeps.
  EXPECT_EQ(
      estimateRows(
          "SELECT t.a "
          "FROM t LEFT JOIN (SELECT a AS x FROM t WHERE a < 10) w ON t.a = w.x "
          "WHERE w.x IS NULL")
          .first,
      9'900);

  // A row of 't' whose 'b' is null matches nothing: half of the rows.
  EXPECT_EQ(
      estimateRows(
          "SELECT t.b "
          "FROM t LEFT JOIN (SELECT a AS x FROM t WHERE a < 10) w ON t.b = w.x "
          "WHERE w.x IS NULL")
          .first,
      5'000);

  // Semi and anti joins keep each row of 't' once, however many rows it
  // matches.
  struct {
    std::string_view sql;
    float rows;
  } semiAndAntiCases[] = {
      // The 100 rows whose 'a' is one of the 10 values of 'b' match, 500 rows
      // each. The anti join keeps the other 9'900.
      {
          "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t w WHERE w.b = t.a)",
          100,
      },
      {
          "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM t w WHERE w.b = t.a)",
          9'900,
      },
      // A filter on the matched pairs leaves each of those rows with some of
      // its 500 matches, so the joins keep the same rows as without it.
      {
          "SELECT a FROM t "
          "WHERE EXISTS (SELECT 1 FROM t w WHERE w.b = t.a AND w.a < t.a)",
          100,
      },
      {
          "SELECT a FROM t "
          "WHERE NOT EXISTS (SELECT 1 FROM t w WHERE w.b = t.a AND w.a < t.a)",
          9'900,
      },
      // EXISTS in a disjunction is true on the 1% of the rows that match, and
      // 'a > 989' keeps another 1%: 1 - 0.99 * 0.99 of the rows.
      {
          "SELECT a FROM t "
          "WHERE EXISTS (SELECT 1 FROM t w WHERE w.b = t.a) OR a > 989",
          199,
      },
      // A row whose 'b' is NULL matches nothing, so the semi join keeps the
      // other half, and the anti join keeps the NULL half.
      {
          "SELECT b FROM t WHERE EXISTS (SELECT 1 FROM t w WHERE w.a = t.b)",
          5'000,
      },
      {
          "SELECT b FROM t WHERE NOT EXISTS (SELECT 1 FROM t w WHERE w.a = t.b)",
          5'000,
      },
      // NOT IN keeps no row when the subquery has a NULL, as 'b' surely does.
      {
          "SELECT a FROM t WHERE a NOT IN (SELECT b FROM t)",
          1,
      },
      // NOT IN keeps no row whose value is NULL. Of the 5'000 rows whose 'b' is
      // not NULL, it keeps the half whose 'b' is not one of the 5 values of
      // 'a'.
      {
          "SELECT b FROM t WHERE b NOT IN (SELECT a FROM t WHERE a < 5)",
          2'500,
      },
      // A right anti join keeps the rows of 'w' that no row of 't' matches.
      // 't.a < w.a' matches each row of 'w' to thousands of rows of 't', so
      // almost every row of 'w' has a match.
      {
          "SELECT w.a FROM t RIGHT JOIN t w ON t.a < w.a WHERE t.a IS NULL",
          1,
      },
      // In a disjunction, that NOT IN is NULL on the rows whose 'b' is NULL and
      // true on those 2'500 rows, and 'a > 989' keeps another 1%.
      {
          "SELECT b FROM t "
          "WHERE b NOT IN (SELECT a FROM t WHERE a < 5) OR a > 989",
          2'575,
      },
  };
  for (const auto& [sql, rows] : semiAndAntiCases) {
    EXPECT_EQ(estimateRows(sql).first, rows);
  }

  // Each row of 't' matches the 10 rows with its 'a', and stays if the filter
  // keeps any of them. The filter keeps each pair independently, with the
  // probability it keeps a pair of the inner join.
  // TODO: Compare after placement too, once the semi join estimate counts
  // the build side's distinct tuples, which a partial aggregation on the build
  // side does not change.
  {
    const float pairs =
        estimateRows("SELECT t.a FROM t JOIN t w ON w.a = t.a").first.value();
    const float keptPairs =
        estimateRows("SELECT t.a FROM t JOIN t w ON w.a = t.a AND w.b < t.b")
            .first.value();
    EXPECT_EQ(pairs, 100'000);
    EXPECT_NEAR(
        estimateNodeRows(
            "SELECT a FROM t "
            "WHERE EXISTS (SELECT 1 FROM t w WHERE w.a = t.a AND w.b < t.b)",
            Optimizer::Pass::kLowerRepeat,
            NodeType::kJoin)
            .value(),
        10'000 * (1 - std::pow(1 - keptPairs / pairs, 10)),
        1);
  }

  // INTERSECT ALL keeps, for each of the 10 values of 'b' that are values of
  // 'a', as many rows as the side with fewer: 10 each. EXCEPT ALL keeps the
  // other rows of its left side.
  for (std::string_view sql : {
           "SELECT a FROM t INTERSECT ALL SELECT b FROM t",
           "SELECT b FROM t INTERSECT ALL SELECT a FROM t",
       }) {
    EXPECT_EQ(estimateRows(sql).first, 100);
  }
  for (std::string_view sql : {
           "SELECT a FROM t EXCEPT ALL SELECT b FROM t",
           "SELECT b FROM t EXCEPT ALL SELECT a FROM t",
       }) {
    EXPECT_EQ(estimateRows(sql).first, 9'900);
  }

  // A full join null-extends each side on the rows of the other that match
  // nothing. Every value of 'x' is a value of 'a', so 'a' is never null.
  verifyEstimate(
      "SELECT t.a, w.x "
      "FROM t FULL JOIN (SELECT a AS x FROM t WHERE a < 10) w ON t.a = w.x",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = value(estimate.constraints, root->outputColumns()[0]);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& x = value(estimate.constraints, root->outputColumns()[1]);
        EXPECT_THAT(x.nullFraction, testing::Optional(testing::FloatEq(0.99f)));
      });

  // The right side has one row per join key, so each row of 't' appears once,
  // although the NDVs of 'u' are unknown.
  verifyEstimate(
      "SELECT t.a, v.n "
      "FROM t LEFT JOIN (SELECT c, count(*) AS n FROM u GROUP BY c) v ON t.a = v.c",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  // The left side has one row per join key, so each row of 'u' appears once,
  // although the NDVs of 'u' are unknown.
  verifyEstimate(
      "SELECT v.b, u.d "
      "FROM (SELECT b, count(*) AS n FROM t GROUP BY b) v "
      "RIGHT JOIN u ON v.b = u.c",
      1'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        AXIOM_ASSERT_NORANGE(b);
        EXPECT_EQ(b.nullFraction, std::nullopt);

        const Value& d = column(root, estimate, "d");
        EXPECT_EQ(d.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(d);
        EXPECT_EQ(d.nullFraction, 0);
      });

  // The right side is a join that keeps the unique key 'c' of its left input,
  // whose rows each match at most one distinct 'd'.
  verifyEstimate(
      "SELECT t.a, v.n "
      "FROM t "
      "LEFT JOIN ("
      "  SELECT w.c, w.n "
      "  FROM (SELECT c, count(*) AS n FROM u GROUP BY c) w "
      "  JOIN (SELECT DISTINCT d FROM u) x ON w.n = x.d"
      ") v ON t.a = v.c",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  // 't' may repeat a join key.
  verifyEstimate(
      "SELECT v.c, t.a "
      "FROM t RIGHT JOIN (SELECT DISTINCT c FROM u) v ON t.a = v.c",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, std::nullopt);

        const Value& c = column(root, estimate, "c");
        EXPECT_EQ(c.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(c);
        EXPECT_EQ(c.nullFraction, 0);
      });
}

// The max cardinality is the estimate when known. Otherwise it bounds the rows
// a missing NDV leaves unestimated: 'u' has 1'000 rows and no column
// statistics, and neither has 'e' of 't'.
TEST_F(EstimateProviderTest, maxCardinality) {
  {
    auto [cardinality, maxCardinality] = estimateRows("SELECT a FROM t");
    EXPECT_EQ(cardinality, 10'000);
    EXPECT_EQ(maxCardinality, 10'000);
  }

  // An aggregation emits at most one row per input row.
  {
    auto [cardinality, maxCardinality] =
        estimateRows("SELECT c, count(*) FROM u GROUP BY 1");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 1'000);
  }

  // Each grouping set emits its own groups.
  {
    auto [cardinality, maxCardinality] = estimateRows(
        "SELECT c, d, count(*) FROM u GROUP BY GROUPING SETS ((c), (d))");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 2'000);
  }

  {
    auto [cardinality, maxCardinality] = estimateRows(
        "SELECT c FROM (SELECT c, count(*) FROM u GROUP BY 1) LIMIT 10");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 10);
  }

  {
    auto [cardinality, maxCardinality] = estimateRows(
        "SELECT c FROM (SELECT c, count(*) FROM u GROUP BY 1) "
        "UNION ALL "
        "SELECT a FROM t");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 11'000);
  }

  // A row_number ranking with no partitions keeps at most 'limit' rows.
  {
    const auto sql =
        "SELECT * FROM ("
        "  SELECT c, row_number() OVER (ORDER BY d) AS rn "
        "  FROM (SELECT c, d FROM u GROUP BY 1, 2)"
        ") WHERE rn <= 5";
    auto [cardinality, maxCardinality] = estimateRows(sql);
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 5);
  }

  // Every pair of rows may match.
  {
    auto [cardinality, maxCardinality] =
        estimateRows("SELECT t.a, u.d FROM t JOIN u ON t.a = u.c");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 10'000'000);
  }

  // A cross join whose pairs exceed the float range saturates to the largest
  // float.
  {
    auto [cardinality, maxCardinality] =
        estimateRows("SELECT t1.f FROM huge t1, huge t2, huge t3");
    EXPECT_EQ(cardinality, std::numeric_limits<float>::max());
    EXPECT_EQ(maxCardinality, std::numeric_limits<float>::max());
  }

  // A join whose pairs exceed the float range but whose matches do not:
  // 1e38 * 1e19 / 5e18 = 2e38 rows.
  {
    const auto cardinality = estimateRows(
                                 "SELECT t1.f FROM huge t1 CROSS JOIN huge t2 "
                                 "JOIN huge t3 ON t1.f = t3.f")
                                 .first;
    ASSERT_TRUE(cardinality.has_value());
    EXPECT_FLOAT_EQ(*cardinality, 2e38f);
  }

  // The right side has one row per key, so each row of 't' appears once.
  {
    auto [cardinality, maxCardinality] = estimateRows(
        "SELECT t.a, v.n "
        "FROM t JOIN (SELECT c, count(*) AS n FROM u GROUP BY 1) v "
        "ON t.a = v.c");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 10'000);
  }

  // A full join also emits the rows that match nothing.
  {
    auto [cardinality, maxCardinality] = estimateRows(
        "SELECT t.a, v.c "
        "FROM t FULL JOIN (SELECT c FROM u GROUP BY 1 LIMIT 1) v ON t.a = v.c");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 10'001);
  }

  // A counting join emits each row of 't' at most once.
  {
    auto [cardinality, maxCardinality] =
        estimateRows("SELECT a FROM t INTERSECT ALL SELECT c FROM u");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 10'000);
  }

  // An unnest may emit any number of rows per input row.
  {
    auto [cardinality, maxCardinality] = estimateRows(
        "SELECT x "
        "FROM (SELECT c, d FROM u GROUP BY 1, 2) "
        "CROSS JOIN UNNEST(ARRAY[c, d]) AS r(x)");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, std::nullopt);
  }

  // A semi join emits only rows of 't'.
  {
    auto [cardinality, maxCardinality] =
        estimateRows("SELECT a FROM t WHERE a IN (SELECT c FROM u)");
    EXPECT_EQ(cardinality, std::nullopt);
    EXPECT_EQ(maxCardinality, 10'000);
  }
}

// A scalar subquery has at most one row: a second fails the query.
TEST_F(EstimateProviderTest, enforceSingleRow) {
  auto [cardinality, maxCardinality] =
      estimateRows("SELECT (SELECT c FROM u WHERE d = 5) AS x");
  EXPECT_EQ(cardinality, 1);
  EXPECT_EQ(maxCardinality, 1);
}

// A search of rows keeps the 'k' nearest items for each query: 2 for each of
// the 10 queries, out of the 10'000 pairs it matches.
TEST_F(EstimateProviderTest, vectorSearch) {
  testConnector_
      ->addTable(
          "queries",
          velox::ROW(
              {"name", "embedding"},
              {velox::VARCHAR(), velox::ARRAY(velox::REAL())}))
      ->setStats(10, {});
  testConnector_
      ->addTable(
          "items",
          velox::ROW(
              {"id", "embedding"},
              {velox::BIGINT(), velox::ARRAY(velox::REAL())}))
      ->setStats(1'000, {});
  const auto index = testConnector_->addVectorIndex(
      "items",
      {.name = "items_index",
       .column = "embedding",
       .key = {"id"},
       .properties = {
           {"distance_metric", velox::Variant("cosine")},
           {"index_type", velox::Variant("flat")},
           {"num_clusters", velox::Variant(int64_t{4})},
           {"dimension", velox::Variant(int64_t{2})},
       }});
  testConnector_->findTable(index->indexTable)->setStats(1'000, {});
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("queries");
    testConnector_->dropTableIfExists("items");
  };

  // A later pass lowers the search into searches of the index.
  EXPECT_EQ(
      estimateNodeRows(
          "SELECT name, id "
          "FROM TABLE(vector_search("
          "   queries => TABLE(SELECT name, embedding FROM queries), "
          "   corpus => TABLE(items), embeddings => DESCRIPTOR(embedding), "
          "   metric => 'cosine', k => 2, score => DESCRIPTOR(score)))",
          Optimizer::Pass::kTranslate,
          NodeType::kVectorSearch),
      20);
}

TEST_F(EstimateProviderTest, limit) {
  for (std::string_view sql : {
           "SELECT a FROM t LIMIT 10",
           "SELECT a FROM t ORDER BY a LIMIT 10",
       }) {
    verifyEstimate(sql, 10, [&](NodeCP root, const Estimate& estimate) {
      ASSERT_EQ(1, root->outputColumns().size());

      const Value& a = column(root, estimate, "a");
      EXPECT_EQ(a.cardinality, 10);
      AXIOM_ASSERT_RANGE(a, 0, 999);
      EXPECT_EQ(a.nullFraction, 0);
    });
  }

  verifyEstimate(
      "SELECT c FROM u LIMIT 10",
      10,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& c = column(root, estimate, "c");
        EXPECT_EQ(c.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(c);
        EXPECT_EQ(c.nullFraction, 0);
      });
}

TEST_F(EstimateProviderTest, rowNumber) {
  // At most 2 rows for each of 10 + 1 values of 'b', including null:
  // 11 * 2 = 22 rows.
  verifyEstimate(
      "SELECT a, b "
      "FROM ("
      "  SELECT a, b, row_number() OVER (PARTITION BY b ORDER BY a) AS r "
      "  FROM t"
      ") "
      "WHERE r <= 2",
      22,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 22);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        AXIOM_ASSERT_NORANGE(b);
        EXPECT_EQ(b.nullFraction, 0.5f);
      });
}

// An unnested array's elements, and an unnested map's keys and values, take
// the statistics of the values they are drawn from.
TEST_F(EstimateProviderTest, unnest) {
  // An array of unknown size has 10 elements: 10'000 * 10 = 100'000 rows.
  verifyEstimate(
      "SELECT x FROM t CROSS JOIN UNNEST(sequence(1, a)) AS r(x)",
      100'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 1'000);
        AXIOM_ASSERT_NORANGE(x);
        EXPECT_EQ(x.nullFraction, std::nullopt);
      });

  // array_agg draws its elements from 'a', and map_agg its keys from 'a' and
  // its values from 'b'. One row of 10 elements caps each NDV at 10.
  verifyEstimate(
      "SELECT x FROM (SELECT array_agg(a) AS arr FROM t) "
      "CROSS JOIN UNNEST(arr) AS r(x)",
      10,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 10);
        AXIOM_ASSERT_RANGE(x, 0, 999);
      });

  verifyEstimate(
      "SELECT k, v FROM (SELECT map_agg(a, b) AS m FROM t) "
      "CROSS JOIN UNNEST(m) AS r(k, v)",
      10,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& k = column(root, estimate, "k");
        EXPECT_EQ(k.cardinality, 10);
        AXIOM_ASSERT_RANGE(k, 0, 999);
        const Value& v = column(root, estimate, "v");
        EXPECT_EQ(v.cardinality, 10);
        AXIOM_ASSERT_NORANGE(v);
      });

  // EXISTS over a row's array unnests it keeping the rows with an empty
  // array, whose element is NULL. The element's bounds and NDV still hold, and
  // the share of NULLs is unknown.
  testConnector_
      ->addTable("w", velox::ROW("arr", velox::ARRAY(velox::BIGINT())))
      ->setStats(
          100,
          {{"arr",
            {.children = {{
                 .min = velox::Variant(int64_t{0}),
                 .max = velox::Variant(int64_t{9}),
                 .numDistinct = 10,
             }}}}});
  SCOPE_EXIT {
    testConnector_->dropTableIfExists("w");
  };
  verifyEstimate(
      "SELECT 1 FROM w "
      "WHERE EXISTS (SELECT 1 FROM UNNEST(w.arr) AS u(x) WHERE x > 5)",
      50,
      [&](NodeCP root, const Estimate& /*estimate*/) {
        NodeCP node = findNode(root, NodeType::kUnnest);
        ASSERT_NE(node, nullptr);
        const auto* unnest = node->as<Unnest>();
        ASSERT_NE(unnest->markerColumn(), nullptr);
        EstimateProvider estimateProvider;
        const Value& x = value(
            estimateProvider.estimate(unnest).constraints,
            unnest->unnestColumns()[0][0]);
        EXPECT_EQ(x.cardinality, 10);
        AXIOM_ASSERT_RANGE(x, 0, 9);
        EXPECT_EQ(x.nullFraction, std::nullopt);
      });

  // Unnesting two arrays pads the shorter one with NULL: x is NULL past the
  // end of a row's array.
  verifyEstimate(
      "SELECT x, y FROM w CROSS JOIN UNNEST(w.arr, ARRAY[1, 2, 3]) AS r(x, y)",
      1'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 10);
        AXIOM_ASSERT_RANGE(x, 0, 9);
        EXPECT_EQ(x.nullFraction, std::nullopt);
      });
}

TEST_F(EstimateProviderTest, unionAll) {
  // 10'000 + 1'000 = 11'000 rows. The NDV and bounds of 'c' are unknown, so the
  // union's are too; neither input has nulls.
  verifyEstimate(
      "SELECT a FROM t UNION ALL SELECT c FROM u",
      11'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(a);
        EXPECT_EQ(a.nullFraction, 0);
      });

  // An input with an unknown row count leaves the union's unknown. The value 5
  // falls in the range of 'a', so the union has 1'000 + 1 - 1 = 1'000 values
  // from 0 to 999. Neither input has nulls, so the union has none, whatever
  // their row counts.
  verifyEstimate(
      "SELECT a FROM t UNION ALL SELECT c FROM u WHERE c = 5",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);
      });

  // The values 1'000 and up fall outside the range of 'a': 1'000 + 1 values.
  verifyEstimate(
      "SELECT a FROM t UNION ALL SELECT c FROM u WHERE c = 1000",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'001);
        AXIOM_ASSERT_RANGE(a, 0, 1'000);
        EXPECT_EQ(a.nullFraction, 0);
      });

  // The inputs' values do not overlap, so they add up in any order: 3 values.
  verifyEstimate(
      "SELECT c AS x FROM u WHERE c = 0 "
      "UNION ALL "
      "SELECT c FROM u WHERE c = 2 "
      "UNION ALL "
      "SELECT c FROM u WHERE c = 1",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 3);
        AXIOM_ASSERT_RANGE(x, 0, 2);
        EXPECT_EQ(x.nullFraction, 0);
      });

  // An all-null input adds no values: both other inputs hold only 5. The
  // inputs' null fractions differ and their row counts are unknown, so the
  // union's null fraction is unknown.
  verifyEstimate(
      "SELECT CAST(NULL AS BIGINT) AS x FROM u "
      "UNION ALL "
      "SELECT c FROM u WHERE c = 5 "
      "UNION ALL "
      "SELECT c FROM u WHERE c = 5",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 1);
        AXIOM_ASSERT_RANGE(x, 5, 5);
        EXPECT_EQ(x.nullFraction, std::nullopt);
      });

  // A row's fields combine as columns do: the first field has 10 values from 0
  // to 9 in the first input and 1'000 from 0 to 999 in the second.
  verifyEstimate(
      "SELECT ROW(a, a) AS x FROM t WHERE a < 10 "
      "UNION ALL "
      "SELECT ROW(a, a) FROM t",
      10'100,
      [&](NodeCP root, const Estimate& estimate) {
        const Value* field = column(root, estimate, "x").child(0);
        ASSERT_NE(field, nullptr);
        EXPECT_EQ(field->cardinality, 1'000);
        AXIOM_ASSERT_RANGE(*field, 0, 999);
      });
}

TEST_F(EstimateProviderTest, rowField) {
  // A field of a row column takes the statistics the connector reports for it.
  // A field without an NDV has at most the row's.
  verifyEstimate(
      "SELECT r.x AS x, r.y AS y FROM v",
      1'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 100);
        AXIOM_ASSERT_RANGE(x, 0, 99);
        EXPECT_EQ(x.nullFraction, 0);

        const Value& y = column(root, estimate, "y");
        EXPECT_EQ(y.cardinality, 500);
        AXIOM_ASSERT_NORANGE(y);
      });

  // A field of a constructed row takes the estimate of the expression it was
  // built from: 'a' after the filter, 100 values from 0 to 99. 100 groups, one
  // per value of 'a', the largest NDV among the row's fields.
  verifyEstimate(
      "SELECT s[1] AS x "
      "FROM (SELECT ROW(a, b) AS s FROM t WHERE a < 100 GROUP BY 1)",
      100,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 100);
        AXIOM_ASSERT_RANGE(x, 0, 99);
        EXPECT_EQ(x.nullFraction, 0);
      });
}

// A function or aggregate whose values are drawn from an argument carries
// that argument's NDV and range. The grouping key is a field of one of the
// aggregated rows, whose 'a' has 5 values from 0 to 4, so there are 5 groups.
TEST_F(EstimateProviderTest, drawnFrom) {
  verifyEstimate(
      "SELECT array_min_by(c.centers, x -> abs(x[2] - t.b))[1] AS cluster "
      "FROM t "
      "CROSS JOIN (SELECT array_agg(ROW(a, b)) AS centers FROM t WHERE a < 5) c "
      "GROUP BY 1",
      5,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& cluster = column(root, estimate, "cluster");
        EXPECT_EQ(cluster.cardinality, 5);
        AXIOM_ASSERT_RANGE(cluster, 0, 4);
      });

  // max(x, n) returns an array of x's values.
  verifyEstimate(
      "SELECT max(a, 3) AS m FROM t WHERE a < 10",
      1,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value* element = column(root, estimate, "m").child(0);
        ASSERT_NE(element, nullptr);
        EXPECT_EQ(element->cardinality, 10);
        AXIOM_ASSERT_RANGE(*element, 0, 9);
      });

  // An element of a literal array is one of its 3 values, from 1 to 3.
  verifyEstimate(
      "SELECT element_at("
      "  ARRAY[CAST(1 AS BIGINT), CAST(2 AS BIGINT), CAST(3 AS BIGINT)],"
      "  a % 3 + 1) AS x "
      "FROM t",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 3);
        AXIOM_ASSERT_RANGE(x, 1, 3);
      });

  // A function that returns one of several arguments' values, or collects
  // them, draws from all of them: 'a' has 10 values here and 'b' another 10,
  // without a range, so the result has 20 and no range.
  for (const auto* expr :
       {"least(a, b)",
        "greatest(a, b)",
        "coalesce(b, a)",
        "if(a > 5, a, b)",
        "CASE WHEN a > 5 THEN a ELSE b END",
        "CASE a WHEN 1 THEN b ELSE a END"}) {
    SCOPED_TRACE(expr);
    verifyEstimate(
        fmt::format("SELECT {} AS x FROM t WHERE a < 10", expr),
        100,
        [&](NodeCP root, const Estimate& estimate) {
          const Value& x = column(root, estimate, "x");
          EXPECT_EQ(x.cardinality, 20);
          AXIOM_ASSERT_NORANGE(x);
        });
  }
  // These draw from 'a' alone, 10 values from 0 to 9: a CASE without an ELSE
  // draws from its THEN results alone.
  for (const auto* expr :
       {"try(a)",
        "nullif(a, b)",
        "CASE WHEN b > 5 THEN a END",
        "CASE b WHEN 1 THEN a END"}) {
    SCOPED_TRACE(expr);
    verifyEstimate(
        fmt::format("SELECT {} AS x FROM t WHERE a < 10", expr),
        100,
        [&](NodeCP root, const Estimate& estimate) {
          const Value& x = column(root, estimate, "x");
          EXPECT_EQ(x.cardinality, 10);
          AXIOM_ASSERT_RANGE(x, 0, 9);
        });
  }

  // A value of a literal map is one of its 2 values, 10 or 20, and an element
  // of a literal array read by subscript is one of its 3 values.
  verifyEstimate(
      "SELECT element_at("
      "  MAP(ARRAY[CAST(1 AS BIGINT), CAST(2 AS BIGINT)],"
      "      ARRAY[CAST(10 AS BIGINT), CAST(20 AS BIGINT)]),"
      "  a % 2 + 1) AS x "
      "FROM t",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 2);
        AXIOM_ASSERT_RANGE(x, 10, 20);
      });
  verifyEstimate(
      "SELECT ARRAY[CAST(1 AS BIGINT), CAST(2 AS BIGINT), CAST(3 AS BIGINT)]"
      "[a % 3 + 1] AS x "
      "FROM t",
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 3);
        AXIOM_ASSERT_RANGE(x, 1, 3);
      });

  verifyEstimate(
      "SELECT x FROM t CROSS JOIN UNNEST(ARRAY[a, b]) AS u(x) WHERE a < 10",
      1'000,
      [&](NodeCP root, const Estimate& estimate) {
        const Value& x = column(root, estimate, "x");
        EXPECT_EQ(x.cardinality, 20);
        AXIOM_ASSERT_NORANGE(x);
      });
}

TEST_F(EstimateProviderTest, values) {
  verifyEstimate(
      "SELECT x * 2 AS y FROM (VALUES 1, 2, 3) AS v(x)",
      3,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& y = column(root, estimate, "y");
        EXPECT_EQ(y.cardinality, 3);
        AXIOM_ASSERT_NORANGE(y);
        EXPECT_EQ(y.nullFraction, std::nullopt);
      });
}

TEST_F(EstimateProviderTest, fixedPoint) {
  // A loop that appends returns the rows of every iteration. The number of
  // iterations is unknown, so the row count is too.
  verifyEstimate(
      "WITH RECURSIVE r(n) AS ("
      "  SELECT 1 "
      "  UNION ALL "
      "  SELECT n + 1 FROM r WHERE n < 10"
      ") "
      "SELECT n FROM r",
      std::nullopt,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(1, root->outputColumns().size());

        const Value& n = column(root, estimate, "n");
        EXPECT_EQ(n.cardinality, std::nullopt);
        AXIOM_ASSERT_NORANGE(n);
        EXPECT_EQ(n.nullFraction, std::nullopt);
      });

  // A loop that replaces its state returns its state, which the estimate
  // describes for every iteration.
  auto context = makeContext();
  auto anchor = logical_plan::PlanBuilder(context).tableScan("t", {"a", "b"});
  // A loop that replaces its state, starting with the rows of 't', with what
  // 'step' computes from it.
  const auto loop =
      [&](const std::function<void(logical_plan::PlanBuilder&)>& step) {
        auto state =
            logical_plan::PlanBuilder(context).fixedPointState("s", anchor);
        step(state);
        return logical_plan::PlanBuilder(anchor)
            .iterate("s", state, /*numIterations=*/10, /*keyColumns=*/{})
            .build();
      };

  // The step keeps half of the rows the first time and all of them after
  // that, so the state never has more rows than the anchor: it keeps the
  // anchor's 10'000 rows. Each column keeps the widest bounds and the largest
  // NDV the state has in any iteration, the anchor's.
  verifyEstimate(
      *loop([](auto& state) { state.filter("a < 500"); }),
      10'000,
      [&](NodeCP root, const Estimate& estimate) {
        ASSERT_EQ(2, root->outputColumns().size());

        const Value& a = column(root, estimate, "a");
        EXPECT_EQ(a.cardinality, 1'000);
        AXIOM_ASSERT_RANGE(a, 0, 999);
        EXPECT_EQ(a.nullFraction, 0);

        const Value& b = column(root, estimate, "b");
        EXPECT_EQ(b.cardinality, 10);
        AXIOM_ASSERT_NORANGE(b);
        EXPECT_EQ(b.nullFraction, 0.5f);
      });

  // Each row of the state matches 10 rows of 't': the state grows, so its
  // size and the statistics of its columns are unknown.
  verifyEstimate(
      *loop([&](auto& state) {
        state
            .innerJoin(
                logical_plan::PlanBuilder(context)
                    .tableScan("t", {"a"})
                    .project({"a AS k"}),
                "a = k")
            .project({"a", "b"});
      }),
      std::nullopt,
      [&](NodeCP /*root*/, const Estimate& estimate) {
        EXPECT_TRUE(estimate.constraints.empty());
      });
}

#undef AXIOM_ASSERT_RANGE
#undef AXIOM_ASSERT_NORANGE

} // namespace
} // namespace facebook::axiom::optimizer::test
