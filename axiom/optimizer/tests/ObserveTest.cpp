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
#include "axiom/optimizer/tests/QueryTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

class ObserveTest : public test::QueryTestBase {
 protected:
  RowVectorPtr data() {
    return makeNamedRowVector("c0", makeFlatIdentityVector<int64_t>(5));
  }
};

TEST_F(ObserveTest, filterAbove) {
  auto plan = lp::PlanBuilder()
                  .values(data())
                  .observe(
                      "stats",
                      {"count(1) AS n", "sum(c0) AS total"},
                      {"n AS rows", "total * 2 AS doubled"})
                  .filter("c0 > 2")
                  .build();

  // The filter stays above the observation, which sees every row.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(plan),
      matchValues().observe({"count(1)", "sum(c0)"}).filter("c0 > 2").build());

  auto result = runVelox(plan);
  result.assertResults(makeRowVector({makeFlatVector<int64_t>({3, 4})}));
  EXPECT_EQ(result.observations.size(), 1);
  EXPECT_EQ(result.observation<int64_t>("stats", "rows"), 5);
  EXPECT_EQ(result.observation<int64_t>("stats", "doubled"), 20);
}

// Observed aggregates may read expressions, including conditional ones.
TEST_F(ObserveTest, expressionArguments) {
  auto plan = lp::PlanBuilder()
                  .values(data())
                  .observe(
                      "stats",
                      {"sum(c0 * 10) AS total",
                       "count(CASE WHEN c0 > 2 THEN 1 END) AS matching"},
                      {"total AS t", "matching AS m"})
                  .build();

  auto result = runVelox(plan);

  result.assertResults(data());
  EXPECT_EQ(result.observations.size(), 1);
  EXPECT_EQ(result.observation<int64_t>("stats", "t"), 100);
  EXPECT_EQ(result.observation<int64_t>("stats", "m"), 2);
}

// An observed aggregate's FILTER may read a column the plan above does not
// read.
TEST_F(ObserveTest, filterColumn) {
  auto plan = lp::PlanBuilder()
                  .values(makeNamedRowVector({
                      {"a", makeFlatVector<int64_t>({1, 2, 3})},
                      {"b", makeFlatVector<int64_t>({10, 20, 30})},
                  }))
                  .observe(
                      "stats",
                      {"count(CASE WHEN b > 15 THEN 1 END) AS matching"},
                      {"matching AS m"})
                  .project({"a"})
                  .build();

  auto result = runVelox(plan);

  result.assertResults(makeRowVector({makeFlatVector<int64_t>({1, 2, 3})}));
  EXPECT_EQ(result.observations.size(), 1);
  EXPECT_EQ(result.observation<int64_t>("stats", "m"), 2);
}

// Partial rows from all tasks of a distributed stage are merged.
TEST_F(ObserveTest, aboveShuffle) {
  auto plan = lp::PlanBuilder()
                  .values(data())
                  .aggregate({"c0 % 2 AS k"}, {"sum(c0) AS s"})
                  .observe(
                      "stats",
                      {"count(1) AS n", "sum(s) AS total"},
                      {"n AS groups", "total AS total"})
                  .build();

  auto result = runVelox(plan);

  EXPECT_EQ(result.countRows(), 2);
  EXPECT_EQ(result.observations.size(), 1);
  EXPECT_EQ(result.observation<int64_t>("stats", "groups"), 2);
  EXPECT_EQ(result.observation<int64_t>("stats", "total"), 10);
}

// Each side of a join has its own observation, which sees every row of its
// side, also rows that a filter above the join drops.
TEST_F(ObserveTest, twoObservations) {
  lp::PlanBuilder builder(makeContext());
  auto plan = builder.newPlan()
                  .values(data())
                  .observe(
                      "left",
                      {"count(1) AS n", "sum(c0) AS total"},
                      {"n AS rows", "total AS total"})
                  .innerJoin(
                      builder.newPlan()
                          .values(makeNamedRowVector(
                              "c1", makeFlatVector<int64_t>({1, 3, 5})))
                          .observe("right", {"count(1) AS n"}, {"n AS rows"}),
                      "c0 = c1")
                  .filter("c0 > 1")
                  .build();

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(plan),
      matchValues()
          .observe({"count(1)", "sum(c0)"})
          .filter("c0 > 1")
          .hashJoinInner(
              matchValues().observe({"count(1)"}).filter("c1 > 1"),
              {.keys = {{"c0 = c1"}}})
          .project({"c0", "c0"})
          .build());

  auto result = runVelox(plan);
  result.assertResults(makeRowVector(
      {makeFlatVector<int64_t>({3}), makeFlatVector<int64_t>({3})}));
  EXPECT_EQ(result.observations.size(), 2);
  EXPECT_EQ(result.observation<int64_t>("left", "rows"), 5);
  EXPECT_EQ(result.observation<int64_t>("left", "total"), 10);
  EXPECT_EQ(result.observation<int64_t>("right", "rows"), 3);
}

// An observation the plan above removes reports the values over no rows.
TEST_F(ObserveTest, removedByEmptyResult) {
  const auto observed = [&]() {
    return lp::PlanBuilder().values(data()).observe(
        "stats",
        {"count(1) AS n", "sum(c0) AS total"},
        {"n AS rows", "total AS total"});
  };

  const auto verify = [&](std::string_view label,
                          const lp::LogicalPlanNodePtr& plan) {
    SCOPED_TRACE(label);
    AXIOM_ASSERT_PLAN(toSingleNodePlan(plan), matchValues().build());

    auto result = runVelox(plan);

    EXPECT_EQ(result.countRows(), 0);
    EXPECT_EQ(result.observations.size(), 1);
    EXPECT_EQ(result.observation<int64_t>("stats", "rows"), 0);
    EXPECT_TRUE(result.observation("stats", "total").isNull());
  };

  verify("filter false", observed().filter("false").build());
  verify("limit 0", observed().limit(0).build());
  verify(
      "sample 0%",
      observed().sample(0, lp::SampleNode::SampleMethod::kBernoulli).build());
}

TEST_F(ObserveTest, duplicateNames) {
  VELOX_ASSERT_THROW(
      planVelox(
          lp::PlanBuilder()
              .values(data())
              .observe("stats", {"count(1) AS n"}, {"n AS n"})
              .observe("stats", {"sum(c0) AS s"}, {"s AS s"})
              .build()),
      "Duplicate observation name: stats");

  // Observations of the same name in two branches of a union.
  lp::PlanBuilder builder(makeContext());
  VELOX_ASSERT_THROW(
      planVelox(builder.newPlan()
                    .values(data())
                    .observe("stats", {"count(1) AS n"}, {"n AS n"})
                    .unionAll(builder.newPlan().values(data()).observe(
                        "stats", {"count(1) AS n"}, {"n AS n"}))
                    .build()),
      "Duplicate observation name: stats");
}

TEST_F(ObserveTest, outputColumns) {
  auto plan = lp::PlanBuilder()
                  .values(makeNamedRowVector({
                      {"a", makeFlatVector<int64_t>({1, 2})},
                      {"b", makeFlatVector<int64_t>({10, 20})},
                  }))
                  .observe("stats", {"sum(b) AS total"}, {"total AS t"})
                  .project({"a"})
                  .build();

  // The Observe passes up only the column the plan above reads.
  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(plan), matchValues().observe({"sum(b)"}).build());

  auto result = runVelox(plan);
  result.assertResults(makeRowVector({makeFlatVector<int64_t>({1, 2})}));
  EXPECT_EQ(result.observations.size(), 1);
  EXPECT_EQ(result.observation<int64_t>("stats", "t"), 30);
}

// The Observe streams its rows, so an expression above it moves below it, to
// the Window under it, which then holds the narrow value instead of the map.
TEST_F(ObserveTest, expressionMovesBelow) {
  auto plan = lp::PlanBuilder()
                  .values(makeNamedRowVector({
                      {"a", makeFlatVector<int64_t>({1, 2})},
                      {"m",
                       makeMapVectorFromJson<int64_t, int64_t>(
                           {"{1: 10, 2: 20}", "{1: 30}"})},
                  }))
                  .project({"a", "m", "row_number() OVER (ORDER BY a) AS r"})
                  .observe("stats", {"count(1) AS n"}, {"n AS rows"})
                  .project({"element_at(m, 1) AS x", "r"})
                  .build();

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(plan),
      matchValues()
          .project({"a", "element_at(m, 1) AS p"})
          .window({"row_number() OVER (ORDER BY a) AS r"})
          .project({"p", "r"})
          .observe({"count(1)"})
          .project({"p", "r"})
          .build());

  auto result = runVelox(plan);
  result.assertResults(makeRowVector({
      makeFlatVector<int64_t>({10, 30}),
      makeFlatVector<int64_t>({1, 2}),
  }));
  EXPECT_EQ(result.observation<int64_t>("stats", "rows"), 2);
}

TEST_F(ObserveTest, emptyInput) {
  auto plan = lp::PlanBuilder()
                  .values(data())
                  .filter("c0 > 10")
                  .observe(
                      "stats",
                      {"count(1) AS n", "max(c0) AS largest"},
                      {"n AS rows", "largest AS largest"})
                  .build();

  auto result = runVelox(plan);

  EXPECT_EQ(result.countRows(), 0);
  EXPECT_EQ(result.observations.size(), 1);
  EXPECT_EQ(result.observation<int64_t>("stats", "rows"), 0);
  EXPECT_TRUE(result.observation("stats", "largest").isNull());
}

} // namespace
} // namespace facebook::axiom::optimizer
