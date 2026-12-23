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

#include "axiom/optimizer/tests/PlanMatcher.h"
#include "axiom/optimizer/tests/QueryTestBase.h"

namespace facebook::axiom::optimizer::test {
namespace {

using namespace facebook::velox;

// Plans queries over a chain of 30 projections, each reading the previous
// value `v` twice, and asserts the plans. Expressions are interned, so the
// chain is a graph of about 30 expressions with 2^30 paths through it. An
// optimizer step that visits an expression once per path does not finish.
class PlanningStressTest : public QueryTestBase {
 protected:
  void configureTestConnector() override {
    testConnector_->addTable("t", ROW("a", BIGINT()));
    testConnector_->addTable("u", ROW("x", BIGINT()));
    testConnector_->addTable("w", ROW("s", ROW({"c0", "c1"}, BIGINT())));
  }

  // Returns `WITH s0 AS (...), ..., s30 AS (...)`. Stage 0 selects 'columns'
  // and 'first' AS v from 'from'. Stage n selects 'columns' and 'stage' AS v
  // from stage n - 1, with `{n}` in 'stage' replaced by n.
  static std::string chain(
      std::string_view columns,
      std::string_view first,
      std::string_view from,
      std::string_view stage) {
    std::string sql = fmt::format(
        "WITH s0 AS (SELECT {}, {} AS v FROM {})", columns, first, from);
    for (int n = 1; n <= 30; ++n) {
      sql += fmt::format(
          ", s{} AS (SELECT {}, {} AS v FROM s{})",
          n,
          columns,
          fmt::format(fmt::runtime(stage), fmt::arg("n", n)),
          n - 1);
    }
    return sql;
  }

  core::PlanNodePtr plan(const std::string& sql) {
    return toSingleNodePlan(parseSelect(sql));
  }
};

// Stage n is `a > n OR a < -n` for odd n and `a > n` for even n.
TEST_F(PlanningStressTest, orChain) {
  const auto sql =
      chain("a", "a > 0", "t", "(v AND a > {n}) OR (NOT v AND a < -{n})") +
      " SELECT a FROM s30 WHERE NOT v";

  AXIOM_ASSERT_PLAN(plan(sql), matchScan("t").filter("a <= 30").build());
}

// Stage n is `a > n AND a < 100 - n`.
TEST_F(PlanningStressTest, andChain) {
  const auto sql =
      chain("a", "a > 0", "t", "(v AND a > {n}) AND (v AND a < 100 - {n})") +
      " SELECT a FROM s30 WHERE v";

  AXIOM_ASSERT_PLAN(
      plan(sql), matchScan("t").filter("a > 30 and a < 70").build());
}

// A COALESCE ending in a literal is never NULL, so the filter keeps no rows.
TEST_F(PlanningStressTest, coalesceChain) {
  const auto sql = chain(
                       "a",
                       "a",
                       "t",
                       "coalesce(coalesce(v, a + {n}), coalesce(v, a - {n}))") +
      " SELECT a FROM s30 WHERE coalesce(v, 0) IS NULL";

  AXIOM_ASSERT_PLAN(plan(sql), matchValues().build());
}

// Every stage reads both sides of a cross join, so the chain is a join filter.
// The parts reading one side move into that side's input.
TEST_F(PlanningStressTest, joinFilterChain) {
  const auto sql =
      chain("a, x", "a > x", "t, u", "(v AND a > 0) OR (NOT v AND x > 0)") +
      " SELECT a FROM s30 WHERE v";

  AXIOM_ASSERT_PLAN(
      plan(sql),
      matchScan("t")
          .project({"a", "a > 0 as p"})
          .nestedLoopJoinInner(matchScan("u").project({"x", "x > 0 as q"}))
          .build());
}

// Every stage reads two fields of a row column, so the column's subfield
// access follows the chain.
TEST_F(PlanningStressTest, rowFieldChain) {
  const auto sql = chain(
                       "s",
                       "s.c0 > 0",
                       "w",
                       "(v AND s.c0 > {n}) OR (NOT v AND s.c1 > {n})") +
      " SELECT s.c0 FROM s30 WHERE v";

  // The filter stays the whole chain, whose text has about 2^30 terms.
  AXIOM_ASSERT_PLAN(
      plan(sql), matchScan("w").filter().project({"s.c0"}).build());
}

} // namespace
} // namespace facebook::axiom::optimizer::test
