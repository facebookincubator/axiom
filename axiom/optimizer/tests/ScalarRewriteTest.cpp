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

class ScalarRewriteTest : public QueryTestBase {
 protected:
  void configureTestConnector() override {
    testConnector_->addTable(
        "t", ROW({{"a", BIGINT()}, {"m", MAP(INTEGER(), BIGINT())}}));
  }

  // Returns the plan of 'SELECT <expression> FROM t'.
  core::PlanNodePtr plan(std::string_view expression) {
    return toSingleNodePlan(
        parseSelect(fmt::format("SELECT {} FROM t", expression)));
  }

  // Matches a scan of t followed by a projection of 'expression'.
  static std::shared_ptr<core::PlanMatcher> matchProject(
      std::string expression) {
    return matchScan("t").project({std::move(expression)}).build();
  }
};

// A lookup into map_remove_null_values reads the map directly: the key of a
// removed entry reads as NULL, as its NULL value did. A lookup of a literal key
// into a map built from literal keys reads the value at that key's position, or
// NULL when the keys lack it.
TEST_F(ScalarRewriteTest, subscript) {
  AXIOM_ASSERT_PLAN(plan("map_remove_null_values(m)[1]"), matchProject("m[1]"));
  AXIOM_ASSERT_PLAN(
      plan("map(array[1, 2], array[a, a + 1])[2]"), matchProject("a + 1"));
  AXIOM_ASSERT_PLAN(
      plan("map(array[1, 2], array[a, a + 1])[3]"),
      matchProject("cast(null as bigint)"));
  AXIOM_ASSERT_PLAN(
      plan("map_remove_null_values(map(array[1], array[a]))[1]"),
      matchProject("a"));

  // The map's keys are not literals.
  AXIOM_ASSERT_PLAN(
      plan("map(array[cast(a as integer)], array[a])[1]"),
      matchProject("map(array[cast(a as integer)], array[a])[1]"));
}

} // namespace
} // namespace facebook::axiom::optimizer::test
