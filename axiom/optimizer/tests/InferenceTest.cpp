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

#include "axiom/optimizer/tests/QueryTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;

class InferenceTest : public test::QueryTestBase {
 protected:
  void SetUp() override {
    test::QueryTestBase::SetUp();

    registerInference(
        "test_inference", "array(real)", {"varchar"}, /*deterministic=*/true);
    registerInference(
        "test_summarize", "varchar", {"varchar"}, /*deterministic=*/true);
    registerInference(
        "test_sample", "array(real)", {"varchar"}, /*deterministic=*/false);
  }

  void TearDown() override {
    exec::rpc::AsyncRPCFunctionRegistry::testingClear();
    test::QueryTestBase::TearDown();
  }

  // Registers an inference function with a single signature.
  static void registerInference(
      std::string_view name,
      std::string_view returnType,
      const std::vector<std::string>& argumentTypes,
      bool deterministic) {
    auto builder =
        exec::FunctionSignatureBuilder().returnType(std::string{returnType});
    for (const auto& argumentType : argumentTypes) {
      builder.argumentType(argumentType);
    }
    exec::rpc::AsyncRPCFunctionRegistry::Metadata metadata;
    metadata.deterministic = deterministic;
    exec::rpc::AsyncRPCFunctionRegistry::registerFunction(
        std::string{name},
        []() -> std::shared_ptr<exec::rpc::AsyncRPCFunction> {
          return nullptr;
        },
        {builder.build()},
        metadata);
  }

  velox::core::PlanNodePtr toSingleNodePlan(std::string_view sql) {
    return QueryTestBase::toSingleNodePlan(parseSelect(sql), /*numDrivers=*/1);
  }
};

TEST_F(InferenceTest, singleCall) {
  auto plan = toSingleNodePlan(
      "SELECT test_inference(n_name) AS embedding FROM nation");

  auto matcher = matchScan("nation")
                     .inference("test_inference(n_name) as embedding")
                     .project({"embedding"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// An inference call can read an equivalent inner-join key after the join
// drops that key from its output.
TEST_F(InferenceTest, joinKey) {
  testConnector_->addTable("t", ROW("t_k", VARCHAR()));
  testConnector_->addTable("u", ROW("u_k", VARCHAR()));

  const auto query =
      "SELECT test_inference(u_k) AS embedding "
      "FROM t JOIN u ON t_k = u_k";
  SCOPED_TRACE(query);

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(query),
      matchScan("t")
          .hashJoinInner(
              matchScan("u"),
              {.keys = {{"t_k = u_k"}}, .outputColumnNames = {{"t_k"}}})
          .inference("test_inference(t_k) as embedding")
          .project({"embedding"})
          .build());
}

// A call on the preserved side of a LEFT join does not read the copy computed
// on the null-supplying side: that copy is NULL on rows with no match.
TEST_F(InferenceTest, leftJoinKey) {
  testConnector_->addTable("t", ROW("t_k", VARCHAR()));
  testConnector_->addTable("u", ROW("u_k", VARCHAR()));

  const auto query =
      "SELECT test_inference(t_k) AS a, v.e "
      "FROM t "
      "LEFT JOIN (SELECT u_k, test_inference(u_k) AS e FROM u) v ON t_k = v.u_k";
  SCOPED_TRACE(query);

  AXIOM_ASSERT_PLAN(
      toSingleNodePlan(query),
      matchScan("u")
          .inference("test_inference(u_k) as e")
          .hashJoinRight(matchScan("t"), {.keys = {{"u_k = t_k"}}})
          .inference("test_inference(t_k) as a")
          .project({"a", "e"})
          .build());
}

// A call over an input with no rows plans to a Values with no rows that holds
// the columns read above it.
TEST_F(InferenceTest, emptyInput) {
  const std::string query =
      "SELECT test_inference(a) AS b "
      "FROM ("
      "  SELECT a "
      "  FROM (SELECT 'x' AS a UNION ALL SELECT 'y') AS u "
      "  WHERE a = 'z')";
  const auto noRows = makeRowVector(ROW("b", ARRAY(REAL())), 0);
  {
    SCOPED_TRACE("no filter above");
    AXIOM_ASSERT_PLAN(toSingleNodePlan(query), matchValues(noRows).build());
  }
  {
    // The call's result reaches the output through a rename.
    SCOPED_TRACE("filter above");
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query + " WHERE test_inference(a)[1] > 0.5"),
        matchValues(makeRowVector(ROW("e", ARRAY(REAL())), 0))
            .project({"e"})
            .build());
  }
}

// A special form holds a call in any input every row reaches.
TEST_F(InferenceTest, underSpecialForm) {
  auto plan = toSingleNodePlan(
      "SELECT CAST(test_inference(n_name) AS ARRAY(DOUBLE)) AS e FROM nation");

  auto matcher = matchScan("nation")
                     .inference("test_inference(n_name) as e")
                     .project({"cast(e as double[])"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A condition that does not read the call's result runs before the call, so
// the call sees only the rows it keeps. A condition that reads the result runs
// after the call.
TEST_F(InferenceTest, filterPlacement) {
  {
    const auto query =
        "SELECT n_name FROM nation "
        "WHERE n_nationkey > 10 AND test_inference(n_name)[1] > 0.5";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("nation")
            .filter("n_nationkey > 10")
            .inference("test_inference(n_name) as e")
            .filter("cast(subscript(e, 1) as DOUBLE) > 0.5")
            .project({"n_name"})
            .build());
  }
  {
    const auto query =
        "SELECT n_name FROM nation "
        "WHERE rand() < 0.5 AND test_inference(n_name)[1] > 0.5";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("nation")
            .filter("rand() < 0.5")
            .inference("test_inference(n_name) as e")
            .filter("cast(subscript(e, 1) as DOUBLE) > 0.5")
            .project({"n_name"})
            .build());
  }
  {
    // The condition kept above reads the equivalent of a key the join drops.
    testConnector_->addTable("t", ROW("t_k", VARCHAR()));
    testConnector_->addTable("u", ROW("u_k", VARCHAR()));
    const auto query =
        "SELECT t_k FROM t JOIN u ON t_k = u_k "
        "WHERE cardinality(test_inference(u_k)) > length(u_k)";
    SCOPED_TRACE(query);
    AXIOM_ASSERT_PLAN(
        toSingleNodePlan(query),
        matchScan("t")
            .hashJoinInner(
                matchScan("u"),
                {.keys = {{"t_k = u_k"}}, .outputColumnNames = {{"t_k"}}})
            .inference("test_inference(t_k) as e")
            .filter("cardinality(e) > length(t_k)")
            .project({"t_k"})
            .build());
  }
}

// A branch a form may skip cannot hold a call, which becomes a node that runs
// for every row.
TEST_F(InferenceTest, underGuardedInput) {
  const std::vector<std::pair<std::string, std::string>> cases = {
      {
          "SELECT CASE WHEN n_nationkey > 10 THEN test_inference(n_name) END "
          "FROM nation",
          "SWITCH: test_inference(n_name)",
      },
      {
          "SELECT coalesce(ARRAY[1.0], "
          "       CAST(test_inference(n_name) AS ARRAY(DOUBLE))) "
          "FROM nation",
          "COALESCE: CAST(test_inference(n_name) AS ARRAY<DOUBLE>)",
      },
  };
  for (const auto& [sql, expected] : cases) {
    SCOPED_TRACE(sql);
    VELOX_ASSERT_USER_THROW(
        toSingleNodePlan(sql),
        fmt::format("Inference function is not supported under {}", expected));
  }
}

TEST_F(InferenceTest, nested) {
  auto plan = toSingleNodePlan(
      "SELECT test_inference(test_summarize(n_name)) AS e FROM nation");

  // One node per call, innermost first; each reads the one below it.
  auto matcher = matchScan("nation")
                     .inference("test_summarize(n_name) as summary")
                     .project({"summary"})
                     .inference("test_inference(summary) as embedding")
                     .project({"embedding"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A call appearing more than once is evaluated once.
TEST_F(InferenceTest, repeatedCall) {
  auto plan = toSingleNodePlan(
      "SELECT test_inference(n_name)[1] AS a, test_inference(n_name)[2] AS b "
      "FROM nation");

  auto matcher = matchScan("nation")
                     .inference("test_inference(n_name) as e")
                     .project({"subscript(e, 1) as a", "subscript(e, 2) as b"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// A non-deterministic call is evaluated once per occurrence.
TEST_F(InferenceTest, repeatedNonDeterministicCall) {
  auto plan = toSingleNodePlan(
      "SELECT test_sample(n_name)[1] AS a, test_sample(n_name)[2] AS b "
      "FROM nation");

  auto matcher = matchScan("nation")
                     .inference("test_sample(n_name) as e1")
                     .project({"n_name", "subscript(e1, 1) as a"})
                     .inference("test_sample(n_name) as e2")
                     .project({"a", "subscript(e2, 2) as b"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// The call keeps its input batches while it runs, so a narrowing expression
// over a column it passes through is computed below it, and it carries the
// BIGINT instead of the string. An expression that reads the call's result
// splits: its part over the string is computed below the call.
TEST_F(InferenceTest, computedBelow) {
  {
    auto plan = toSingleNodePlan(
        "SELECT test_inference(n_name) AS e, length(n_comment) AS l "
        "FROM nation");

    auto matcher = matchScan("nation")
                       .project({"n_name", "length(n_comment) AS p"})
                       .inference("test_inference(n_name) as e")
                       .project({"e", "p"})
                       .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
  {
    auto plan = toSingleNodePlan(
        "SELECT cardinality(test_inference(n_name)) + length(n_comment) "
        "FROM nation");

    auto matcher = matchScan("nation")
                       .project({"n_name", "length(n_comment) AS p"})
                       .inference("test_inference(n_name) as e")
                       .project({"cardinality(e) + p"})
                       .build();
    AXIOM_ASSERT_PLAN(plan, matcher);
  }
}

// The call is evaluated below the Window that partitions by it.
TEST_F(InferenceTest, inWindowPartitionKey) {
  auto plan = toSingleNodePlan(
      "SELECT rank() OVER (PARTITION BY test_inference(n_name)[1] "
      "ORDER BY n_name) FROM nation");

  auto matcher =
      matchScan("nation")
          .inference("test_inference(n_name) as e")
          .project({"n_name", "subscript(e, 1) as p"})
          .window({"rank() OVER (PARTITION BY p ORDER BY n_name) as r"})
          .project({"r"})
          .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

// An aggregation above an inference call does not stream on a column the
// call's input is sorted on.
TEST_F(InferenceTest, aggregationAboveInference) {
  testConnector_->addTable("t", ROW({"x", "s"}, {BIGINT(), VARCHAR()}));

  auto plan = toSingleNodePlan(
      "SELECT x, max(test_summarize(s)) AS m "
      "FROM (SELECT x, s FROM t ORDER BY x LIMIT 10) "
      "GROUP BY x");

  auto matcher = matchScan("t")
                     .topN(10)
                     .inference("test_summarize(s) as summary")
                     .project({"x", "summary"})
                     .singleAggregation({"x"}, {"max(summary) as m"})
                     .build();
  AXIOM_ASSERT_PLAN(plan, matcher);
}

TEST_F(InferenceTest, inLambda) {
  VELOX_ASSERT_USER_THROW(
      toSingleNodePlan(
          "SELECT transform(ARRAY[n_name], x -> test_inference(x)) FROM nation"),
      "Inference function is not supported inside a lambda");
}

} // namespace
} // namespace facebook::axiom::optimizer
