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

#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include "axiom/connectors/tests/TestConnectorContext.h"
#include "axiom/logical_plan/DuckSql.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/tests/QueryTestBase.h"
#include "velox/exec/TableWriter.h"

namespace facebook::axiom::optimizer::test {
namespace {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

class TestConnectorQueryTest : public QueryTestBase {
 protected:
  static connector::ConnectorSessionPtr makeSession() {
    return connector::makeTestContext("test")->sessionFor(kTestConnectorId);
  }

  MultiFragmentPlanPtr appendTableWrite(
      const MultiFragmentPlanPtr& plan,
      const RowTypePtr& schema,
      const connector::ConnectorWriteHandlePtr& writeHandle) {
    EXPECT_EQ(plan->stages().size(), 1);
    const auto& stage = plan->stagePlan().root();

    auto source = stage.plan;
    auto handle = std::make_shared<core::InsertTableHandle>(
        kTestConnectorId,
        writeHandle->veloxHandle(),
        /*notNullColumns=*/folly::F14FastSet<std::string>{});
    auto write = std::make_shared<core::TableWriteNode>(
        "writenodeid",
        source->outputType(),
        schema->names(),
        /*columnStatsSpec=*/std::nullopt,
        std::move(handle),
        /*hasPartitioningScheme=*/false,
        exec::TableWriteTraits::outputType(std::nullopt),
        velox::connector::CommitStrategy::kTaskCommit,
        source);

    auto writeStage = stage;
    writeStage.plan = std::move(write);

    // Keep the original stage's recorded scans: the write wraps the
    // stage's plan, and its scans still need their scan records.
    return std::make_shared<MultiFragmentPlan>(
        std::vector<core::Stage>{std::move(writeStage)},
        folly::F14FastMap<int32_t, FragmentScans>{
            {stage.id, plan->scansOf(stage.id)}},
        options_);
  }

  const MultiFragmentPlan::Options options_{
      .maxRemotePartitions = 1,
      .maxLocalPartitions = 16};
};

TEST_F(TestConnectorQueryTest, selectFiltered) {
  auto data = makeRowVector(
      {"a", "b"},
      {
          makeFlatVector<int64_t>({0, 1, 2}),
          makeFlatVector<int64_t>({0, 10, 20}),
      });
  testConnector_->addTable("t", data->rowType())->addData(data);

  auto expected = makeRowVector({makeFlatVector<int64_t>({1, 2})});

  // Filter on a selected column.
  auto context = makeContext();
  {
    auto logicalPlan =
        lp::PlanBuilder(context).tableScan("t", {"a"}).filter("a > 0").build();
    runVelox(logicalPlan, options_).assertResults(expected);
  }

  // Filter on a column that is not selected: it must not appear in the output.
  {
    auto logicalPlan = lp::PlanBuilder(context)
                           .tableScan("t", {"a", "b"})
                           .filter("b > 0")
                           .project({"a"})
                           .build();
    runVelox(logicalPlan, options_).assertResults(expected);
  }
}

// The two sides of a self-join are separate table references, so their scans
// carry different IDs.
TEST_F(TestConnectorQueryTest, tableReferenceId) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan =
      parseSelect("SELECT count(*) FROM t x JOIN t y ON x.a = y.b");

  std::vector<int32_t> ids;
  const auto captureId = [&ids](const core::PlanNodePtr& node) {
    ids.push_back(node->as<core::TableScanNode>()
                      ->tableHandle()
                      ->asChecked<connector::TestTableHandle>()
                      ->tableReferenceId());
  };
  const auto table = SchemaTableName{"default", "t"}.toString();
  const auto matcher =
      core::PlanMatcherBuilder()
          .tableScan(table, captureId)
          .hashJoinInner(core::PlanMatcherBuilder().tableScan(table, captureId))
          .singleAggregation({}, {"count(*)"})
          .build();
  AXIOM_ASSERT_PLAN(toSingleNodePlan(logicalPlan), matcher);
  ASSERT_EQ(ids.size(), 2);
  EXPECT_NE(ids[0], ids[1]);
}

// Every emitted scan has a record. Constructing the
// plan checks each record against its scan node.
TEST_F(TestConnectorQueryTest, scanRecordsForEveryScan) {
  testConnector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  auto logicalPlan =
      parseSelect("SELECT count(*) FROM t x JOIN t y ON x.a = y.b");
  auto query = planVelox(logicalPlan, options_);
  ASSERT_NE(query.plan, nullptr);

  size_t numScans{0};
  for (const auto& stage : query.plan->stages()) {
    numScans += query.plan->scansOf(stage.id).scans.size();
  }
  EXPECT_EQ(numScans, 2);
}

TEST_F(TestConnectorQueryTest, writeFiltered) {
  auto vector = makeRowVector(
      {"b", "c"},
      {makeFlatVector<int64_t>({0, 1, 2}),
       makeFlatVector<StringView>({"str", "ing", "val"})});
  auto schema = vector->rowType();

  auto table = testConnector_->addTable("u", schema);
  EXPECT_NE(table, nullptr);

  auto context = lp::DuckSql::context();
  auto logicalPlan =
      lp::PlanBuilder(context).values({vector}).filter("b < 2").build();
  auto expected = makeRowVector({
      makeFlatVector<int64_t>({0, 1}),
      makeFlatVector<StringView>({"str", "ing"}),
      makeFlatVector<int64_t>({0, 1}),
  });

  auto fragmentedPlan = planVelox(logicalPlan, options_);
  auto writeHandle = testConnector_->metadata()->beginWrite(
      makeSession(), table, connector::WriteKind::kInsert, /*explain=*/false);
  fragmentedPlan.plan =
      appendTableWrite(fragmentedPlan.plan, schema, writeHandle);
  runFragmentedPlan(fragmentedPlan);
  testConnector_->metadata()
      ->finishWrite(
          makeSession(), writeHandle, /*writeResults=*/{}, nullptr, {})
      .get();

  EXPECT_EQ(table->data().size(), 1);
  auto actual = table->data().front();
  velox::test::assertEqualVectors(actual, expected);
}

// Planning finishes for a chain of CTEs whose steps each read the previous
// column twice, including from inside a lambda body. Expanding every reference
// would visit 2^depth paths and never finish.
TEST_F(TestConnectorQueryTest, sharedSubexpressionPlanning) {
  testConnector_->addTable("t", ROW("x", BIGINT()));

  constexpr int kDepth = 64;
  for (const std::string_view step :
       {"x * x", "element_at(transform(ARRAY[x], e -> e * x), 1)"}) {
    SCOPED_TRACE(step);
    std::string sql = "WITH t0 AS (SELECT x FROM t)";
    for (int i = 1; i <= kDepth; ++i) {
      sql +=
          fmt::format(", t{0} AS (SELECT {2} AS x FROM t{1})", i, i - 1, step);
    }
    sql += fmt::format(" SELECT x FROM t{}", kDepth);

    auto logicalPlan = parseSelect(sql);
    ASSERT_NO_THROW(toSingleNodePlan(logicalPlan));
  }
}

// A wide same-operator OR chain flattens into one n-ary call and executes;
// without flattening the left-nested tree would exceed the nesting depth cap.
TEST_F(TestConnectorQueryTest, wideOrChainExecutes) {
  auto data = makeNamedRowVector("a", makeFlatVector<int64_t>({-1, 0, 1, 2}));
  testConnector_->addTable("t", data->rowType())->addData(data);

  // Well past the 512 nesting depth cap (a pre-flatten tree would be rejected),
  // kept small enough to plan and execute quickly.
  constexpr uint32_t kWidth = 5'000;
  std::string sql = "SELECT a FROM t WHERE a = 0";
  for (uint32_t i = 1; i < kWidth; ++i) {
    sql += fmt::format(" OR a = {}", i);
  }

  auto expected = makeRowVector({makeFlatVector<int64_t>({0, 1, 2})});
  auto logicalPlan = parseSelect(sql);
  runVelox(logicalPlan, options_).assertResults(expected);
}

// Wide correlated ORs produce per-column filters without introducing deeply
// nested expressions.
TEST_F(TestConnectorQueryTest, wideCorrelatedOrChainExecutes) {
  auto data = makeRowVector(
      {"a", "b"},
      {
          makeFlatVector<int64_t>({-1, 0, 1, 2}),
          makeFlatVector<int64_t>({-1, 0, 1, 2}),
      });
  testConnector_->addTable("t", data->rowType())->addData(data);

  constexpr uint32_t kWidth = 5'000;
  std::string sql = "SELECT a, b FROM t WHERE (a = 0 AND b = 0)";
  for (uint32_t i = 1; i < kWidth; ++i) {
    sql += fmt::format(" OR (a = {0} AND b = {0})", i);
  }

  auto expected = makeRowVector({
      makeFlatVector<int64_t>({0, 1, 2}),
      makeFlatVector<int64_t>({0, 1, 2}),
  });
  auto logicalPlan = parseSelect(sql);
  runVelox(logicalPlan, options_).assertResults(expected);
}

} // namespace
} // namespace facebook::axiom::optimizer::test
