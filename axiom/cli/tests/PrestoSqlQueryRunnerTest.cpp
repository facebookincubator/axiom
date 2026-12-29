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

#include "axiom/cli/PrestoSqlQueryRunner.h"
#include <folly/CancellationToken.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Cleanup.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/ScopeExit.h>
#include <folly/coro/Task.h>
#include <folly/coro/WithCancellation.h>
#include <folly/dynamic.h>
#include <folly/executors/FunctionScheduler.h>
#include <folly/init/Init.h>
#include <folly/synchronization/Baton.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <stdexcept>
#include "axiom/application/QueryIdGenerator.h"
#include "axiom/cli/Connectors.h"
#include "axiom/cli/common/ComponentMetrics.h"
#include "axiom/cli/common/QueryRuntimeStats.h"
#include "axiom/cli/tests/PrestoSqlQueryRunnerTestBase.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/runner/QueryProgress.h"
#include "axiom/sql/presto/PrestoSqlError.h"
#include "axiom/sql/presto/tests/ExpectPrestoSqlError.h"
#include "velox/common/base/VeloxException.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/file/PlainUserNameTokenProvider.h"
#include "velox/functions/prestosql/types/TimestampWithTimeZoneType.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;

namespace axiom::sql {
namespace {

namespace runner = facebook::axiom::runner;

class PrestoSqlQueryRunnerTest : public PrestoSqlQueryRunnerTestBase {
 protected:
  // Collects the complete stream for assertions across chunk shapes.
  std::vector<PrestoSqlQueryRunner::SqlResultChunk> collectChunks(
      std::string_view sql,
      PrestoSqlQueryRunner::RunOptions options) {
    return folly::coro::blockingWait(
        folly::coro::co_invoke(
            [&]() -> folly::coro::Task<
                      std::vector<PrestoSqlQueryRunner::SqlResultChunk>> {
              std::vector<PrestoSqlQueryRunner::SqlResultChunk> chunks;
              auto&& [generator] = co_await folly::coro::co_scope_exit(
                  folly::coro::co_cleanup,
                  runner_->co_run(std::string(sql), std::move(options)));
              while (auto chunk = co_await generator.next()) {
                chunks.push_back(std::move(*chunk));
              }
              co_return chunks;
            }));
  }

  // Asserts SHOW SCHEMAS returns exactly 'expected', in order.
  void assertSchemas(const std::vector<std::string>& expected) {
    auto result = run("SHOW SCHEMAS");
    ASSERT_FALSE(result.message.has_value());
    ASSERT_EQ(1, result.results.size());
    test::assertEqualVectors(
        result.results[0],
        makeNamedRowVector("Schema", makeFlatVector(expected)));
  }

  // Asserts 'query' (SHOW TABLES by default) returns exactly 'expected', in
  // order.
  void assertTables(
      const std::vector<std::string>& expected,
      const std::string& query = "SHOW TABLES") {
    auto result = run(query);
    ASSERT_FALSE(result.message.has_value());
    ASSERT_EQ(1, result.results.size());
    test::assertEqualVectors(
        result.results[0],
        makeNamedRowVector("Table", makeFlatVector(expected)));
  }

  // Asserts SHOW SESSION LIKE 'name' reports the given current value and
  // default.
  void assertSessionProperty(
      std::string_view name,
      std::string_view expectedValue,
      std::string_view expectedDefault) {
    SCOPED_TRACE(name);
    auto row = fetchSingleRow(fmt::format("SHOW SESSION LIKE '{}'", name));
    ASSERT_EQ(row->childrenSize(), 5);
    EXPECT_EQ(
        row->childAt(0)->as<SimpleVector<StringView>>()->valueAt(0), name);
    EXPECT_EQ(
        row->childAt(1)->as<SimpleVector<StringView>>()->valueAt(0),
        expectedValue);
    EXPECT_EQ(
        row->childAt(2)->as<SimpleVector<StringView>>()->valueAt(0),
        expectedDefault);
  }
};

// Runners with the same catalog name resolve their own metadata and execution
// connector.
TEST_F(PrestoSqlQueryRunnerTest, independentCatalogs) {
  std::shared_ptr<facebook::axiom::connector::TestConnector> firstConnector;
  auto first = makeRunner([&](facebook::axiom::Connectors& connectors) {
    firstConnector =
        std::dynamic_pointer_cast<facebook::axiom::connector::TestConnector>(
            connectors.registerTestConnector("test"));
    connectors.registerTestConnector("first_only");
    return std::make_pair(std::string{"test"}, kDefaultSchema);
  });
  first->registerSystemCatalog();
  ASSERT_NE(firstConnector, nullptr);
  firstConnector->addTable("t", ROW("a", BIGINT()))
      ->addData(makeRowVector({makeFlatVector<int64_t>({11})}));

  std::shared_ptr<facebook::axiom::connector::TestConnector> secondConnector;
  auto second = makeRunner([&](facebook::axiom::Connectors& connectors) {
    secondConnector =
        std::dynamic_pointer_cast<facebook::axiom::connector::TestConnector>(
            connectors.registerTestConnector("test"));
    connectors.registerTestConnector("second_only");
    return std::make_pair(std::string{"test"}, kDefaultSchema);
  });
  second->registerSystemCatalog();
  ASSERT_NE(secondConnector, nullptr);
  secondConnector->addTable("u", ROW("a", BIGINT()))
      ->addData(makeRowVector({makeFlatVector<int64_t>({22})}));

  test::assertEqualVectors(
      first->run("SELECT a FROM t", {}).results.at(0),
      makeRowVector({makeFlatVector<int64_t>({11})}));
  test::assertEqualVectors(
      second->run("SELECT a FROM u", {}).results.at(0),
      makeRowVector({makeFlatVector<int64_t>({22})}));

  test::assertEqualVectors(
      first
          ->run(
              "SELECT catalog_name FROM "
              "first_only.information_schema.schemata "
              "WHERE schema_name = 'information_schema'",
              {})
          .results.at(0),
      makeRowVector({makeFlatVector<std::string>({"first_only"})}));
  test::assertEqualVectors(
      second
          ->run(
              "SELECT catalog_name FROM "
              "second_only.information_schema.schemata "
              "WHERE schema_name = 'information_schema'",
              {})
          .results.at(0),
      makeRowVector({makeFlatVector<std::string>({"second_only"})}));
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      second->run(
          "SELECT catalog_name FROM "
          "first_only.information_schema.schemata",
          {}),
      "Catalog not found: first_only");
  first.reset();
  test::assertEqualVectors(
      second->run("SELECT a FROM u", {}).results.at(0),
      makeRowVector({makeFlatVector<int64_t>({22})}));
}

// Runners over child registries of shared ones each report their own session
// from their own system catalog, which the shared registries never hold.
TEST_F(PrestoSqlQueryRunnerTest, systemCatalog) {
  auto sharedConnectors = connector::ConnectorRegistry::create();
  auto sharedMetadata =
      facebook::axiom::connector::ConnectorMetadataRegistry::create();
  facebook::axiom::Connectors{*sharedConnectors, *sharedMetadata}
      .registerTestConnector("test");

  auto tokyoConnectors =
      connector::ConnectorRegistry::create(sharedConnectors.get());
  auto tokyoMetadata =
      facebook::axiom::connector::ConnectorMetadataRegistry::create(
          sharedMetadata.get());
  auto parisConnectors =
      connector::ConnectorRegistry::create(sharedConnectors.get());
  auto parisMetadata =
      facebook::axiom::connector::ConnectorMetadataRegistry::create(
          sharedMetadata.get());

  const auto newRunner = [](auto& connectors, auto& metadata) {
    auto runner = std::make_unique<PrestoSqlQueryRunner>(
        "test_user", connectors, metadata);
    runner->initialize(
        []() { return std::make_pair(std::string{"test"}, kDefaultSchema); });
    runner->registerSystemCatalog();
    return runner;
  };
  const auto sessionTimezone = [](PrestoSqlQueryRunner& runner) {
    return runner
        .run(
            "SELECT current_value "
            "FROM system.metadata.session_properties "
            "WHERE component = 'execution' AND name = 'session_timezone'",
            {})
        .results.at(0);
  };

  auto tokyo = newRunner(*tokyoConnectors, *tokyoMetadata);
  tokyo->run("SET SESSION execution.session_timezone = 'Asia/Tokyo'", {});
  auto paris = newRunner(*parisConnectors, *parisMetadata);
  paris->run("SET SESSION execution.session_timezone = 'Europe/Paris'", {});

  test::assertEqualVectors(
      sessionTimezone(*tokyo),
      makeRowVector({makeFlatVector<std::string>({"Asia/Tokyo"})}));
  test::assertEqualVectors(
      sessionTimezone(*paris),
      makeRowVector({makeFlatVector<std::string>({"Europe/Paris"})}));
  EXPECT_EQ(
      sharedConnectors->find(PrestoSqlQueryRunner::kSystemCatalog), nullptr);
  EXPECT_EQ(
      sharedMetadata->find(PrestoSqlQueryRunner::kSystemCatalog), nullptr);

  VELOX_ASSERT_THROW(
      tokyo->registerSystemCatalog(),
      "The registries already hold a catalog named system");
}

// A runner initializes once.
TEST_F(PrestoSqlQueryRunnerTest, initializeOnce) {
  const auto initializeConnectors = []() {
    return std::make_pair(std::string{"test"}, kDefaultSchema);
  };
  VELOX_ASSERT_THROW(
      runner_->initialize(initializeConnectors),
      "PrestoSqlQueryRunner::initialize() must be called only once");
}

TEST_F(PrestoSqlQueryRunnerTest, runSingleStatement) {
  {
    const auto result = run("SELECT 1");

    EXPECT_FALSE(result.message.has_value());
    ASSERT_EQ(result.results.size(), 1);
    const auto& batch = result.results.front();
    ASSERT_NE(batch, nullptr);
    VELOX_EXPECT_EQ_TYPES(result.resultType, batch->rowType());
    test::assertEqualVectors(
        batch, makeRowVector({makeFlatVector<int32_t>({1})}));
  }

  {
    const auto result = run("SELECT CAST(1 AS BIGINT) AS value WHERE false");

    EXPECT_FALSE(result.message.has_value());
    EXPECT_TRUE(result.results.empty());
    VELOX_EXPECT_EQ_TYPES(result.resultType, ROW("value", BIGINT()));
  }
}

TEST_F(PrestoSqlQueryRunnerTest, executionTimeout) {
  // A six-way cross join over 25 rows produces 25^6 = ~244M rows, far more than
  // can be processed within the 10ms deadline, and the max of the concatenated
  // values cannot be short-circuited, so the run is still executing when the
  // deadline elapses and fails with a timeout user error. A single worker keeps
  // the plan to one fragment with no exchange: cancelling a multi-stage query
  // can leave a LocalExchangeSource pinning its memory pool until process exit
  // (the arbitrator then aborts), and a single-fragment plan avoids that.
  testConnector_->addTable("t", ROW("s", VARCHAR()))
      ->addData(makeRowVector({makeFlatVector<std::string>(
          25, [](auto row) { return fmt::format("value_{:04d}", row); })}));

  PrestoSqlQueryRunner::RunOptions options;
  options.timeoutMicros = 10'000; // 10ms
  options.numWorkers = 1;
  options.numDrivers = 1;
  VELOX_ASSERT_THROW(
      runner_->run(
          "SELECT max(a.s || b.s || c.s || d.s || e.s || f.s) "
          "FROM t a, t b, t c, t d, t e, t f",
          options),
      "exceeded maximum time limit");
}

TEST_F(PrestoSqlQueryRunnerTest, externalCancellation) {
  // A token cancelled before co_run() is observed as the query starts executing
  // -- the runner trips its cancellation callback before producing any output
  // -- so the outcome is deterministic regardless of the table contents.
  // co_run() surfaces the cancellation as a dedicated QueryCancelledError so a
  // client can report a user cancel plainly.
  testConnector_->addTable("t", ROW("c", BIGINT()));
  PrestoSqlQueryRunner::RunOptions options;
  folly::CancellationSource source;
  source.requestCancellation();

  // onComplete still fires for a cancellation, marking it distinctly: cancelled
  // is true and errorInfo is unset, so telemetry can tell it apart from a
  // successful empty result (which would also carry no errorInfo).
  std::optional<QueryCompletionInfo> completion;
  options.onComplete = [&](const QueryCompletionInfo& info) {
    completion = info;
  };

  // Cancellation is composed structurally onto the co_run() consumption.
  EXPECT_THROW(
      folly::coro::blockingWait(
          folly::coro::co_withCancellation(
              source.getToken(),
              folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
                auto&& [generator] = co_await folly::coro::co_scope_exit(
                    folly::coro::co_cleanup,
                    runner_->co_run("SELECT count(*) FROM t", options));
                while (co_await generator.next()) {
                }
              }))),
      QueryCancelledError);

  ASSERT_TRUE(completion.has_value());
  EXPECT_TRUE(completion->cancelled);
  EXPECT_FALSE(completion->errorInfo.has_value());
}

TEST_F(PrestoSqlQueryRunnerTest, runHonorsCancellationToken) {
  // run() composes RunOptions::cancellationToken onto its co_run() drain: a
  // token tripped before the call surfaces as QueryCancelledError. This is the
  // synchronous cancellation path -- run(), not the co_run() generator.
  testConnector_->addTable("t", ROW("c", BIGINT()));

  folly::CancellationSource source;
  source.requestCancellation();

  std::optional<QueryCompletionInfo> completion;
  PrestoSqlQueryRunner::RunOptions options;
  options.cancellationToken = source.getToken();
  options.onComplete = [&](const QueryCompletionInfo& info) {
    completion = info;
  };

  EXPECT_THROW(
      runner_->run("SELECT count(*) FROM t", options), QueryCancelledError);

  ASSERT_TRUE(completion.has_value());
  EXPECT_TRUE(completion->cancelled);
  EXPECT_FALSE(completion->errorInfo.has_value());
}

TEST_F(PrestoSqlQueryRunnerTest, coRunYieldsChunks) {
  // co_run() distinguishes batch results, empty SELECT metadata, and status
  // messages through separate chunk shapes.
  {
    const auto chunks = collectChunks("SELECT 1", {});
    ASSERT_EQ(chunks.size(), 1);
    const auto& chunk = chunks[0];
    EXPECT_FALSE(chunk.message.has_value());
    ASSERT_NE(chunk.batch, nullptr);
    VELOX_EXPECT_EQ_TYPES(chunk.batchType, chunk.batch->rowType());
    test::assertEqualVectors(
        chunk.batch, makeRowVector({makeFlatVector<int32_t>({1})}));
  }

  {
    const auto chunks =
        collectChunks("SELECT CAST(1 AS BIGINT) AS value WHERE false", {});
    ASSERT_EQ(chunks.size(), 1);
    const auto& chunk = chunks[0];
    EXPECT_FALSE(chunk.message.has_value());
    EXPECT_EQ(chunk.batch, nullptr);
    VELOX_EXPECT_EQ_TYPES(chunk.batchType, ROW("value", BIGINT()));
  }

  {
    const auto chunks = collectChunks("EXPLAIN (TYPE LOGICAL) SELECT 1", {});
    ASSERT_EQ(chunks.size(), 1);
    const auto& chunk = chunks[0];
    EXPECT_EQ(chunk.batchType, nullptr);
    EXPECT_TRUE(chunk.message.has_value());
    EXPECT_EQ(chunk.batch, nullptr);
  }
}

CO_TEST_F(PrestoSqlQueryRunnerTest, coRunEarlyStop) {
  {
    auto&& [unpulled] = co_await folly::coro::co_scope_exit(
        folly::coro::co_cleanup, runner_->co_run("SELECT 0", {}));
    co_await std::move(unpulled).cleanup();
  }

  constexpr int64_t kNumRows = 100'000;
  testConnector_->addTable("t", ROW("c", BIGINT()))
      ->addData(makeRowVector({makeFlatVector<int64_t>(
          kNumRows, [](auto row) { return static_cast<int64_t>(row); })}));

  auto completion = std::make_shared<std::optional<QueryCompletionInfo>>();
  facebook::axiom::QueryRuntimeStats stats;
  PrestoSqlQueryRunner::RunOptions options;
  options.componentStatWriterProvider = [&](std::string_view componentId) {
    return stats.writerFor(componentId);
  };
  options.onComplete = [completion](const QueryCompletionInfo& info) {
    *completion = info;
  };
  int64_t numRowsRead{0};
  {
    auto&& [generator] = co_await folly::coro::co_scope_exit(
        folly::coro::co_cleanup,
        runner_->co_run("SELECT c FROM t", std::move(options)));
    auto first = co_await generator.next();
    CO_ASSERT_TRUE(first.has_value());
    CO_ASSERT_NE(first->batch, nullptr);
    numRowsRead = first->batch->size();
    co_await std::move(generator).cleanup();
  }

  CO_ASSERT_TRUE(completion->has_value());
  EXPECT_TRUE(completion->value().cancelled);
  EXPECT_FALSE(completion->value().errorInfo.has_value());
  EXPECT_EQ(completion->value().numOutputRows, numRowsRead);
  EXPECT_GT(completion->value().timing.execute, 0);

  const auto metrics =
      stats.toMap(facebook::axiom::QueryRuntimeStats::KeySeparator::kSlash);
  const auto executeCpuMetric = metrics.find(
      facebook::axiom::QueryRuntimeStats::qualifiedKey(
          facebook::axiom::ComponentMetrics::kCli,
          facebook::axiom::ComponentMetrics::kExecuteCpuNanos,
          facebook::axiom::QueryRuntimeStats::KeySeparator::kSlash));
  CO_ASSERT_NE(executeCpuMetric, metrics.end());
  EXPECT_EQ(executeCpuMetric->second.count, 1);

  const auto result = runner_->run("SELECT 2", {});
  CO_ASSERT_EQ(result.results.size(), 1);
  test::assertEqualVectors(
      result.results.front(), makeRowVector({makeFlatVector<int32_t>({2})}));
}

CO_TEST_F(PrestoSqlQueryRunnerTest, overlappingQueries) {
  // A query runs to completion while another query on the same runner is still
  // streaming, and the streaming query then delivers all of its rows.
  constexpr int64_t kNumRows = 100'000;
  testConnector_->addTable("t", ROW("c", BIGINT()))
      ->addData(makeRowVector({makeFlatVector<int64_t>(
          kNumRows, [](auto row) { return static_cast<int64_t>(row); })}));

  int64_t numRowsRead{0};
  {
    auto&& [generator] = co_await folly::coro::co_scope_exit(
        folly::coro::co_cleanup, runner_->co_run("SELECT c FROM t", {}));
    auto first = co_await generator.next();
    CO_ASSERT_TRUE(first.has_value());
    CO_ASSERT_NE(first->batch, nullptr);
    numRowsRead = first->batch->size();

    {
      auto&& [countGenerator] = co_await folly::coro::co_scope_exit(
          folly::coro::co_cleanup,
          runner_->co_run("SELECT count(*) FROM t", {}));
      std::vector<RowVectorPtr> countBatches;
      while (auto chunk = co_await countGenerator.next()) {
        if (chunk->batch != nullptr) {
          countBatches.push_back(std::move(chunk->batch));
        }
      }
      CO_ASSERT_EQ(countBatches.size(), 1);
      test::assertEqualVectors(
          countBatches.front(),
          makeRowVector({makeFlatVector<int64_t>({kNumRows})}));
    }

    while (auto chunk = co_await generator.next()) {
      if (chunk->batch != nullptr) {
        numRowsRead += chunk->batch->size();
      }
    }
  }
  EXPECT_EQ(numRowsRead, kNumRows);
}

TEST_F(PrestoSqlQueryRunnerTest, coRunRowCountAcrossChunks) {
  // A multi-row SELECT is delivered as one or more batch chunks; the row count
  // summed across chunks and the reported numOutputRows both match the input.
  constexpr int64_t kNumRows = 2500;
  testConnector_->addTable("t", ROW("c", BIGINT()))
      ->addData(makeRowVector({makeFlatVector<int64_t>(
          kNumRows, [](auto row) { return static_cast<int64_t>(row); })}));

  std::optional<QueryCompletionInfo> completion;
  PrestoSqlQueryRunner::RunOptions options;
  options.onComplete = [&](const QueryCompletionInfo& info) {
    completion = info;
  };

  int64_t totalRows = 0;
  const auto chunks = collectChunks("SELECT c FROM t", options);
  for (const auto& chunk : chunks) {
    EXPECT_FALSE(chunk.message.has_value());
    if (chunk.batch != nullptr) {
      VELOX_EXPECT_EQ_TYPES(chunk.batchType, chunk.batch->rowType());
      totalRows += chunk.batch->size();
    }
  }

  EXPECT_EQ(totalRows, kNumRows);
  ASSERT_TRUE(completion.has_value());
  EXPECT_EQ(completion->numOutputRows, kNumRows);
  EXPECT_FALSE(completion->cancelled);
  EXPECT_FALSE(completion->errorInfo.has_value());
}

TEST_F(PrestoSqlQueryRunnerTest, coRunCancelMidStream) {
  // Cancelling after a batch, while the query is still producing rows, surfaces
  // QueryCancelledError and still reaps (onComplete marks cancelled, no
  // errorInfo). numWorkers=1 keeps it single-fragment so cancel does not leave
  // a LocalExchangeSource pinned.
  testConnector_->addTable("t", ROW("s", VARCHAR()))
      ->addData(makeRowVector({makeFlatVector<std::string>(
          25, [](auto row) { return fmt::format("value_{:04d}", row); })}));

  std::optional<QueryCompletionInfo> completion;
  PrestoSqlQueryRunner::RunOptions options;
  options.numWorkers = 1;
  options.numDrivers = 1;
  options.onComplete = [&](const QueryCompletionInfo& info) {
    completion = info;
  };

  folly::CancellationSource source;
  EXPECT_THROW(
      folly::coro::blockingWait(
          folly::coro::co_withCancellation(
              source.getToken(),
              folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
                // A six-way cross join streams ~244M rows, so the query is
                // still producing long after the first batch.
                auto&& [generator] = co_await folly::coro::co_scope_exit(
                    folly::coro::co_cleanup,
                    runner_->co_run(
                        "SELECT a.s FROM t a, t b, t c, t d, t e, t f",
                        options));
                bool cancelled = false;
                while (auto chunk = co_await generator.next()) {
                  if (!cancelled) {
                    source.requestCancellation();
                    cancelled = true;
                  }
                }
              }))),
      QueryCancelledError);

  ASSERT_TRUE(completion.has_value());
  EXPECT_TRUE(completion->cancelled);
  EXPECT_FALSE(completion->errorInfo.has_value());
}

TEST_F(PrestoSqlQueryRunnerTest, coRunErrorSurfacesFromGenerator) {
  // A runtime error during execution surfaces from the consumer's next() and
  // still fires onComplete with errorInfo (not cancelled).
  testConnector_->addTable("t", ROW("c", BIGINT()))
      ->addData(makeRowVector({makeFlatVector<int64_t>(
          2500, [](auto row) { return static_cast<int64_t>(row); })}));

  std::optional<QueryCompletionInfo> completion;
  PrestoSqlQueryRunner::RunOptions options;
  options.onComplete = [&](const QueryCompletionInfo& info) {
    completion = info;
  };

  // Divides by zero at c == 2000 (not constant-foldable), erroring during
  // execution after earlier rows have streamed.
  EXPECT_THROW(
      folly::coro::blockingWait(
          folly::coro::co_invoke([&]() -> folly::coro::Task<void> {
            auto&& [generator] = co_await folly::coro::co_scope_exit(
                folly::coro::co_cleanup,
                runner_->co_run("SELECT 1 / (c - 2000) FROM t", options));
            while (co_await generator.next()) {
            }
          })),
      VeloxException);

  ASSERT_TRUE(completion.has_value());
  EXPECT_FALSE(completion->cancelled);
  EXPECT_TRUE(completion->errorInfo.has_value());
  EXPECT_GT(completion->timing.execute, 0);
}

TEST_F(PrestoSqlQueryRunnerTest, currentUser) {
  // CURRENT_USER returns the user passed to the PrestoSqlQueryRunner
  // constructor.
  EXPECT_EQ(fetchSingleValue<std::string>("SELECT CURRENT_USER"), "test_user");
}

TEST_F(PrestoSqlQueryRunnerTest, runRejectsMultipleStatements) {
  VELOX_ASSERT_THROW(run("SELECT 1; SELECT 2"), "Expected a single statement");
}

TEST_F(PrestoSqlQueryRunnerTest, parseAndRunMixedStatementTypes) {
  auto statements = runner_->parseMultiple(
      "SELECT 42; SELECT CAST(1 AS BIGINT) AS value WHERE false; "
      "EXPLAIN (TYPE LOGICAL) SELECT 1; select 7",
      {},
      /*context=*/nullptr,
      /*queryCtx=*/nullptr);
  ASSERT_EQ(4, statements.size());

  auto selectResult = runner_->runUnchecked(*statements[0], {});
  ASSERT_FALSE(selectResult.message.has_value());
  ASSERT_EQ(selectResult.results.size(), 1);
  const auto& selectBatch = selectResult.results.front();
  ASSERT_NE(selectBatch, nullptr);
  VELOX_EXPECT_EQ_TYPES(selectResult.resultType, selectBatch->rowType());
  test::assertEqualVectors(
      selectBatch, makeRowVector({makeFlatVector<int32_t>({42})}));

  auto emptyResult = runner_->runUnchecked(*statements[1], {});
  ASSERT_FALSE(emptyResult.message.has_value());
  EXPECT_TRUE(emptyResult.results.empty());
  VELOX_EXPECT_EQ_TYPES(emptyResult.resultType, ROW("value", BIGINT()));

  auto explainResult = runner_->runUnchecked(*statements[2], {});
  ASSERT_TRUE(explainResult.message.has_value());
  ASSERT_FALSE(explainResult.message.value().empty());

  auto lastResult = runner_->runUnchecked(*statements[3], {});
  ASSERT_FALSE(lastResult.message.has_value());
  test::assertEqualVectors(
      lastResult.results[0], makeRowVector({makeFlatVector<int32_t>({7})}));
}

// The connector sees whether the query writes, including an EXPLAIN ANALYZE of
// a write.
TEST_F(PrestoSqlQueryRunnerTest, queryKind) {
  using facebook::axiom::connector::QueryKind;
  testConnector_->addTable("t", ROW("a", BIGINT()));

  std::vector<std::optional<QueryKind>> kinds;
  testConnector_->setOnListPartitions(
      [&](const facebook::axiom::connector::ConnectorSession& session) {
        kinds.push_back(session.queryKind());
      });

  const std::vector<std::pair<std::string_view, QueryKind>> statements = {
      {"SELECT a FROM t", QueryKind::kRead},
      {"INSERT INTO t SELECT a FROM t", QueryKind::kWrite},
      {"EXPLAIN ANALYZE SELECT a FROM t", QueryKind::kRead},
      {"EXPLAIN ANALYZE INSERT INTO t SELECT a FROM t", QueryKind::kWrite},
  };
  for (const auto& [sql, kind] : statements) {
    SCOPED_TRACE(sql);
    kinds.clear();
    run(sql);
    ASSERT_EQ(kinds.size(), 1);
    EXPECT_EQ(kinds[0], kind);
  }
}

// The connector sees the token provider execution uses: run() uses the
// permission check's and rejects the caller's, and runUnchecked() uses the
// caller's.
TEST_F(PrestoSqlQueryRunnerTest, tokenProvider) {
  using filesystems::PlainUserNameTokenProvider;
  using filesystems::TokenProvider;
  std::shared_ptr<TokenProvider> checked;
  auto runner = makeRunner(
      "test_token",
      {},
      [&](std::string_view,
          const auto&,
          std::string_view,
          std::string_view,
          std::optional<std::string_view>,
          const auto&,
          const auto&,
          const auto*) { return checked; });
  testConnector_->addTable("t", ROW("a", BIGINT()));

  std::vector<std::shared_ptr<TokenProvider>> providers;
  testConnector_->setOnListPartitions(
      [&](const facebook::axiom::connector::ConnectorSession& session) {
        providers.push_back(session.tokenProvider());
      });

  const auto caller = std::make_shared<PlainUserNameTokenProvider>("caller");
  const auto granted = std::make_shared<PlainUserNameTokenProvider>("checked");
  checked = granted;
  runner->run("SELECT a FROM t", {});
  checked = nullptr;
  runner->run("SELECT a FROM t", {});
  VELOX_ASSERT_THROW(
      runner->run("SELECT a FROM t", {.tokenProvider = caller}),
      "run() must not get a token provider: the permission check provides it");
  const auto statements = runner->parseMultiple(
      "SELECT a FROM t", {}, /*context=*/nullptr, /*queryCtx=*/nullptr);
  runner->runUnchecked(*statements[0], {.tokenProvider = caller});

  EXPECT_THAT(providers, ::testing::ElementsAre(granted, nullptr, caller));
}

TEST_F(PrestoSqlQueryRunnerTest, callerCredentials) {
  struct TestCredentials : CallerCredentials {
    explicit TestCredentials(std::string value) : value{std::move(value)} {}

    const std::string value;
  };

  std::vector<std::optional<std::string>> received;
  auto runner = makeRunner(
      "test_credentials",
      {},
      [&](std::string_view,
          const auto&,
          std::string_view,
          std::string_view,
          std::optional<std::string_view>,
          const auto&,
          const auto&,
          const CallerCredentials* credentials) {
        if (credentials == nullptr) {
          received.emplace_back(std::nullopt);
        } else {
          received.emplace_back(
              dynamic_cast<const TestCredentials&>(*credentials).value);
        }
        return nullptr;
      });
  testConnector_->addTable("t", ROW("a", BIGINT()));

  runner->run(
      "SELECT a FROM t",
      {.callerCredentials = std::make_shared<const TestCredentials>("first")});
  runner->run(
      "SELECT a FROM t",
      {.callerCredentials = std::make_shared<const TestCredentials>("second")});
  runner->run("SELECT a FROM t", {});
  EXPECT_THAT(
      received, ::testing::ElementsAre("first", "second", std::nullopt));
}

// Each way to run a query that skips the permission check rejects caller
// credentials.
TEST_F(PrestoSqlQueryRunnerTest, callerCredentialsWithoutPermissionCheck) {
  auto runner = makeRunner("test_unchecked_credentials");
  testConnector_->addTable("t", ROW("a", BIGINT()));
  const auto credentials = std::make_shared<const CallerCredentials>();

  VELOX_ASSERT_THROW(
      runner->run("SELECT a FROM t", {.callerCredentials = credentials}),
      "run() must not get caller credentials without a permission check");
  const auto statements = runner->parseMultiple(
      "SELECT a FROM t", {}, /*context=*/nullptr, /*queryCtx=*/nullptr);
  VELOX_ASSERT_THROW(
      runner->runUnchecked(*statements[0], {.callerCredentials = credentials}),
      "runUnchecked() must not get caller credentials");
  VELOX_ASSERT_THROW(
      runner->executeSelectOrInsert(
          *statements[0], {.callerCredentials = credentials}),
      "executeSelectOrInsert() must not get caller credentials");
}

TEST_F(PrestoSqlQueryRunnerTest, multipleRunnerInstances) {
  auto a = makeRunner("test_a");
  auto b = makeRunner("test_b");

  auto resultA = a->run("SELECT 1", {});
  auto resultB = b->run("SELECT 1 + 2, 'foo'", {});

  ASSERT_FALSE(resultA.message.has_value());
  ASSERT_EQ(1, resultA.results.size());

  test::assertEqualVectors(
      resultA.results[0], makeRowVector({makeFlatVector<int32_t>({1})}));

  ASSERT_FALSE(resultB.message.has_value());
  ASSERT_EQ(1, resultB.results.size());

  test::assertEqualVectors(
      resultB.results[0],
      makeRowVector({
          makeFlatVector<int32_t>({3}),
          makeFlatVector<std::string>({"foo"}),
      }));
}

TEST_F(PrestoSqlQueryRunnerTest, invalidStatementThrows) {
  EXPECT_THROW(run("INVALID SYNTAX HERE"), std::exception);
}

TEST_F(PrestoSqlQueryRunnerTest, parseMultipleWithInvalidStatement) {
  EXPECT_THROW(
      runner_->parseMultiple(
          "SELECT 1; INVALID; SELECT 2",
          {},
          /*context=*/nullptr,
          /*queryCtx=*/nullptr),
      std::exception);
}

TEST_F(PrestoSqlQueryRunnerTest, createTableRunsWritePath) {
  // Connectors that commit a new table in finishWrite (not createTable) rely on
  // CREATE TABLE running the write path. Inject a finishWrite error to confirm
  // it runs.
  run("SET SESSION test.finish_write_error = 'boom from finishWrite'");

  // EXPLAIN does not run the write path, so it does not hit the error.
  run("EXPLAIN CREATE TABLE t(x int)");

  // A real CREATE runs the write path, surfacing the commit error.
  VELOX_ASSERT_THROW(run("CREATE TABLE t(x int)"), "boom from finishWrite");

  // The failed commit aborted the write, which dropped the table.
  run("RESET SESSION test.finish_write_error");
  run("CREATE TABLE t(x int)");
}

TEST_F(PrestoSqlQueryRunnerTest, createAndDropSchema) {
  assertSchemas({kDefaultSchema, "information_schema"});

  // Schema names match ignoring case.
  auto createResult = run("CREATE SCHEMA Foo");
  EXPECT_EQ("Created schema: foo", createResult.message);
  assertSchemas({kDefaultSchema, "foo", "information_schema"});

  auto dropResult = run("DROP SCHEMA FOO");
  EXPECT_EQ("Dropped schema: foo", dropResult.message);
  assertSchemas({kDefaultSchema, "information_schema"});
}

TEST_F(PrestoSqlQueryRunnerTest, createSchemaErrors) {
  VELOX_ASSERT_THROW(run("CREATE SCHEMA default"), "Schema already exists");

  auto result = run("CREATE SCHEMA IF NOT EXISTS default");
  EXPECT_EQ("Created schema: default", result.message);
}

TEST_F(PrestoSqlQueryRunnerTest, dropSchemaErrors) {
  VELOX_ASSERT_THROW(run("DROP SCHEMA nonexistent"), "Schema does not exist");

  auto result = run("DROP SCHEMA IF EXISTS nonexistent");
  EXPECT_EQ("Dropped schema: nonexistent", result.message);

  VELOX_ASSERT_THROW(run("DROP SCHEMA default"), "Cannot drop the default");
  assertSchemas({kDefaultSchema, "information_schema"});

  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      run("DROP SCHEMA default CASCADE"), "CASCADE is not supported");
}

TEST_F(PrestoSqlQueryRunnerTest, createTableInNonExistentSchema) {
  VELOX_ASSERT_THROW(
      run("CREATE TABLE nonexistent.t AS SELECT 1 AS x"),
      "Schema does not exist: nonexistent");
}

// Verifies that current_timestamp returns the session start time.
TEST_F(PrestoSqlQueryRunnerTest, currentTimestamp) {
  PrestoSqlQueryRunner::RunOptions options;
  options.sessionStartTimeMs = facebook::velox::getCurrentTimeMs();

  EXPECT_EQ(
      unpackMillisUtc(
          fetchSingleValue<int64_t>("SELECT current_timestamp", options)),
      options.sessionStartTimeMs);
}

// AT TIME ZONE returns TIMESTAMP, and zoned values render in the session time
// zone.
TEST_F(PrestoSqlQueryRunnerTest, zonedTimestamps) {
  run("SET SESSION execution.session_timezone = 'America/Los_Angeles'");

  test::assertEqualVectors(
      fetchSingleRow(
          "SELECT "
          "typeof(from_unixtime(0, 'UTC') AT TIME ZONE 'America/New_York'), "
          "hour(from_unixtime(0, 'UTC'))"),
      makeRowVector({
          makeFlatVector<std::string>({"timestamp"}),
          makeFlatVector<int64_t>({16}),
      }));
}

TEST_F(PrestoSqlQueryRunnerTest, showSchemasWithLike) {
  run("CREATE SCHEMA dev");
  run("CREATE SCHEMA staging");
  SCOPE_EXIT {
    run("DROP SCHEMA IF EXISTS dev");
    run("DROP SCHEMA IF EXISTS staging");
  };

  auto result = run("SHOW SCHEMAS LIKE 'd%'");
  ASSERT_EQ(1, result.results.size());
  test::assertEqualVectors(
      result.results[0],
      makeNamedRowVector(
          "Schema", makeFlatVector<std::string>({kDefaultSchema, "dev"})));
}

TEST_F(PrestoSqlQueryRunnerTest, showTables) {
  run("CREATE TABLE alpha AS SELECT 1 AS x");
  run("CREATE TABLE beta AS SELECT 2 AS y");
  SCOPE_EXIT {
    run("DROP TABLE IF EXISTS alpha");
    run("DROP TABLE IF EXISTS beta");
  };

  assertTables({"alpha", "beta"});
  assertTables({"alpha"}, "SHOW TABLES LIKE 'a%'");

  // SHOW TABLES lists the tables of a default schema USE spells in any case.
  run("CREATE SCHEMA Dev");
  run("USE Dev");
  run("CREATE TABLE gamma AS SELECT 3 AS z");
  SCOPE_EXIT {
    run("DROP TABLE IF EXISTS gamma");
    run("USE default");
    run("DROP SCHEMA IF EXISTS dev");
  };
  assertTables({"gamma"});
}

TEST_F(PrestoSqlQueryRunnerTest, showCreateTable) {
  {
    run("CREATE TABLE t1 (id INTEGER, name VARCHAR)");
    auto ddl = fetchSingleValue<std::string>("SHOW CREATE TABLE t1");
    EXPECT_EQ(
        ddl,
        "CREATE TABLE test.\"default\".\"t1\" (\n"
        "   id integer,\n"
        "   name varchar\n"
        ")");
  }

  {
    // Hidden columns are not part of the schema and should not appear
    // in the DDL. The output should be equivalent to the original
    // CREATE TABLE statement.
    run("CREATE TABLE t2 (a INTEGER, b VARCHAR) "
        "WITH (hidden = ARRAY['h1', 'h2'])");
    auto ddl = fetchSingleValue<std::string>("SHOW CREATE TABLE t2");
    EXPECT_EQ(
        ddl,
        "CREATE TABLE test.\"default\".\"t2\" (\n"
        "   a integer,\n"
        "   b varchar\n"
        ")\n"
        "WITH (\n"
        "   hidden = ARRAY['h1', 'h2']\n"
        ")");
  }

  {
    // Table and column comments, including the comment of a column added
    // later, and the primary key are stored and shown.
    run("CREATE TABLE t3 (id INTEGER COMMENT 'the key', name VARCHAR, "
        "PRIMARY KEY (id)) COMMENT 'it''s a table'");
    run("ALTER TABLE t3 ADD COLUMN note VARCHAR COMMENT 'free-form remarks'");
    auto ddl = fetchSingleValue<std::string>("SHOW CREATE TABLE t3");
    EXPECT_EQ(
        ddl,
        "CREATE TABLE test.\"default\".\"t3\" (\n"
        "   id integer COMMENT 'the key',\n"
        "   name varchar,\n"
        "   note varchar COMMENT 'free-form remarks',\n"
        "   PRIMARY KEY (id)\n"
        ")\n"
        "COMMENT 'it''s a table'");
  }

  {
    // Vector indexes are shown with all their settings, so the output
    // recreates them.
    run("CREATE TABLE t4 ("
        "  id BIGINT, "
        "  e ARRAY(REAL), "
        "  VECTOR INDEX i (e) KEY (id) WITH ("
        "    distance_metric = 'cosine', "
        "    index_type = 'ivf_flat', "
        "    num_clusters = 4, "
        "    dimension = 2, "
        "    index_options = MAP(ARRAY['ivf.nlist'], ARRAY['2'])), "
        "  VECTOR INDEX j (e) KEY (id) WITH ("
        "    distance_metric = 'cosine', "
        "    index_type = 'flat', "
        "    num_clusters = 8, "
        "    dimension = 2))");
    const auto ddl = fetchSingleValue<std::string>("SHOW CREATE TABLE t4");
    EXPECT_EQ(
        ddl,
        "CREATE TABLE test.\"default\".\"t4\" (\n"
        "   id bigint,\n"
        "   e array(real),\n"
        "   VECTOR INDEX i (e) KEY (id) WITH (\n"
        "      codec_policy = 'per_partition',\n"
        "      dimension = 2,\n"
        "      distance_metric = 'cosine',\n"
        "      index_options = MAP(ARRAY['ivf.nlist'], ARRAY['2']),\n"
        "      index_type = 'ivf_flat',\n"
        "      num_clusters = 4\n"
        "   ),\n"
        "   VECTOR INDEX j (e) KEY (id) WITH (\n"
        "      codec_policy = 'per_partition',\n"
        "      dimension = 2,\n"
        "      distance_metric = 'cosine',\n"
        "      index_type = 'flat',\n"
        "      num_clusters = 8\n"
        "   )\n"
        ")");

    run("DROP TABLE t4");
    run(ddl);
    EXPECT_EQ(ddl, fetchSingleValue<std::string>("SHOW CREATE TABLE t4"));
  }

  // Non-existent table.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      run("SHOW CREATE TABLE no_such_table"), "Table not found");
}

TEST_F(PrestoSqlQueryRunnerTest, describe) {
  run("CREATE TABLE t (id INTEGER COMMENT 'the key', name VARCHAR)");
  auto result = run("DESCRIBE t");
  ASSERT_EQ(1, result.results.size());
  test::assertEqualVectors(
      result.results[0],
      makeNamedRowVector({
          {"column", makeFlatVector<std::string>({"id", "name"})},
          {"type", makeFlatVector<std::string>({"INTEGER", "VARCHAR"})},
          {"extra", makeAllNullFlatVector<StringView>(2)},
          {"comment",
           makeNullableFlatVector<std::string>({"the key", std::nullopt})},
      }));

  // The extra info of an embedding column names its vector indexes.
  run("CREATE TABLE u ("
      "  id BIGINT, "
      "  e ARRAY(REAL), "
      "  VECTOR INDEX i (e) KEY (id) WITH ("
      "    distance_metric = 'cosine', "
      "    index_type = 'flat', "
      "    num_clusters = 4, "
      "    dimension = 2), "
      "  VECTOR INDEX j (e) KEY (id) WITH ("
      "    distance_metric = 'cosine', "
      "    index_type = 'flat', "
      "    num_clusters = 8, "
      "    dimension = 2))");
  result = run("DESCRIBE u");
  ASSERT_EQ(1, result.results.size());
  test::assertEqualVectors(
      result.results[0],
      makeNamedRowVector({
          {"column", makeFlatVector<std::string>({"id", "e"})},
          {"type", makeFlatVector<std::string>({"BIGINT", "ARRAY<REAL>"})},
          {"extra",
           makeNullableFlatVector<std::string>(
               {std::nullopt, "vector index i, vector index j"})},
          {"comment", makeAllNullFlatVector<StringView>(2)},
      }));

  // A view's columns have no extra info or comments.
  testConnector_->createView(
      facebook::axiom::SchemaTableName{kDefaultSchema, "v"},
      ROW("a", INTEGER()),
      "SELECT 1 AS a");
  result = run("DESCRIBE v");
  ASSERT_EQ(1, result.results.size());
  test::assertEqualVectors(
      result.results[0],
      makeNamedRowVector({
          {"column", makeFlatVector<std::string>({"a"})},
          {"type", makeFlatVector<std::string>({"INTEGER"})},
          {"extra", makeAllNullFlatVector<StringView>(1)},
          {"comment", makeAllNullFlatVector<StringView>(1)},
      }));
}

TEST_F(PrestoSqlQueryRunnerTest, showCreateView) {
  testConnector_->createView(
      facebook::axiom::SchemaTableName{kDefaultSchema, "v1"},
      ROW({"a", "b"}, {INTEGER(), VARCHAR()}),
      "SELECT 1 AS a, 'x' AS b");

  auto ddl = fetchSingleValue<std::string>("SHOW CREATE VIEW v1");
  EXPECT_EQ(
      ddl,
      "CREATE VIEW test.\"default\".\"v1\" AS\n"
      "SELECT 1 AS a, 'x' AS b");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      run("SHOW CREATE VIEW no_such_view"), "View not found");
}

TEST_F(PrestoSqlQueryRunnerTest, tableSampleSystem) {
  // One split per appended row vector, so sampling drops whole splits.
  testConnector_->addTable("sampled", ROW("x", INTEGER()));
  auto vector = makeRowVector({makeFlatVector<int32_t>({1})});
  constexpr int64_t kNumSplits = 1000;
  for (int64_t i = 0; i < kNumSplits; ++i) {
    testConnector_->appendData("sampled", vector);
  }

  auto sample = [&](double percentage) {
    return fetchSingleInt64(
        fmt::format(
            "SELECT count(*) FROM sampled TABLESAMPLE SYSTEM ({})",
            percentage));
  };

  EXPECT_EQ(fetchSingleInt64("SELECT count(*) FROM sampled"), kNumSplits);

  // 0% produces an empty result; 100% is a no-op passthrough.
  EXPECT_EQ(sample(0), 0);
  EXPECT_EQ(sample(100), kNumSplits);

  // Intermediate rates keep some but not all splits. Counts are exact because
  // the split coin flip is deterministically seeded.
  EXPECT_EQ(sample(0.1), 2);
  EXPECT_EQ(sample(1), 10);
  EXPECT_EQ(sample(20), 176);
  EXPECT_EQ(sample(50), 493);

  // SYSTEM sampling over a join fails.
  VELOX_ASSERT_THROW(
      run("SELECT count(*) FROM (SELECT a.x FROM sampled a, sampled b) "
          "TABLESAMPLE SYSTEM (50)"),
      "TABLESAMPLE SYSTEM input must be a table, optionally filtered or "
      "projected");
}

TEST_F(PrestoSqlQueryRunnerTest, generateQueryIdDefault) {
  // Default generator produces non-empty, unique IDs via run().
  std::string queryId1;
  std::string queryId2;
  PrestoSqlQueryRunner::RunOptions options;
  options.onComplete = [&](const QueryCompletionInfo& info) {
    queryId1 = info.startInfo.queryId;
  };
  runner_->run("SELECT 1", options);
  options.onComplete = [&](const QueryCompletionInfo& info) {
    queryId2 = info.startInfo.queryId;
  };
  runner_->run("SELECT 2", options);
  EXPECT_FALSE(queryId1.empty());
  EXPECT_FALSE(queryId2.empty());
  EXPECT_NE(queryId1, queryId2);
}

TEST_F(PrestoSqlQueryRunnerTest, generateQueryIdCustomGenerator) {
  auto generator =
      std::make_shared<facebook::axiom::application::QueryIdGenerator>();
  auto runner = makeRunner("test_custom_gen", [generator]() {
    return generator->createNextQueryId();
  });

  std::string queryId;
  PrestoSqlQueryRunner::RunOptions options;
  options.onComplete = [&](const QueryCompletionInfo& info) {
    queryId = info.startInfo.queryId;
  };
  runner->run("SELECT 1", options);
  EXPECT_FALSE(queryId.empty());
  // Custom generator's suffix should appear in the generated ID.
  EXPECT_THAT(queryId, ::testing::HasSubstr(generator->suffix()));
}

TEST_F(PrestoSqlQueryRunnerTest, completionCallbackReceivesTiming) {
  QueryCompletionInfo captured;
  runner_->run("SELECT 1", {.onComplete = [&](const QueryCompletionInfo& info) {
                 captured = info;
               }});

  EXPECT_GT(captured.timing.parse, 0);
  EXPECT_GT(captured.timing.total, 0);
  EXPECT_GE(captured.timing.total, captured.timing.parse);
  EXPECT_GE(
      captured.timing.total,
      captured.timing.parse + captured.timing.optimize +
          captured.timing.execute);
}

TEST_F(PrestoSqlQueryRunnerTest, executionCpuTimingUsesVeloxTaskStats) {
  constexpr int64_t kNumRows = 100'000;
  testConnector_->addTable("t", ROW("c", BIGINT()))
      ->addData(makeRowVector({makeFlatVector<int64_t>(
          kNumRows, [](auto row) { return static_cast<int64_t>(row); })}));

  std::optional<runner::QueryProgress> finalProgress;
  // A real aggregate, so the test sees which producer each metric lands under.
  facebook::axiom::QueryRuntimeStats stats;
  PrestoSqlQueryRunner::RunOptions options;
  options.numWorkers = 1;
  options.numDrivers = 1;
  options.componentStatWriterProvider = [&](std::string_view componentId) {
    return stats.writerFor(componentId);
  };
  options.onProgress = [&](const runner::QueryProgress& progress) {
    if (progress.stats.state == runner::ExecutionState::kFinished) {
      finalProgress = progress;
    }
  };

  runner_->run("SELECT sum(c) FROM t", options);

  ASSERT_TRUE(finalProgress.has_value());
  const auto metrics =
      stats.toMap(facebook::axiom::QueryRuntimeStats::KeySeparator::kSlash);
  auto key = [](std::string_view id, std::string_view name) {
    return facebook::axiom::QueryRuntimeStats::qualifiedKey(
        id, name, facebook::axiom::QueryRuntimeStats::KeySeparator::kSlash);
  };

  // The CLI times its own call into the runner, so the sample is the CLI's.
  const auto executeCpuMetric = metrics.find(
      key(facebook::axiom::ComponentMetrics::kCli,
          facebook::axiom::ComponentMetrics::kExecuteCpuNanos));
  ASSERT_NE(executeCpuMetric, metrics.end());
  // Exactly one recording site per query.
  EXPECT_EQ(executeCpuMetric->second.count, 1);
  // Execution time is the CLI's; the runner records what it measures itself,
  // so a runner bucket exists but does not carry this metric.
  EXPECT_THAT(
      metrics,
      testing::Not(
          testing::Contains(
              testing::Key(
                  key(facebook::axiom::ComponentMetrics::kRunner,
                      facebook::axiom::ComponentMetrics::kExecuteCpuNanos)))));
  EXPECT_THAT(
      metrics,
      testing::Contains(
          testing::Key(
              key(facebook::axiom::ComponentMetrics::kRunner,
                  runner::LocalRunner::kGetSplitsCount))));

  // The progress sample is taken before teardown and truncated to micros, so
  // it is a lower bound on the final nanosecond reading.
  const auto progressCpuNanos = finalProgress->stats.cpuTimeMicros * 1'000;
  EXPECT_GT(progressCpuNanos, 0);
  EXPECT_GE(executeCpuMetric->second.sum, progressCpuNanos);
}

TEST_F(PrestoSqlQueryRunnerTest, startCallbackFiredBeforeCompletion) {
  std::string startQueryId;
  std::string completionQueryId;
  std::string progressQueryId;

  runner_->run(
      "SELECT 1",
      {.onStart =
           [&](const QueryStartInfo& info) {
             startQueryId = info.queryId;
             EXPECT_EQ(info.query, "SELECT 1");
           },
       .onProgress =
           [&](const runner::QueryProgress& info) {
             progressQueryId = info.queryId;
           },
       .onComplete =
           [&](const QueryCompletionInfo& info) {
             completionQueryId = info.startInfo.queryId;
           }});

  EXPECT_FALSE(startQueryId.empty());
  EXPECT_EQ(startQueryId, completionQueryId);
  // run() forwards onProgress to the runner; the teardown report carries the
  // id.
  EXPECT_EQ(progressQueryId, startQueryId);
}

TEST_F(PrestoSqlQueryRunnerTest, callbacksReceiveQueryMetadata) {
  QueryStartInfo capturedStart;
  QueryCompletionInfo capturedCompletion;

  runner_->run(
      "SELECT 1",
      {.onStart = [&](const QueryStartInfo& info) { capturedStart = info; },
       .onComplete =
           [&](const QueryCompletionInfo& info) {
             capturedCompletion = info;
           }});

  EXPECT_EQ(capturedStart.catalog, runner_->defaultConnectorId());
  EXPECT_EQ(capturedStart.schema, runner_->defaultSchema());
  EXPECT_FALSE(capturedStart.queryType.has_value());
  EXPECT_EQ(
      capturedCompletion.startInfo.catalog, runner_->defaultConnectorId());
  EXPECT_EQ(capturedCompletion.startInfo.schema, runner_->defaultSchema());
  ASSERT_TRUE(capturedCompletion.startInfo.queryType.has_value());
  EXPECT_EQ(
      *capturedCompletion.startInfo.queryType,
      presto::SqlStatementKind::kSelect);
}

TEST_F(PrestoSqlQueryRunnerTest, completionCallbackOnError) {
  QueryCompletionInfo captured;

  EXPECT_THROW(
      runner_->run(
          "SELECT * FROM nonexistent_table",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);

  EXPECT_TRUE(captured.errorInfo.has_value());
  EXPECT_FALSE(captured.errorInfo->message.empty());
}

// Captures the parameterized template, distinct from the substituted message,
// so similar failures can be grouped.
TEST_F(PrestoSqlQueryRunnerTest, completionCapturesFailureMessageTemplate) {
  QueryCompletionInfo captured;

  EXPECT_THROW(
      runner_->run(
          "SELECT * FROM nonexistent_table",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);

  ASSERT_TRUE(captured.errorInfo.has_value());
  EXPECT_EQ(captured.errorInfo->messageTemplate, "Table not found: {}");
  EXPECT_NE(captured.errorInfo->messageTemplate, captured.errorInfo->message);
}

// Captures the throw site of a Velox failure so telemetry can point at the
// code that raised it.
TEST_F(PrestoSqlQueryRunnerTest, completionCapturesFailureSourceLocation) {
  QueryCompletionInfo captured;

  EXPECT_THROW(
      runner_->run(
          "SELECT 1 / 0",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);

  ASSERT_TRUE(captured.errorInfo.has_value());
  // The path itself is build-specific, so assert only that a location is
  // captured.
  EXPECT_FALSE(captured.errorInfo->file.empty());
  EXPECT_GT(captured.errorInfo->line, 0);
}

// Captures the exact semantic-check site that rejected the query.
TEST_F(PrestoSqlQueryRunnerTest, completionCapturesSqlErrorSourceLocation) {
  QueryCompletionInfo captured;

  try {
    runner_->run(
        "SELECT * FROM nonexistent_table",
        {.onComplete = [&](const QueryCompletionInfo& info) {
          captured = info;
        }});
    FAIL() << "Expected PrestoSqlError";
  } catch (const presto::PrestoSqlError& error) {
    ASSERT_TRUE(captured.errorInfo.has_value());
    EXPECT_EQ(captured.errorInfo->file, error.sourceFile());
    EXPECT_EQ(captured.errorInfo->line, error.sourceLine());
    EXPECT_THAT(
        captured.errorInfo->file,
        testing::EndsWith("axiom/sql/presto/PrestoParser.cpp"));
    EXPECT_GT(captured.errorInfo->line, 0);
  }
}

TEST(MessageTemplateOfTest, veloxExceptionUsesTemplate) {
  try {
    VELOX_USER_FAIL("Not supported: {}", "rank");
    FAIL() << "expected VeloxUserError";
  } catch (const VeloxException& e) {
    EXPECT_EQ(messageTemplateOf(e), "Not supported: {}");
  }
}

// A messageless VELOX_CHECK has no template; synthesize a groupable key from
// its failing expression (mirroring QueryError::create) instead of logging
// nothing.
TEST(MessageTemplateOfTest, messagelessVeloxCheckSynthesizesFromExpression) {
  try {
    VELOX_CHECK(false);
    FAIL() << "expected VeloxRuntimeError";
  } catch (const VeloxException& e) {
    EXPECT_EQ(messageTemplateOf(e), "Check failed: false");
  }
}

// A VELOX_FAIL literal has no template (VeloxException returns the message), so
// it logs as-is, matching AxelQueryLogger. Pinned so a fix doesn't diverge.
TEST(MessageTemplateOfTest, veloxFailLiteralReturnsMessageMatchingAxel) {
  try {
    VELOX_FAIL("disk full");
    FAIL() << "expected VeloxRuntimeError";
  } catch (const VeloxException& e) {
    EXPECT_EQ(messageTemplateOf(e), "disk full");
  }
}

TEST(MessageTemplateOfTest, prestoSqlErrorUsesTemplate) {
  const presto::PrestoSqlError error(
      "Table not found: 'orders'",
      1,
      0,
      std::nullopt,
      presto::PrestoSqlErrorKind::kSemantic,
      "Table not found: {}");
  EXPECT_EQ(messageTemplateOf(error), "Table not found: {}");
}

// A PrestoSqlError without a template returns empty -- a substituted message is
// not a groupable template, so the caller omits the field.
TEST(MessageTemplateOfTest, prestoSqlErrorWithoutTemplateReturnsEmpty) {
  const presto::PrestoSqlError error("some parser error", 1, 0, std::nullopt);
  EXPECT_TRUE(messageTemplateOf(error).empty());
}

// Any other exception has no template; returns empty so the field is omitted.
TEST(MessageTemplateOfTest, plainExceptionReturnsEmpty) {
  const std::runtime_error error("connection reset");
  EXPECT_TRUE(messageTemplateOf(error).empty());
}

TEST_F(PrestoSqlQueryRunnerTest, multiStatementTimingPerStatement) {
  std::vector<QueryCompletionInfo> completions;

  for (const auto& sqlText : runner_->splitStatements("SELECT 1; SELECT 2")) {
    if (sqlText.empty()) {
      continue;
    }
    runner_->run(sqlText, {.onComplete = [&](const QueryCompletionInfo& info) {
                   completions.push_back(info);
                 }});
  }

  ASSERT_EQ(completions.size(), 2);
  for (const auto& info : completions) {
    EXPECT_GT(info.timing.parse, 0);
    EXPECT_GT(info.timing.total, 0);
    EXPECT_GE(info.timing.total, info.timing.parse);
  }
}

TEST_F(PrestoSqlQueryRunnerTest, totalTimingIncludesAllPhases) {
  QueryCompletionInfo captured;

  // Inject a permission check that consumes ~10ms of wall time to create a
  // measurable gap in the permission-check timer.
  auto runner = makeRunner(
      "test_timing",
      {},
      [&](std::string_view /*queryId*/,
          const auto& /*context*/,
          std::string_view /*sql*/,
          std::string_view /*catalog*/,
          std::optional<std::string_view> /*schema*/,
          const auto& /*views*/,
          const auto& /*referencedTables*/,
          const auto* /*callerCredentials*/) {
        // Block ~10ms without a fixed sleep: an unposted baton times out after
        // the wall-clock interval, giving the timer a nonzero span to record.
        folly::Baton<> gate;
        gate.try_wait_for(std::chrono::milliseconds(10));
        return std::shared_ptr<facebook::velox::filesystems::TokenProvider>{};
      });

  runner->run("SELECT 1", {.onComplete = [&](const QueryCompletionInfo& info) {
                captured = info;
              }});

  auto phaseSum = captured.timing.parse + captured.timing.optimize +
      captured.timing.execute;
  EXPECT_GT(captured.timing.total, 0);
  EXPECT_GE(captured.timing.total, phaseSum);
  // The permission check timing is now tracked explicitly.
  EXPECT_GT(captured.timing.checkPermission, 5'000)
      << "Expected at least 5ms from the slow permission check, got "
      << captured.timing.checkPermission << "us";
}

TEST_F(PrestoSqlQueryRunnerTest, onStartExceptionSwallowed) {
  QueryCompletionInfo captured;
  bool completionFired = false;

  auto result = runner_->run(
      "SELECT 1",
      {.onStart =
           [](const QueryStartInfo&) {
             throw std::runtime_error("start error");
           },
       .onComplete =
           [&](const QueryCompletionInfo& info) {
             captured = info;
             completionFired = true;
           }});

  // Query should still succeed despite onStart throwing.
  EXPECT_FALSE(result.message.has_value());
  ASSERT_EQ(result.results.size(), 1);
  EXPECT_TRUE(completionFired);
  EXPECT_FALSE(captured.errorInfo.has_value());
}

TEST_F(PrestoSqlQueryRunnerTest, onCompleteExceptionSwallowed) {
  // NOLINTNEXTLINE(clang-diagnostic-missing-noreturn)
  const auto throwingCallback = [](const QueryCompletionInfo&) {
    // Exercises callbacks that throw outside std::exception.
    // NOLINTNEXTLINE(facebook-hte-ThrowNonStdExceptionIssue)
    throw 42;
  };

  EXPECT_NO_THROW(runner_->run("SELECT 1", {.onComplete = throwingCallback}));
  EXPECT_THROW(
      runner_->run("INVALID SYNTAX HERE", {.onComplete = throwingCallback}),
      presto::PrestoSqlError);
}

TEST_F(PrestoSqlQueryRunnerTest, completionCallbackOnParseFailure) {
  QueryCompletionInfo captured;

  EXPECT_THROW(
      runner_->run(
          "INVALID SYNTAX HERE",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);

  EXPECT_TRUE(captured.errorInfo.has_value());
  EXPECT_GT(captured.timing.parse, 0);
  EXPECT_EQ(captured.timing.optimize, 0);
  EXPECT_EQ(captured.timing.execute, 0);
}

TEST_F(PrestoSqlQueryRunnerTest, classifiesSyntaxErrorAsUser) {
  QueryCompletionInfo captured;
  EXPECT_THROW(
      runner_->run(
          "SELECT * FROM",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);
  ASSERT_TRUE(captured.errorInfo.has_value());
  EXPECT_EQ(captured.errorInfo->errorSource, error_source::kErrorSourceUser);
  EXPECT_EQ(captured.errorInfo->errorCode, "SYNTAX_ERROR");
}

TEST_F(PrestoSqlQueryRunnerTest, classifiesSemanticErrorAsUser) {
  QueryCompletionInfo captured;
  EXPECT_THROW(
      runner_->run(
          "SELECT * FROM nonexistent_table",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);
  ASSERT_TRUE(captured.errorInfo.has_value());
  EXPECT_EQ(captured.errorInfo->errorSource, error_source::kErrorSourceUser);
  EXPECT_EQ(captured.errorInfo->errorCode, "GENERIC_USER_ERROR");
}

TEST_F(PrestoSqlQueryRunnerTest, completionCallbackOnPermissionCheckFailure) {
  QueryCompletionInfo captured;

  auto runner = makeRunner(
      "test_perm_fail",
      {},
      [](std::string_view,
         const auto&,
         std::string_view,
         std::string_view,
         std::optional<std::string_view>,
         const auto&,
         const auto&,
         const auto*)
          -> std::shared_ptr<facebook::velox::filesystems::TokenProvider> {
        throw std::runtime_error("permission denied");
      });

  EXPECT_THROW(
      runner->run(
          "SELECT 1",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);

  EXPECT_TRUE(captured.errorInfo.has_value());
  EXPECT_THAT(captured.errorInfo->message, ::testing::HasSubstr("permission"));
  EXPECT_GT(captured.timing.parse, 0);
  EXPECT_GT(captured.timing.checkPermission, 0);
  EXPECT_EQ(captured.timing.optimize, 0);
  EXPECT_EQ(captured.timing.execute, 0);
}

TEST_F(PrestoSqlQueryRunnerTest, completionCallbackOnNonStandardFailure) {
  QueryCompletionInfo captured;

  auto runner = makeRunner(
      "test_non_standard_failure",
      {},
      // NOLINTNEXTLINE(clang-diagnostic-missing-noreturn)
      [](std::string_view,
         const auto&,
         std::string_view,
         std::string_view,
         std::optional<std::string_view>,
         const auto&,
         const auto&,
         const auto*)
          -> std::shared_ptr<facebook::velox::filesystems::TokenProvider> {
        // Exercises telemetry for exceptions outside std::exception.
        // NOLINTNEXTLINE(facebook-hte-ThrowNonStdExceptionIssue)
        throw 42;
      });

  EXPECT_THROW(
      runner->run(
          "SELECT 1",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      int);

  EXPECT_FALSE(captured.cancelled);
  ASSERT_TRUE(captured.errorInfo.has_value());
  EXPECT_EQ(captured.errorInfo->message, "Non-standard exception");
}

TEST_F(PrestoSqlQueryRunnerTest, completionCallbackOnOptimizationFailure) {
  // SELECT * FROM nonexistent_table fails during optimization (table not
  // found). Verify onComplete fires with error info and partial timing.
  QueryCompletionInfo captured;

  EXPECT_THROW(
      runner_->run(
          "SELECT * FROM nonexistent_table",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);

  EXPECT_TRUE(captured.errorInfo.has_value());
  EXPECT_GT(captured.timing.parse, 0);
  // Optimization started but failed — timing may be > 0.
  EXPECT_EQ(captured.timing.execute, 0);
  EXPECT_GT(captured.timing.total, 0);
}

TEST_F(PrestoSqlQueryRunnerTest, startCallbackFiredBeforeCompletionOrdering) {
  int counter = 0;
  int startOrder = -1;
  int completeOrder = -1;

  runner_->run(
      "SELECT 1",
      {.onStart = [&](const QueryStartInfo&) { startOrder = counter++; },
       .onComplete =
           [&](const QueryCompletionInfo&) { completeOrder = counter++; }});

  EXPECT_EQ(startOrder, 0);
  EXPECT_EQ(completeOrder, 1);
}

TEST_F(PrestoSqlQueryRunnerTest, timingFieldsOnParseError) {
  QueryCompletionInfo captured;

  EXPECT_THROW(
      runner_->run(
          "TOTALLY INVALID SQL",
          {.onComplete =
               [&](const QueryCompletionInfo& info) { captured = info; }}),
      std::exception);

  EXPECT_TRUE(captured.errorInfo.has_value());
  EXPECT_GT(captured.timing.parse, 0);
  EXPECT_EQ(captured.timing.checkPermission, 0);
  EXPECT_EQ(captured.timing.optimize, 0);
  EXPECT_EQ(captured.timing.execute, 0);
  EXPECT_GT(captured.timing.total, 0);
  EXPECT_GE(captured.timing.total, captured.timing.parse);
}

TEST_F(PrestoSqlQueryRunnerTest, sessionProperties) {
  // Default value.
  assertSessionProperty("optimizer.syntactic_join_order", "false", "false");

  // SET changes the value.
  auto result = run("SET SESSION optimizer.syntactic_join_order = true");
  ASSERT_TRUE(result.message.has_value());
  EXPECT_EQ(
      *result.message,
      "Session 'optimizer.syntactic_join_order' set to 'true'");
  assertSessionProperty("optimizer.syntactic_join_order", "true", "false");

  // RESET restores the default.
  result = run("RESET SESSION optimizer.syntactic_join_order");
  ASSERT_TRUE(result.message.has_value());
  EXPECT_EQ(*result.message, "Session 'optimizer.syntactic_join_order' reset");
  assertSessionProperty("optimizer.syntactic_join_order", "false", "false");

  // RESET restores the runner's time zone, which later queries use.
  const auto timezone =
      fetchSingleValue<std::string>("SELECT current_timezone()");
  run("SET SESSION execution.session_timezone = 'Asia/Tokyo'");
  run("RESET SESSION execution.session_timezone");
  EXPECT_EQ(
      fetchSingleValue<std::string>("SELECT current_timezone()"), timezone);

  // Invalid value.
  VELOX_ASSERT_THROW(
      run("SET SESSION optimizer.syntactic_join_order = 42"),
      "Expected boolean value");

  // Unknown property.
  VELOX_ASSERT_THROW(
      run("SET SESSION optimizer.no_such_property = true"),
      "Unknown session property");

  // Fixed property.
  VELOX_ASSERT_THROW(
      run("SET SESSION execution.ignore_time_zone_label = false"),
      "Fixed session property cannot be changed");
}

TEST_F(PrestoSqlQueryRunnerTest, queryMaxMemoryPerNode) {
  // query_max_memory_per_node caps the memory of each query.
  testConnector_->addTable("t", ROW("c", BIGINT()))
      ->addData(makeRowVector({makeFlatVector<int64_t>(
          100'000, [](auto row) { return static_cast<int64_t>(row); })}));
  constexpr auto kQuery = "SELECT count(*) FROM (SELECT c FROM t GROUP BY c)";
  test::assertEqualVectors(
      run(kQuery).results.front(),
      makeRowVector({makeFlatVector<int64_t>({100'000})}));

  run("SET SESSION execution.query_max_memory_per_node = '1kB'");
  VELOX_ASSERT_THROW(run(kQuery), "Exceeded memory pool capacity");
}

TEST_F(PrestoSqlQueryRunnerTest, showSession) {
  auto fetchNames = [&](std::string_view query) {
    auto sqlResult = run(query);
    VELOX_CHECK(!sqlResult.message.has_value());
    VELOX_CHECK_EQ(1, sqlResult.results.size());

    auto column =
        sqlResult.results[0]->childAt(0)->as<SimpleVector<StringView>>();

    std::vector<std::string> names;
    names.reserve(column->size());
    for (auto i = 0; i < column->size(); ++i) {
      names.emplace_back(column->valueAt(i));
    }
    return names;
  };

  // SHOW SESSION returns all properties.
  auto allNames = fetchNames("SHOW SESSION");
  EXPECT_THAT(allNames, ::testing::Contains("optimizer.syntactic_join_order"));
  EXPECT_THAT(allNames, ::testing::Contains("test.collect_column_statistics"));
  EXPECT_THAT(allNames, ::testing::Contains("test.metadata_property"));

  // SHOW SESSION LIKE filters by prefix.
  {
    auto names = fetchNames("SHOW SESSION LIKE 'optimizer%'");
    EXPECT_THAT(names, ::testing::Each(::testing::StartsWith("optimizer.")));
    EXPECT_THAT(names, ::testing::Contains("optimizer.syntactic_join_order"));
  }

  {
    auto names = fetchNames("SHOW SESSION LIKE 'test%'");
    EXPECT_THAT(names, ::testing::Each(::testing::StartsWith("test.")));
    EXPECT_THAT(names, ::testing::Contains("test.collect_column_statistics"));
    EXPECT_THAT(names, ::testing::Contains("test.metadata_property"));
  }

  {
    const auto result = run("SHOW SESSION LIKE 'no_such_property%'");
    EXPECT_FALSE(result.message.has_value());
    EXPECT_TRUE(result.results.empty());
    VELOX_EXPECT_EQ_TYPES(
        result.resultType,
        ROW({"Name", "Value", "Default", "Type", "Description"}, VARCHAR()));
  }
}

TEST_F(PrestoSqlQueryRunnerTest, connectorSessionProperties) {
  // Default value.
  assertSessionProperty("test.collect_column_statistics", "true", "true");

  // SET changes the value.
  auto result = run("SET SESSION test.collect_column_statistics = false");
  ASSERT_TRUE(result.message.has_value());
  EXPECT_EQ(
      *result.message,
      "Session 'test.collect_column_statistics' set to 'false'");
  assertSessionProperty("test.collect_column_statistics", "false", "true");

  // RESET restores the default.
  result = run("RESET SESSION test.collect_column_statistics");
  ASSERT_TRUE(result.message.has_value());
  EXPECT_EQ(*result.message, "Session 'test.collect_column_statistics' reset");
  assertSessionProperty("test.collect_column_statistics", "true", "true");

  // Invalid value.
  VELOX_ASSERT_THROW(
      run("SET SESSION test.collect_column_statistics = 42"),
      "Expected boolean value");

  result = run("SET SESSION test.metadata_property = 'value'");
  ASSERT_TRUE(result.message.has_value());
  EXPECT_EQ(*result.message, "Session 'test.metadata_property' set to 'value'");
  assertSessionProperty("test.metadata_property", "metadata:value", "default");
}

// Verifies end-to-end flow: SET SESSION for a connector property reaches the
// connector and affects query behavior.
TEST_F(PrestoSqlQueryRunnerTest, connectorSessionPropertyEffect) {
  const Variant null;

  const auto statsType = ROW(
      {
          "row_count",
          "column_name",
          "nulls_fraction",
          "distinct_values_count",
          "avg_length",
          "avg_size_in_bytes",
          "low_value",
          "high_value",
      },
      {
          BIGINT(),
          VARCHAR(),
          DOUBLE(),
          BIGINT(),
          BIGINT(),
          BIGINT(),
          VARCHAR(),
          VARCHAR(),
      });

  // With stats collection enabled (default), SHOW STATS reports per-column
  // stats.
  {
    run("CREATE TABLE t AS SELECT x FROM unnest(sequence(1, 10)) AS _(x)");
    SCOPE_EXIT {
      run("DROP TABLE IF EXISTS t");
    };

    auto expected = BaseVector::createFromVariants(
        statsType,
        {
            Variant::row({10LL, null, null, null, null, null, null, null}),
            Variant::row({null, "x", 0.0, 10LL, null, null, "1", "10"}),
        },
        pool());

    auto result = run("SHOW STATS FOR t");
    ASSERT_FALSE(result.message.has_value());
    ASSERT_EQ(1, result.results.size());
    test::assertEqualVectors(expected, result.results[0]);
  }

  // With stats collection disabled, per-column stats are null.
  {
    run("SET SESSION test.collect_column_statistics = false");
    run("CREATE TABLE t AS SELECT x FROM unnest(sequence(1, 10)) AS _(x)");
    SCOPE_EXIT {
      run("DROP TABLE IF EXISTS t");
    };

    auto expected = BaseVector::createFromVariants(
        statsType,
        {
            Variant::row({10LL, null, null, null, null, null, null, null}),
            Variant::row({null, "x", null, null, null, null, null, null}),
        },
        pool());

    auto result = run("SHOW STATS FOR t");
    ASSERT_FALSE(result.message.has_value());
    ASSERT_EQ(1, result.results.size());
    test::assertEqualVectors(expected, result.results[0]);
  }
}

// Verifies that a SET SESSION connector property is visible to the
// connector during execution-time split generation.
TEST_F(PrestoSqlQueryRunnerTest, connectorProperties) {
  run("CREATE TABLE t AS SELECT x FROM unnest(sequence(1, 3)) AS _(x)");
  SCOPE_EXIT {
    run("DROP TABLE IF EXISTS t");
  };

  run("SET SESSION test.list_partitions_error = 'boom from split-gen'");

  VELOX_ASSERT_THROW(run("SELECT * FROM t"), "boom from split-gen");
}

TEST_F(PrestoSqlQueryRunnerTest, addColumn) {
  auto findTable = [&]() {
    return testConnector_->metadata()->findTable({"default", "t"});
  };

  // Basic add followed by schema verification.
  run("CREATE TABLE t(x BIGINT)");
  auto result = run("ALTER TABLE t ADD COLUMN y VARCHAR");
  EXPECT_EQ(result.message.value(), R"(Added column 'y' to "default"."t")");
  VELOX_ASSERT_EQ_TYPES(
      findTable()->type(), ROW({"x", "y"}, {BIGINT(), VARCHAR()}));

  // Multiple sequential adds with complex types.
  run("ALTER TABLE t ADD COLUMN z DOUBLE");
  run("ALTER TABLE t ADD COLUMN w ARRAY(INTEGER)");
  VELOX_ASSERT_EQ_TYPES(
      findTable()->type(),
      ROW({"x", "y", "z", "w"},
          {BIGINT(), VARCHAR(), DOUBLE(), ARRAY(INTEGER())}));

  // Duplicate column without IF NOT EXISTS throws. Names match ignoring case.
  VELOX_ASSERT_THROW(
      run("ALTER TABLE t ADD COLUMN x INTEGER"), "already exists");
  VELOX_ASSERT_THROW(
      run("ALTER TABLE T ADD COLUMN X INTEGER"), "already exists");

  // IF NOT EXISTS is idempotent: only the name is checked, and a type mismatch
  // is ignored.
  result = run("ALTER TABLE t ADD COLUMN IF NOT EXISTS x VARCHAR");
  EXPECT_EQ(
      result.message.value(),
      R"(Column 'x' already exists in "default"."t" (no-op))");
  VELOX_ASSERT_EQ_TYPES(
      findTable()->type(),
      ROW({"x", "y", "z", "w"},
          {BIGINT(), VARCHAR(), DOUBLE(), ARRAY(INTEGER())}));

  // Without IF NOT EXISTS, ADD COLUMN still throws after an idempotent call.
  VELOX_ASSERT_THROW(
      run("ALTER TABLE t ADD COLUMN x VARCHAR"), "already exists");

  run("DROP TABLE t");

  // IF TABLE EXISTS on a missing table is a no-op.
  result = run("ALTER TABLE IF EXISTS no_such_table ADD COLUMN y VARCHAR");
  EXPECT_EQ(
      result.message.value(),
      R"(Table does not exist: test."default"."no_such_table")");

  // Without IF TABLE EXISTS, ADD COLUMN on a missing table throws.
  VELOX_ASSERT_THROW(
      run("ALTER TABLE no_such_table ADD COLUMN y VARCHAR"),
      "Table does not exist");
}

// A vector index belongs to its table: CREATE TABLE declares it, and ALTER
// TABLE adds and drops it, with its storage tables.
TEST_F(PrestoSqlQueryRunnerTest, vectorIndex) {
  const auto findTable = [&](const std::string& name) {
    return testConnector_->metadata()->findTable({"default", name});
  };

  run("CREATE TABLE t (id BIGINT, e ARRAY(REAL), PRIMARY KEY (id), "
      "VECTOR INDEX i (e) WITH (distance_metric = 'cosine', "
      "index_type = 'flat', num_clusters = 4, dimension = 2))");
  ASSERT_NE(findTable("t")->findVectorIndex("i"), nullptr);
  EXPECT_EQ("id", findTable("t")->findVectorIndex("i")->keyColumn);
  EXPECT_NE(findTable("t__i__codecs"), nullptr);
  EXPECT_NE(findTable("t__i__index"), nullptr);

  // A storage table goes only with its index.
  VELOX_ASSERT_THROW(
      run("DROP TABLE t__i__index"),
      "A vector index's storage table must be dropped with its index");

  // Only a vector search reads the index's centroids, and nothing writes them.
  VELOX_ASSERT_THROW(
      run("SELECT * FROM \"t$i$centroids\""),
      "A vector index's centroids can only be read by a vector search");
  VELOX_ASSERT_THROW(
      run("INSERT INTO \"t$i$centroids\" VALUES (1, 1, ARRAY[REAL '1'])"),
      "A vector index's centroids can only be read by a vector search");

  VELOX_ASSERT_THROW(
      run("ALTER TABLE t ADD VECTOR INDEX j (e) WITH (distance_metric = "
          "'cosine', index_type = 'flat', num_clusters = 4, dimension = 2, format = 'x')"),
      "TestConnector does not support vector index property: format");
  EXPECT_EQ(findTable("t")->findVectorIndex("j"), nullptr);
  EXPECT_EQ(findTable("t__j__codecs"), nullptr);

  auto result =
      run("ALTER TABLE t ADD VECTOR INDEX j (e) WITH (distance_metric = "
          "'cosine', index_type = 'flat', num_clusters = 4, dimension = 2)");
  EXPECT_EQ(
      result.message.value(), R"(Added vector index 'j' to "default"."t")");

  result = run("ALTER TABLE t DROP VECTOR INDEX i");
  EXPECT_EQ(
      result.message.value(), R"(Dropped vector index 'i' from "default"."t")");
  EXPECT_EQ(findTable("t")->findVectorIndex("i"), nullptr);
  EXPECT_EQ(findTable("t__i__codecs"), nullptr);
  EXPECT_EQ(findTable("t__i__index"), nullptr);
  EXPECT_NE(findTable("t")->findVectorIndex("j"), nullptr);

  // EXPLAIN shows the statement and changes nothing.
  constexpr std::string_view kAddK{
      "ADD VECTOR INDEX k (e) WITH (distance_metric = 'cosine', "
      "index_type = 'flat', num_clusters = 4, dimension = 2)"};
  result = run(fmt::format("EXPLAIN ALTER TABLE t {}", kAddK));
  EXPECT_EQ(
      result.message.value(),
      R"(ALTER TABLE test."default"."t" ADD VECTOR INDEX k)");
  EXPECT_EQ(findTable("t")->findVectorIndex("k"), nullptr);
  result = run("EXPLAIN ALTER TABLE t DROP VECTOR INDEX j");
  EXPECT_EQ(
      result.message.value(),
      R"(ALTER TABLE test."default"."t" DROP VECTOR INDEX j)");
  EXPECT_NE(findTable("t")->findVectorIndex("j"), nullptr);

  // IF EXISTS on a missing table is a no-op.
  for (const auto& alter :
       {std::string(kAddK), std::string("DROP VECTOR INDEX j")}) {
    SCOPED_TRACE(alter);
    result = run(fmt::format("ALTER TABLE IF EXISTS no_such_table {}", alter));
    EXPECT_EQ(
        result.message.value(),
        R"(Table does not exist: test."default"."no_such_table")");
  }
}

TEST_F(PrestoSqlQueryRunnerTest, call) {
  // increment(name, step = 1) adds 'step' to the named counter, exercising the
  // full CALL path: parse, bind, constant-fold arguments, and execute.
  auto counters = std::make_shared<std::unordered_map<std::string, int64_t>>();
  testConnector_->metadata()->addProcedure(
      {kDefaultSchema, "increment"},
      facebook::axiom::connector::Procedure{
          .parameters =
              {{"name", VARCHAR(), std::nullopt},
               {"step", BIGINT(), Variant(static_cast<int64_t>(1))}},
          .execute = [counters](
                         const facebook::axiom::connector::ConnectorSessionPtr&,
                         const std::vector<Variant>& arguments)
              -> folly::coro::Task<void> {
            (*counters)[arguments[0].value<std::string>()] +=
                arguments[1].value<int64_t>();
            co_return;
          }});

  // Omitted 'step' defaults to 1.
  auto result = run("CALL increment('foo')");
  EXPECT_EQ(result.message, "CALL");
  EXPECT_EQ((*counters)["foo"], 1);

  // Procedure names match ignoring case.
  run("CALL INCREMENT('bar')");
  EXPECT_EQ((*counters)["bar"], 1);

  // Explicit 'step' is coerced to BIGINT and applied.
  run("CALL increment('foo', 10)");
  EXPECT_EQ((*counters)["foo"], 11);

  run("CALL increment('foo', 1 + 2)");
  EXPECT_EQ((*counters)["foo"], 14);

  // A constant-expression argument that fails to fold surfaces the error.
  VELOX_ASSERT_THROW(run("CALL increment('foo', 1 / 0)"), "division by zero");

  {
    // EXPLAIN describes the CALL without invoking it: the counter is unchanged.
    auto explained = run("EXPLAIN CALL increment('foo', 100)");
    EXPECT_EQ(
        explained.message,
        "CALL test.default.increment(foo, CAST(100 AS BIGINT))");
    EXPECT_EQ((*counters)["foo"], 14);
  }

  {
    auto explained = run("EXPLAIN CALL increment('foo')");
    EXPECT_EQ(explained.message, "CALL test.default.increment(foo, 1)");
    EXPECT_EQ((*counters)["foo"], 14);
  }

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      run("EXPLAIN CALL increment('foo', 'bar')"),
      "Cannot coerce procedure argument from VARCHAR to BIGINT");
}

TEST_F(PrestoSqlQueryRunnerTest, logicalPlanCheck) {
  using facebook::axiom::logical_plan::LogicalPlanNode;
  using facebook::axiom::logical_plan::NodeKind;

  // Rejects a plan that names TIMESTAMP WITH TIME ZONE or that writes a table.
  int32_t numChecks{0};
  runner_ = makeRunner(
      "plan_check",
      /*queryIdGenerator=*/{},
      /*permissionCheck=*/{},
      [&](const LogicalPlanNode& plan) {
        ++numChecks;
        if (plan.toString().find("TIMESTAMP WITH TIME ZONE") !=
                std::string::npos ||
            plan.is(NodeKind::kTableWrite)) {
          VELOX_USER_FAIL("blocked by test check");
        }
      });

  for (const auto* sql : {"SELECT 1", "EXPLAIN ANALYZE SELECT 1"}) {
    SCOPED_TRACE(sql);
    numChecks = 0;
    run(sql);
    EXPECT_EQ(numChecks, 1);
  }

  // The cast reaches the check, so the rejection makes it back to the caller.
  VELOX_ASSERT_THROW(
      run("SELECT to_unixtime(CAST(x AS TIMESTAMP WITH TIME ZONE)) "
          "FROM (VALUES TIMESTAMP '2026-07-28 18:30:00') AS t(x)"),
      "blocked by test check");

  // The check also sees each constant expression before parsing folds it, so
  // folding cannot remove a type the check rejects.
  VELOX_ASSERT_THROW(
      run("SELECT to_unixtime(TIMESTAMP '2026-07-28 18:30:00 Asia/Bangkok')"),
      "blocked by test check");

  // A rejected CTAS leaves no target table, on the plain path and on the
  // EXPLAIN ANALYZE one, which creates the table for real. SHOW TABLES carries
  // neither trigger, so it answers on its own merits.
  for (const auto* sql :
       {"CREATE TABLE t AS SELECT 1 AS x",
        "EXPLAIN ANALYZE CREATE TABLE t AS SELECT 1 AS x"}) {
    SCOPED_TRACE(sql);
    VELOX_ASSERT_THROW(run(sql), "blocked by test check");
    // SHOW TABLES yields no batches at all when the schema is empty.
    EXPECT_THAT(run("SHOW TABLES").results, testing::IsEmpty());
  }

  numChecks = 0;
  for (const auto* sql :
       {"EXPLAIN SELECT 1",
        "EXPLAIN (TYPE IO) SELECT 1",
        "EXPLAIN CREATE TABLE t3 AS SELECT 1 AS x",
        "SHOW SESSION"}) {
    SCOPED_TRACE(sql);
    run(sql);
    EXPECT_EQ(numChecks, 0);
  }
}

} // namespace
} // namespace axiom::sql

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  return RUN_ALL_TESTS();
}
