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

#include <algorithm>
#include <functional>

#include "axiom/application/DdlExecutor.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/SchemaResolver.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/optimizer/ConstantExprEvaluator.h"
#include "axiom/optimizer/tests/HiveQueriesTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/PartitionFunction.h"

#include <folly/coro/BlockingWait.h>

namespace facebook::axiom::optimizer {
namespace {

using namespace velox;
namespace lp = facebook::axiom::logical_plan;

// Asserts that each fragment in 'plan' round-trips through serialize and
// deserialize and produces an equivalent plan tree.
void verifyPlanSerde(
    const MultiFragmentPlan& plan,
    velox::memory::MemoryPool* pool) {
  for (const auto& fragment : plan.stages()) {
    SCOPED_TRACE(fragment.id);
    auto serialized = fragment.plan->serialize();
    auto deserialized =
        velox::ISerializable::deserialize<velox::core::PlanNode>(
            serialized, pool);
    ASSERT_EQ(
        fragment.plan->toString(true, true),
        deserialized->toString(true, true));
  }
}

class WriteTest : public test::HiveQueriesTestBase {
 protected:
  const std::string kDefaultSchema{
      connector::hive::LocalHiveConnectorMetadata::kDefaultSchema};

  static void SetUpTestCase() {
    test::HiveQueriesTestBase::SetUpTestCase();
    velox::Type::registerSerDe();
    velox::common::Filter::registerSerDe();
    velox::core::ITypedExpr::registerSerDe();
    velox::core::PlanNode::registerSerDe();
    velox::exec::registerPartitionFunctionSerDe();
    velox::connector::hive::HiveConnector::registerSerDe();
    createTpchTables(
        {velox::tpch::Table::TBL_NATION, velox::tpch::Table::TBL_LINEITEM});
  }

  void TearDown() override {
    HiveQueriesTestBase::TearDown();
  }

  void dropTableIfExists(std::string_view name) {
    hiveMetadata().dropTableIfExists({kDefaultSchema, std::string(name)});
  }

  // Creates and commits an empty table so it is findable by a later INSERT. Per
  // the ConnectorMetadata contract a new table is not visible via findTable
  // until finishWrite completes, so an empty create still commits.
  connector::TablePtr createTable(
      const std::string& schema,
      const std::string& name,
      const RowTypePtr& tableType,
      const folly::F14FastMap<std::string, velox::Variant>& options) {
    auto& metadata = hiveMetadata();
    metadata.dropTableIfExists({schema, std::string(name)});

    auto session = makeSession();
    auto table = folly::coro::blockingWait(metadata.co_createTable(
        session,
        {schema, name},
        connector::TableDefinition::create(tableType, options),
        /*ifNotExists=*/false,
        /*explain=*/false));
    VELOX_CHECK_NOT_NULL(table);
    auto handle = metadata.beginWrite(
        session,
        table,
        connector::WriteKind::kCreate,
        /*explain=*/false);
    metadata.finishWrite(session, handle, {}, nullptr, {}).get();
    return table;
  }

  connector::TablePtr createTable(
      const facebook::axiom::SchemaTableName& tableName,
      const RowTypePtr& schema,
      const folly::F14FastMap<
          std::string,
          facebook::axiom::logical_plan::ExprPtr>& properties) {
    return createTable(
        tableName.schema,
        tableName.table,
        schema,
        ConstantExprEvaluator::evaluateProperties(
            properties, velox::core::QueryCtx::create()));
  }

  connector::TablePtr createTable(
      const std::string& name,
      const RowTypePtr& tableType,
      const folly::F14FastMap<std::string, velox::Variant>& options) {
    return createTable(kDefaultSchema, name, tableType, options);
  }

  // Registers a CTAS target without committing; the CTAS write commits it. Per
  // the ConnectorMetadata contract the table becomes findable only after that
  // write's finishWrite, so pre-committing here would write a spurious empty
  // stats file.
  connector::TablePtr createTable(const lp::CreateTableAsStatement& statement) {
    hiveMetadata().dropTableIfExists(statement.tableName());
    return folly::coro::blockingWait(
        application::DdlExecutor::co_createTable(
            statement,
            *connector::makeTestContext("test"),
            velox::core::QueryCtx::create(),
            /*explain=*/false));
  }

  lp::LogicalPlanNodePtr parseInsert(std::string_view sql) {
    auto statement = prestoParser().parse(sql);
    VELOX_CHECK(statement->isInsert());
    return statement->as<::axiom::sql::presto::InsertStatement>()->plan();
  }

  void runCtas(
      const std::string& sql,
      int64_t writtenRows,
      const std::function<void(const MultiFragmentPlan& plan)>& verifyPlan =
          nullptr,
      const MultiFragmentPlan::Options& options = {
          .maxRemotePartitions = 4,
          .maxLocalPartitions = 4,
      }) {
    SCOPED_TRACE(sql);

    auto statement = prestoParser().parse(sql);
    VELOX_CHECK(statement->isCreateTableAsSelect());

    const auto& ctas = *statement->as<::axiom::sql::presto::DdlSqlStatement>()
                            ->statement()
                            ->as<lp::CreateTableAsStatement>();

    auto table = createTable(ctas);

    connector::SchemaResolver schemaResolver{
        connector::ConnectorMetadataRegistry::global()};
    schemaResolver.setTargetTable(
        std::string(ctas.connectorId()), ctas.tableName(), table);

    auto plan = planVelox(ctas.plan(), schemaResolver, options);
    if (verifyPlan != nullptr) {
      verifyPlan(*plan.plan);
      if (::testing::Test::HasNonfatalFailure()) {
        return;
      }
    }

    verifyPlanSerde(*plan.plan, pool());

    auto result = runFragmentedPlan(plan);

    checkWrittenRows(result, writtenRows);
  }

  // Runs a CTAS whose distributed plan must match 'matcher'.
  void runCtas(
      const std::string& sql,
      int64_t writtenRows,
      const std::shared_ptr<core::PlanMatcher>& matcher,
      const MultiFragmentPlan::Options& options = {
          .maxRemotePartitions = 4,
          .maxLocalPartitions = 4,
      }) {
    runCtas(
        sql,
        writtenRows,
        [&](const auto& plan) {
          AXIOM_ASSERT_DISTRIBUTED_PLAN(&plan, matcher);
        },
        options);
  }

  // Runs an INSERT whose distributed plan must match 'matcher'.
  void runInsert(
      const std::string& sql,
      int64_t writtenRows,
      const std::shared_ptr<core::PlanMatcher>& matcher) {
    SCOPED_TRACE(sql);
    auto plan = planVelox(parseInsert(sql));
    AXIOM_ASSERT_DISTRIBUTED_PLAN(plan.plan, matcher);
    checkWrittenRows(runFragmentedPlan(plan), writtenRows);
  }

  void runCreateTable(std::string_view sql) {
    SCOPED_TRACE(sql);

    auto statement = prestoParser().parse(sql);
    VELOX_CHECK(statement->isCreateTable());

    const auto& create = *statement->as<::axiom::sql::presto::DdlSqlStatement>()
                              ->statement()
                              ->as<lp::CreateTableStatement>();

    createTable(
        create.tableName(),
        create.declaration().rowType(),
        create.declaration().properties);
  }

  const connector::hive::LocalHiveTableLayout& getLayout(
      std::string_view tableName) {
    auto table =
        hiveMetadata().findTable({kDefaultSchema, std::string(tableName)});
    VELOX_CHECK_NOT_NULL(table, "Table not found: {}", tableName);

    VELOX_CHECK_EQ(1, table->layouts().size());

    return *table->primaryLayout()->as<connector::hive::LocalHiveTableLayout>();
  }

  static std::vector<const connector::hive::FileInfo*> sortFilesByBucket(
      const std::vector<std::unique_ptr<const connector::hive::FileInfo>>&
          files) {
    std::vector<const connector::hive::FileInfo*> sortedFiles;
    sortedFiles.reserve(files.size());
    for (const auto& file : files) {
      sortedFiles.emplace_back(file.get());
    }

    std::sort(
        sortedFiles.begin(),
        sortedFiles.end(),
        [](const auto& a, const auto& b) {
          return a->bucketNumber < b->bucketNumber;
        });

    return sortedFiles;
  }

  test::TestResult runSelect(const std::string& sql) {
    auto logicalPlan = parseSelect(sql, exec::test::kHiveConnectorId);
    return runVelox(logicalPlan);
  }

  void verifyPartitionedLayout(
      const connector::hive::LocalHiveTableLayout& layout,
      const std::string& partitionedByColumn,
      int numBuckets,
      const std::optional<std::string>& sortedByColumn = std::nullopt) {
    const auto tableName = layout.table().name().toString();
    SCOPED_TRACE(tableName);

    ASSERT_EQ(1, layout.partitionColumns().size());
    ASSERT_EQ(partitionedByColumn, layout.partitionColumns().at(0)->name());

    ASSERT_EQ(numBuckets, layout.numBuckets());
    ASSERT_EQ(numBuckets, layout.files().size());

    if (sortedByColumn.has_value()) {
      ASSERT_EQ(1, layout.orderColumns().size());
      ASSERT_EQ(1, layout.sortOrder().size());

      ASSERT_EQ(sortedByColumn.value(), layout.orderColumns().at(0)->name());
    } else {
      ASSERT_EQ(0, layout.orderColumns().size());
      ASSERT_EQ(0, layout.sortOrder().size());
    }

    ASSERT_EQ(0, layout.hivePartitionColumns().size());

    {
      auto testResult = runSelect(
          fmt::format("SELECT distinct \"$path\" FROM {}", tableName));
      ASSERT_EQ(numBuckets, testResult.countRows());
    }

    {
      auto testResult = runSelect(
          fmt::format("SELECT distinct \"$bucket\" FROM {}", tableName));
      ASSERT_EQ(numBuckets, testResult.countRows());
    }

    const auto sortedFiles = sortFilesByBucket(layout.files());

    int64_t totalRows = 0;
    std::vector<int64_t> fileRowCounts;
    {
      auto testResult = runSelect(
          fmt::format(
              "SELECT \"$bucket\", \"$path\", count(*) FROM {} GROUP BY 1, 2 ORDER BY 1",
              tableName));
      ASSERT_EQ(numBuckets, testResult.countRows());

      int32_t expectedBucket = 0;
      for (const auto& result : testResult.results) {
        auto* buckets = result->childAt(0)->as<SimpleVector<int32_t>>();
        auto* paths = result->childAt(1)->as<SimpleVector<StringView>>();
        auto* rows = result->childAt(2)->as<SimpleVector<int64_t>>();
        for (auto i = 0; i < buckets->size(); ++i) {
          ASSERT_TRUE(!buckets->isNullAt(i));
          ASSERT_EQ(expectedBucket, buckets->valueAt(i));

          const auto& expectedFile = sortedFiles.at(expectedBucket);

          ASSERT_TRUE(!paths->isNullAt(i));
          ASSERT_EQ(expectedFile->path, paths->valueAt(i));
          ASSERT_EQ(expectedBucket, expectedFile->bucketNumber);

          ASSERT_TRUE(!rows->isNullAt(i));
          fileRowCounts.emplace_back(rows->valueAt(i));
          totalRows += fileRowCounts.back();

          ++expectedBucket;
        }
      }
    }

    auto runCount = [&](const std::string& filter) {
      auto testResult = runSelect(
          fmt::format("SELECT count(*) FROM {} {}", tableName, filter));
      auto count = testResult.getOnlyResult();
      VELOX_CHECK(!count.isNull());
      return count.value<int64_t>();
    };

    for (auto i = 0; i < numBuckets; ++i) {
      const auto fileRowCount = fileRowCounts.at(i);

      ASSERT_EQ(
          fileRowCount, runCount(fmt::format("WHERE \"$bucket\" = {}", i)));

      ASSERT_EQ(
          fileRowCount,
          runCount(
              fmt::format("WHERE \"$path\" = '{}'", sortedFiles.at(i)->path)));
    }

    ASSERT_EQ(totalRows, runCount(""));
  }

  static void checkWrittenRows(
      const test::TestResult& result,
      int64_t writtenRows) {
    ASSERT_EQ(1, result.results.size());
    ASSERT_EQ(1, result.results[0]->size());

    const auto& child = result.results[0]->childAt(0);
    ASSERT_TRUE(child);
    ASSERT_EQ(1, child->size());

    const auto value = child->variantAt(0);
    ASSERT_TRUE(!value.isNull());

    ASSERT_EQ(writtenRows, value.value<int64_t>());
  }

  void checkTableData(
      const std::string& tableName,
      const RowVectorPtr& expectedData) {
    auto logicalPlan =
        lp::PlanBuilder(makeContext())
            .tableScan(exec::test::kHiveConnectorId, kDefaultSchema, tableName)
            .build();

    checkSameSingleNode(logicalPlan, {expectedData});
  }

  std::vector<RowVectorPtr> makeTestData(
      size_t numBatches,
      vector_size_t batchSize) {
    std::vector<RowVectorPtr> data;
    for (size_t i = 0; i < numBatches; ++i) {
      auto start = i * batchSize;
      std::string str;
      data.push_back(makeRowVector(
          {"key1", "key2", "data", "ds"},
          {
              makeFlatVector<int64_t>(
                  batchSize, [&](auto row) { return row + start; }),
              makeFlatVector<int32_t>(
                  batchSize, [&](auto row) { return (row + start) % 19; }),
              makeFlatVector<int64_t>(
                  batchSize, [&](auto row) { return row + start + 2; }),
              makeFlatVector<StringView>(
                  batchSize,
                  [&](auto row) {
                    str = fmt::format("2025-09-{}", ((row + start) % 2));
                    return StringView(str);
                  }),
          }));
    }
    return data;
  }
};

TEST_F(WriteTest, basic) {
  SCOPE_EXIT {
    dropTableIfExists("test");
    dropTableIfExists("test2");
  };

  auto tableType = ROW({
      {"key1", BIGINT()},
      {"key2", INTEGER()},
      {"data", BIGINT()},
      {"data2", VARCHAR()},
      {"ds", VARCHAR()},
  });

  folly::F14FastMap<std::string, velox::Variant> options = {
      {"format", "parquet"},
      {"compression_kind", "snappy"},
  };

  createTable("test", tableType, options);

  static constexpr vector_size_t kTestBatchSize = 2048;
  auto data = makeTestData(10, kTestBatchSize);

  auto context = makeContext(exec::test::kHiveConnectorId);
  auto writePlan =
      lp::PlanBuilder(context)
          .values({data})
          .tableWrite(
              "test", lp::WriteKind::kInsert, {"key1", "key2", "data", "ds"})
          .build();
  checkWrittenRows(runVelox(writePlan), kTestBatchSize * 10);

  auto countTestTable = [&] {
    auto countPlan = lp::PlanBuilder(context)
                         .tableScan("test")
                         .aggregate({}, {"count(1)"})
                         .build();

    auto result = runVelox(countPlan);
    return result.results[0]->childAt(0)->as<FlatVector<int64_t>>()->valueAt(0);
  };

  EXPECT_EQ(kTestBatchSize * 10, countTestTable());

  auto errorPlan = lp::PlanBuilder(context)
                       .values(makeTestData(100, kTestBatchSize))
                       .tableWrite(
                           "test",
                           lp::WriteKind::kInsert,
                           {"key1", "key2", "data", "ds"},
                           {"key1", "key2", "key1 % (key1 - 200000)", "ds"})
                       .build();
  VELOX_ASSERT_THROW(runVelox(errorPlan), "divide by");

  EXPECT_EQ(kTestBatchSize * 10, countTestTable());

  std::vector<RowVectorPtr> expectedData;
  expectedData.reserve(data.size());
  for (const auto& vector : data) {
    expectedData.emplace_back(makeRowVector({
        vector->childAt(0),
        vector->childAt(1),
        vector->childAt(2),
        /*data2*/ makeAllNullFlatVector<std::string>(vector->size()),
        vector->childAt(3),
    }));
  }

  {
    auto readPlan = lp::PlanBuilder(context).tableScan("test").build();
    checkSameSingleNode(readPlan, expectedData);
  }

  // Create a second table to copy the first one into.
  createTable("test2", tableType, options);

  auto copyPlan = lp::PlanBuilder(context)
                      .tableScan("test")
                      .tableWrite(
                          "test2",
                          lp::WriteKind::kInsert,
                          {"key1", "key2", "data", "data2", "ds"})
                      .build();
  checkWrittenRows(runVelox(copyPlan), kTestBatchSize * 10);

  {
    auto readPlan = lp::PlanBuilder(context).tableScan("test2").build();
    checkSameSingleNode(readPlan, expectedData);
  }
}

TEST_F(WriteTest, insertSql) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  createTable(
      "test", ROW({"a", "b", "c"}, {INTEGER(), DOUBLE(), VARCHAR()}), {});

  {
    auto logicalPlan = parseInsert("INSERT INTO test SELECT 1, 0.123, 'foo'");
    checkWrittenRows(runVelox(logicalPlan), 1);
  }

  {
    auto logicalPlan =
        parseInsert("INSERT INTO test(c, a, b) SELECT 'bar', 2, 1.23");
    checkWrittenRows(runVelox(logicalPlan), 1);
  }

  {
    auto logicalPlan = parseInsert(
        "INSERT INTO test(a, b) "
        "SELECT x, x * 0.1 FROM unnest(array[3, 4, 5]) as t(x)");
    checkWrittenRows(runVelox(logicalPlan), 3);
  }

  checkTableData(
      "test",
      makeRowVector({
          makeFlatVector<int32_t>({1, 2, 3, 4, 5}),
          makeFlatVector<double>({0.123, 1.23, 0.3, 0.4, 0.5}),
          makeNullableFlatVector<std::string>(
              {"foo", "bar", std::nullopt, std::nullopt, std::nullopt}),
      }));
}

// INSERT into a bucketed table where the column feeding the bucket column is
// named differently from the target column.
TEST_F(WriteTest, insertBucketedSql) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCreateTable(
      "CREATE TABLE test(a integer, b double) "
      "WITH (bucket_count = 8, bucketed_by = ARRAY['a'])");

  {
    auto logicalPlan = parseInsert(
        "INSERT INTO test SELECT x, x * 0.1 FROM unnest(array[1, 2, 4]) AS t(x)");
    checkWrittenRows(runVelox(logicalPlan), 3);
    checkTableData(
        "test",
        makeRowVector({
            makeFlatVector<int32_t>({1, 2, 4}),
            makeFlatVector<double>({0.1, 0.2, 0.4}),
        }));
  }

  {
    auto logicalPlan = parseInsert(
        "INSERT INTO test(b, a) SELECT x * 0.2, x * 2 FROM unnest(array[1, 2, 4]) AS t(x)");
    checkWrittenRows(runVelox(logicalPlan), 3);
    checkTableData(
        "test",
        makeRowVector({
            makeFlatVector<int32_t>({1, 2, 4, 2, 4, 8}),
            makeFlatVector<double>({0.1, 0.2, 0.4, 0.2, 0.4, 0.8}),
        }));
  }
}

TEST_F(WriteTest, ctasSql) {
  {
    SCOPE_EXIT {
      dropTableIfExists("test");
    };

    runCtas("CREATE TABLE test(a, b, c) AS SELECT 1, 0.123, 'foo'", 1);

    ASSERT_TRUE(hiveMetadata().findTable({kDefaultSchema, "test"}) != nullptr);
    checkTableData(
        "test",
        makeRowVector({
            makeFlatVector<int32_t>({1}),
            makeFlatVector<double>({0.123}),
            makeFlatVector<std::string>({"foo"}),
        }));
  }

  {
    SCOPE_EXIT {
      dropTableIfExists("test");
    };

    runCtas(
        "CREATE TABLE test AS "
        "SELECT x, x * 0.1 as y FROM unnest(array[1, 2, 3]) as t(x)",
        3);

    ASSERT_TRUE(hiveMetadata().findTable({kDefaultSchema, "test"}) != nullptr);
    checkTableData(
        "test",
        makeRowVector({
            makeFlatVector<int32_t>({1, 2, 3}),
            makeFlatVector<double>({0.1, 0.2, 0.3}),
        }));
  }

  // Verify that newly created table is deleted if write fails.
  {
    SCOPE_EXIT {
      dropTableIfExists("test");
    };

    VELOX_ASSERT_THROW(
        runCtas("CREATE TABLE test(a, b, c) AS SELECT 1, 0.123, 123 % 0", 0),
        "Cannot divide by 0");

    ASSERT_TRUE(hiveMetadata().findTable({kDefaultSchema, "test"}) == nullptr);
  }
}

// Verifies that CTAS and INSERT on unpartitioned tables populate per-column
// stats (count, min, max, numDistinct, average size of variable-width values)
// and that INSERT merges with existing stats. Strings get a min and max only
// when every value is at most 20 bytes long.
TEST_F(WriteTest, columnStatsUnpartitioned) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test AS "
      "SELECT n_nationkey AS x, n_nationkey * 1.5 AS y, "
      "CAST(n_nationkey AS VARCHAR) AS s, "
      "to_utf8(CAST(n_nationkey AS VARCHAR)) AS payload, "
      "n_name AS c "
      "FROM nation WHERE n_nationkey < 10",
      10);

  auto verifyStats = [&](int64_t expectedNumValues,
                         int64_t expectedMinX,
                         int64_t expectedMaxX,
                         int32_t expectedAvgSizeS,
                         const std::optional<velox::Variant>& expectedMinC,
                         const std::optional<velox::Variant>& expectedMaxC) {
    auto table = hiveMetadata().findTable({kDefaultSchema, "test"});
    ASSERT_TRUE(table != nullptr);

    // Integer column 'x'.
    {
      const auto* column = table->findColumn("x");
      ASSERT_TRUE(column != nullptr);
      const auto* stats = column->stats();
      ASSERT_TRUE(stats != nullptr);

      EXPECT_EQ(expectedNumValues, stats->numValues);
      ASSERT_TRUE(stats->min.has_value());
      EXPECT_EQ(expectedMinX, stats->min->value<int64_t>());
      ASSERT_TRUE(stats->max.has_value());
      EXPECT_EQ(expectedMaxX, stats->max->value<int64_t>());
      ASSERT_TRUE(stats->numDistinct.has_value());
      EXPECT_GT(stats->numDistinct.value(), 0);
      EXPECT_FALSE(stats->avgSizeInBytes.has_value());
    }

    // Double column 'y'.
    {
      const auto* column = table->findColumn("y");
      ASSERT_TRUE(column != nullptr);
      const auto* stats = column->stats();
      ASSERT_TRUE(stats != nullptr);

      EXPECT_EQ(expectedNumValues, stats->numValues);
      ASSERT_TRUE(stats->min.has_value());
      ASSERT_TRUE(stats->max.has_value());
    }

    // Varchar column 's'. Each value counts its characters plus a 4-byte
    // offset.
    {
      const auto* column = table->findColumn("s");
      ASSERT_TRUE(column != nullptr);
      const auto* stats = column->stats();
      ASSERT_TRUE(stats != nullptr);

      EXPECT_EQ(expectedNumValues, stats->numValues);
      EXPECT_EQ(velox::Variant("0"), stats->min);
      EXPECT_EQ(velox::Variant("9"), stats->max);
      EXPECT_EQ(expectedAvgSizeS, stats->avgSizeInBytes);
    }

    // Varchar column 'c'.
    {
      const auto* stats = table->findColumn("c")->stats();
      ASSERT_NE(stats, nullptr);

      EXPECT_EQ(expectedNumValues, stats->numValues);
      EXPECT_EQ(expectedMinC, stats->min);
      EXPECT_EQ(expectedMaxC, stats->max);
    }

    {
      const auto* column = table->findColumn("payload");
      ASSERT_NE(column, nullptr);
      const auto* stats = column->stats();
      ASSERT_NE(stats, nullptr);

      EXPECT_EQ(expectedNumValues, stats->numValues);
      EXPECT_FALSE(stats->min.has_value());
      EXPECT_FALSE(stats->max.has_value());
      ASSERT_TRUE(stats->numDistinct.has_value());
      EXPECT_GT(stats->numDistinct.value(), 0);
      EXPECT_EQ(expectedAvgSizeS, stats->avgSizeInBytes);
    }
  };

  // Keys 0 to 9 are 1 character, so 5 bytes. Nation names are short.
  verifyStats(
      10, 0, 9, 5, velox::Variant("ALGERIA"), velox::Variant("INDONESIA"));

  // INSERT more data. Stats should be merged (counts summed, min/max
  // extended). Comments are longer than 20 bytes, so 'c' loses its bounds.
  {
    auto logicalPlan = parseInsert(
        "INSERT INTO test "
        "SELECT n_nationkey, n_nationkey * 1.5, CAST(n_nationkey AS VARCHAR), "
        "to_utf8(CAST(n_nationkey AS VARCHAR)), n_comment "
        "FROM nation WHERE n_nationkey >= 10");
    checkWrittenRows(runVelox(logicalPlan), 15);
  }

  // Keys 10 to 24 are 6 bytes: (10 * 5 + 15 * 6) / 25 = 5.6.
  verifyStats(25, 0, 24, 6, std::nullopt, std::nullopt);
}

// Verifies that all-null columns produce zero count, no min/max/ndv, and an
// average size of 0 for a variable-width column.
TEST_F(WriteTest, columnStatsAllNulls) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test AS "
      "SELECT CAST(null AS INTEGER) AS x, CAST(null AS DOUBLE) AS y, "
      "CAST(null AS VARCHAR) AS s "
      "FROM nation",
      25);

  auto table = hiveMetadata().findTable({kDefaultSchema, "test"});
  ASSERT_NE(table, nullptr);

  for (const auto& columnName : {"x", "y", "s"}) {
    SCOPED_TRACE(columnName);
    const auto* column = table->findColumn(columnName);
    ASSERT_NE(column, nullptr);
    const auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);

    EXPECT_EQ(0, stats->numValues);
    EXPECT_FALSE(stats->min.has_value());
    EXPECT_FALSE(stats->max.has_value());
    ASSERT_TRUE(stats->numDistinct.has_value());
    EXPECT_EQ(0, stats->numDistinct.value());
  }

  EXPECT_EQ(0, table->findColumn("s")->stats()->avgSizeInBytes);
}

// Verifies that INSERT into a table created empty populates per-column stats.
TEST_F(WriteTest, columnStatsEmptyTable) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test AS SELECT * FROM (VALUES (1, 'ab')) AS t(x, s) "
      "WHERE false",
      0);

  {
    auto logicalPlan =
        parseInsert("INSERT INTO test VALUES (1, 'abcdef'), (2, 'ab')");
    checkWrittenRows(runVelox(logicalPlan), 2);
  }

  const auto table = hiveMetadata().findTable({kDefaultSchema, "test"});
  ASSERT_NE(table, nullptr);

  const auto* x = table->findColumn("x")->stats();
  ASSERT_NE(x, nullptr);
  EXPECT_EQ(2, x->numValues);
  EXPECT_EQ(velox::Variant(1), x->min);
  EXPECT_EQ(velox::Variant(2), x->max);
  EXPECT_EQ(2, x->numDistinct);
  EXPECT_FALSE(x->avgSizeInBytes.has_value());

  // Each value counts its characters plus a 4-byte offset: 'abcdef' is 10
  // bytes and 'ab' is 6.
  const auto* s = table->findColumn("s")->stats();
  ASSERT_NE(s, nullptr);
  EXPECT_EQ(2, s->numValues);
  EXPECT_EQ(2, s->numDistinct);
  EXPECT_EQ(8, s->avgSizeInBytes);
}

// Verifies that CTAS collects only statistics supported by each custom type.
TEST_F(WriteTest, columnStatsCustomTypes) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test AS "
      "SELECT json_parse('1') AS json_value, "
      "DATE '2026-01-02' AS date_value FROM nation",
      25);

  const auto table = hiveMetadata().findTable({kDefaultSchema, "test"});
  ASSERT_NE(table, nullptr);

  {
    const auto* column = table->findColumn("json_value");
    ASSERT_NE(column, nullptr);
    const auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);

    EXPECT_EQ(25, stats->numValues);
    EXPECT_FALSE(stats->min.has_value());
    EXPECT_FALSE(stats->max.has_value());
    EXPECT_FALSE(stats->numDistinct.has_value());
  }

  {
    const auto* column = table->findColumn("date_value");
    ASSERT_NE(column, nullptr);
    const auto* stats = column->stats();
    ASSERT_NE(stats, nullptr);

    EXPECT_EQ(25, stats->numValues);
    EXPECT_TRUE(stats->min.has_value());
    EXPECT_TRUE(stats->max.has_value());
    ASSERT_TRUE(stats->numDistinct.has_value());
    EXPECT_EQ(1, stats->numDistinct.value());
  }
}

// Verifies that CTAS on partitioned tables stores per-partition stats but
// does not produce table-level stats.
TEST_F(WriteTest, columnStatsPartitioned) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test WITH (partitioned_by = ARRAY['pk']) AS "
      "SELECT n_nationkey AS x, n_nationkey * 2 AS y, n_nationkey % 3 AS pk "
      "FROM nation WHERE n_nationkey < 12",
      12);

  auto table = hiveMetadata().findTable({kDefaultSchema, "test"});
  ASSERT_NE(table, nullptr);

  const auto tablePath = localTablePath(table->name().table);

  // No table-level .stats file for partitioned tables.
  EXPECT_FALSE(std::filesystem::exists(tablePath + "/.stats"));

  // Each partition directory should have a .stats file.
  for (const auto& entry : std::filesystem::directory_iterator(tablePath)) {
    if (!entry.is_directory()) {
      continue;
    }
    auto statsFile = entry.path() / ".stats";
    EXPECT_TRUE(std::filesystem::exists(statsFile))
        << "Missing .stats in partition: " << entry.path().filename();
  }
}

TEST_F(WriteTest, ctasPartitionedSql) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test WITH (partitioned_by = ARRAY['pk']) AS "
      "SELECT n_nationkey, n_name, n_nationkey % 3 as pk FROM nation",
      25);

  auto table = hiveMetadata().findTable({kDefaultSchema, "test"});
  ASSERT_TRUE(table != nullptr);

  ASSERT_EQ(1, table->layouts().size());

  auto layout =
      table->primaryLayout()->as<connector::hive::LocalHiveTableLayout>();
  ASSERT_EQ(1, layout->hivePartitionColumns().size());
  ASSERT_EQ("pk", layout->hivePartitionColumns().at(0)->name());

  ASSERT_EQ(0, layout->partitionColumns().size());
}

const velox::core::PlanNodePtr nodeAt(
    const MultiFragmentPlan& plan,
    size_t index) {
  return plan.stages().at(index).plan;
}

// Verify that distributed plan has exchange before table write and
// tableWriteMerge after. The coordinator gets a kFinal merge after the
// gather exchange.
void verifyPartitionedWrite(const MultiFragmentPlan& plan) {
  auto matcher = core::PlanMatcherBuilder()
                     .tableScan()
                     .notBucketed()
                     .project()
                     .shuffle()
                     .localPartition()
                     .tableWrite()
                     .localGather()
                     .tableWriteMerge()
                     .shuffle()
                     .tableWriteMerge()
                     .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(&plan, matcher);
}

// Verify that table write is collocated with table scan (no exchange between
// the two) and runs one task per bucket group. 'partitionType' is the target
// table's bucketing, which partitions the rows among the writers.
void verifyCollocatedWrite(
    const MultiFragmentPlan& plan,
    std::shared_ptr<const connector::PartitionType> partitionType) {
  auto matcher = core::PlanMatcherBuilder()
                     .tableScan("test")
                     .fragment({.width = 4, .bucketedScans = 1})
                     .project({"key", "l_orderkey", "l_linenumber + 1 as x"})
                     // TODO Enhance the optimizer to eliminate local exchange.
                     .localPartition({"key"}, std::move(partitionType))
                     .tableWrite({"key", "l_orderkey", "x"})
                     .localGather()
                     .tableWriteMerge()
                     .gather()
                     .tableWriteMerge()
                     .build();
  AXIOM_ASSERT_DISTRIBUTED_PLAN(&plan, matcher);
}

// Verifies that CTAS with a Values input (single-fragment, single-threaded
// pipeline) does not produce LocalGather + TableWriteMerge nodes even when
// numWorkers > 1 and numDrivers > 1.
TEST_F(WriteTest, ctasValuesNoMerge) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test(a, b, c) AS SELECT 1, 0.123, 'foo'",
      1,
      [](const auto& plan) {
        ASSERT_EQ(1, plan.stages().size());

        auto matcher = matchValues().tableWrite().build();
        AXIOM_ASSERT_PLAN(nodeAt(plan, 0), matcher);
      },
      {.maxRemotePartitions = 4, .maxLocalPartitions = 4});
}

// With 'scaleWriters', a write into a layout without partition columns reads
// its input through an arbitrary exchange, and its writers run in a SINK stage
// of their own. A single-worker plan, a write into a bucketed table and an
// input whose rows the plan caps keep their writers in place.
TEST_F(WriteTest, scaleWriters) {
  SCOPE_EXIT {
    dropTableIfExists("test");
    dropTableIfExists("u");
  };

  optimizerOptions_.scaleWriters = true;

  const std::string nationWithPkSql =
      "SELECT n_nationkey, n_nationkey % 3 AS pk FROM nation";
  const auto nationWithPkData = makeRowVector({
      makeFlatVector<int64_t>(25, std::identity{}),
      makeFlatVector<int64_t>(25, [](auto row) { return row % 3; }),
  });
  // Appends the writers that read 'input' through an arbitrary exchange.
  // 'input' runs in a stage of type 'producer'.
  auto matchScaledWrite = [](core::PlanMatcherBuilder input,
                             core::StageType producer) {
    return input.arbitrary(producer)
        .tableWrite()
        .localGather()
        .tableWriteMerge()
        .gather(core::StageType::kSink)
        .tableWriteMerge()
        .build();
  };

  runCtas(
      "CREATE TABLE test AS " + nationWithPkSql,
      25,
      matchScaledWrite(
          core::PlanMatcherBuilder().tableScan("nation").project(
              {"n_nationkey", "n_nationkey % 3 as pk"}),
          core::StageType::kSource));
  checkTableData("test", nationWithPkData);

  runCtas(
      "CREATE TABLE test WITH (partitioned_by = ARRAY['pk']) AS " +
          nationWithPkSql,
      25,
      matchScaledWrite(
          core::PlanMatcherBuilder().tableScan("nation").project(
              {"n_nationkey", "n_nationkey % 3 as pk"}),
          core::StageType::kSource));
  checkTableData("test", nationWithPkData);

  createTable("test", ROW({"n_nationkey", "pk"}, BIGINT()), {});
  runInsert(
      "INSERT INTO test " + nationWithPkSql,
      25,
      matchScaledWrite(
          core::PlanMatcherBuilder().tableScan("nation").project(
              {"n_nationkey", "n_nationkey % 3 as pk"}),
          core::StageType::kSource));
  checkTableData("test", nationWithPkData);

  const auto numSinkStages = [](const MultiFragmentPlan& plan) {
    return std::ranges::count_if(plan.stages(), [](const auto& stage) {
      return stage.type == core::StageType::kSink;
    });
  };

  // An input whose rows the plan caps runs on one task and keeps its writers
  // there.
  for (const auto& [sql, writtenRows] :
       std::vector<std::pair<std::string, int64_t>>{
           {"SELECT 1 AS a, 'foo' AS b", 1},
           {"SELECT count(*) AS c FROM nation", 1},
           {"SELECT (SELECT max(n_nationkey) FROM nation) AS m", 1},
           {"SELECT n_nationkey FROM nation LIMIT 5", 5},
           {"SELECT n_nationkey FROM nation ORDER BY n_name LIMIT 5", 5},
           {"SELECT DISTINCT n_regionkey FROM nation LIMIT 3", 3},
       }) {
    runCtas("CREATE TABLE test AS " + sql, writtenRows, [&](const auto& plan) {
      EXPECT_EQ(numSinkStages(plan), 0);
    });
  }

  // An input that runs on one task with no cap on its rows gets scaled writers.
  runCtas(
      "CREATE TABLE test AS "
      "SELECT n_nationkey, row_number() OVER (ORDER BY n_name) AS rn "
      "FROM nation",
      25,
      [&](const auto& plan) { EXPECT_EQ(numSinkStages(plan), 1); });

  runCtas(
      "CREATE TABLE u "
      "WITH (bucket_count = 4, bucketed_by = ARRAY['n_nationkey']) AS " +
          nationWithPkSql,
      25,
      core::PlanMatcherBuilder()
          .tableScan("nation")
          .project({"n_nationkey", "n_nationkey % 3 as pk"})
          .shuffle({"n_nationkey"}, core::StageType::kSource)
          .localPartition()
          .tableWrite()
          .localGather()
          .tableWriteMerge()
          .gather(core::StageType::kFixed)
          .tableWriteMerge()
          .build());

  // An aggregation over the bucketed table runs grouped in front of the
  // scaled writers.
  runCtas(
      "CREATE TABLE test AS "
      "SELECT n_nationkey, count(*) AS c FROM u GROUP BY n_nationkey",
      25,
      matchScaledWrite(
          core::PlanMatcherBuilder()
              .tableScan("u")
              .localAggregation({"n_nationkey"}, {"count(*) as c"})
              .fragment({.width = 4, .bucketedScans = 1}),
          core::StageType::kFixed));
  checkTableData(
      "test",
      makeRowVector({
          makeFlatVector<int64_t>(25, std::identity{}),
          makeConstant<int64_t>(1, 25),
      }));

  runCtas(
      "CREATE TABLE test AS " + nationWithPkSql,
      25,
      core::PlanMatcherBuilder()
          .tableScan("nation")
          .project({"n_nationkey", "n_nationkey % 3 as pk"})
          .tableWrite()
          .localGather()
          .tableWriteMerge()
          .build(),
      {.maxRemotePartitions = 1, .maxLocalPartitions = 4});

  optimizerOptions_.scaleWriters = false;
  runCtas(
      "CREATE TABLE test AS " + nationWithPkSql,
      25,
      core::PlanMatcherBuilder()
          .tableScan("nation")
          .project({"n_nationkey", "n_nationkey % 3 as pk"})
          .tableWrite()
          .localGather()
          .tableWriteMerge()
          .gather(core::StageType::kSource)
          .tableWriteMerge()
          .build());
}

// One source value written into two target columns.
TEST_F(WriteTest, ctasRepeatedValue) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test(a, b) AS SELECT n_nationkey, n_nationkey FROM nation",
      25);

  auto nationKeys = makeFlatVector<int64_t>(25, std::identity{});
  checkTableData("test", {makeRowVector({"a", "b"}, {nationKeys, nationKeys})});
}

// Equal inner-join keys remain separate columns in the written table.
TEST_F(WriteTest, ctasJoinKeys) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test AS "
      "SELECT t_k, u_k "
      "FROM (VALUES (1), (2)) AS t(t_k) "
      "JOIN (VALUES (1), (2)) AS u(u_k) ON t_k = u_k",
      2);

  auto keys = makeFlatVector<int32_t>({1, 2});
  checkTableData("test", {makeRowVector({"t_k", "u_k"}, {keys, keys})});
}

TEST_F(WriteTest, ctasBucketedSql) {
  SCOPE_EXIT {
    for (const auto& name : {"test", "more", "same", "fewer"}) {
      dropTableIfExists(name);
    }
  };

  runCtas(
      "CREATE TABLE test WITH (bucket_count = 8, bucketed_by = ARRAY['key']) AS "
      "SELECT rand() as key, l_orderkey, l_partkey, l_linenumber FROM lineitem",
      600'572,
      [](const auto& plan) { verifyPartitionedWrite(plan); });

  verifyPartitionedLayout(getLayout("test"), "key", 8);

  // Copy bucketed table with a larger bucket_count. Expect no shuffle.
  runCtas(
      "CREATE TABLE more WITH (bucket_count = 16, bucketed_by = ARRAY['key']) AS "
      "SELECT key, l_orderkey, l_linenumber + 1 as x FROM test",
      600'572,
      [this](const auto& plan) {
        verifyCollocatedWrite(plan, getLayout("more").partitionType());
      });

  verifyPartitionedLayout(getLayout("more"), "key", 16);

  // Copy bucketed table with same bucket_count. Expect no shuffle.
  runCtas(
      "CREATE TABLE same WITH (bucket_count = 8, bucketed_by = ARRAY['key']) AS "
      "SELECT key, l_orderkey, l_linenumber + 1 as x FROM test",
      600'572,
      [this](const auto& plan) {
        verifyCollocatedWrite(plan, getLayout("same").partitionType());
      });

  verifyPartitionedLayout(getLayout("same"), "key", 8);

  // Copy bucketed table with a smaller bucket_count. Expect shuffle.
  runCtas(
      "CREATE TABLE fewer WITH (bucket_count = 2, bucketed_by = ARRAY['key']) AS "
      "SELECT key, l_orderkey, l_linenumber + 1 as x FROM test",
      600'572,
      [](const auto& plan) { verifyPartitionedWrite(plan); });

  verifyPartitionedLayout(getLayout("fewer"), "key", 2);
}

TEST_F(WriteTest, ctasBucketedSingleNode) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test WITH (bucket_count = 128, bucketed_by = ARRAY['key']) AS "
      "SELECT rand() as key, l_orderkey, l_partkey, l_linenumber FROM lineitem",
      600'572,
      [](const auto& plan) {
        const auto& fragments = plan.stages();
        ASSERT_EQ(1, fragments.size());

        auto matcher = core::PlanMatcherBuilder()
                           .tableScan()
                           .project()
                           .localPartition()
                           .tableWrite()
                           .localGather()
                           .tableWriteMerge()
                           .build();
        AXIOM_ASSERT_PLAN(nodeAt(plan, 0), matcher);
      },
      {.maxRemotePartitions = 1, .maxLocalPartitions = 3});

  verifyPartitionedLayout(getLayout("test"), "key", 128);
}

TEST_F(WriteTest, ctasBucketedSingleThreaded) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test WITH (bucket_count = 64, bucketed_by = ARRAY['key']) AS "
      "SELECT rand() as key, l_orderkey, l_partkey, l_linenumber FROM lineitem",
      600'572,
      [](const auto& plan) {
        const auto& fragments = plan.stages();
        ASSERT_EQ(1, fragments.size());

        auto matcher = core::PlanMatcherBuilder()
                           .tableScan()
                           .project()
                           .tableWrite()
                           .build();
        AXIOM_ASSERT_PLAN(nodeAt(plan, 0), matcher);
      },
      {.maxRemotePartitions = 1, .maxLocalPartitions = 1});

  verifyPartitionedLayout(getLayout("test"), "key", 64);
}

TEST_F(WriteTest, ctasBucketedAndSorted) {
  SCOPE_EXIT {
    dropTableIfExists("test");
  };

  runCtas(
      "CREATE TABLE test WITH (bucket_count = 16, bucketed_by = ARRAY['n_nationkey'], sorted_by = ARRAY['n_name']) AS "
      "SELECT n_nationkey, n_name, 'bar' as y FROM nation",
      25,
      [](const auto& plan) { verifyPartitionedWrite(plan); });

  verifyPartitionedLayout(getLayout("test"), "n_nationkey", 16, "n_name");
}

} // namespace
} // namespace facebook::axiom::optimizer
