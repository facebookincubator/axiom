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
#include <folly/coro/BlockingWait.h>
#include <gmock/gmock.h>
#include "axiom/common/SchemaTableName.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/sql/presto/VectorIndexCodecTrainer.h"
#include "axiom/sql/presto/tests/PrestoParserTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace axiom::sql::presto::test {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

namespace {

class DdlParserTest : public PrestoParserTestBase {
 protected:
  // A catalog other than the default, for names that spell out their catalog.
  static constexpr const char* kOtherConnectorId = "cat";

  void SetUp() override {
    PrestoParserTestBase::SetUp();
    facebook::axiom::connector::ConnectorMetadataRegistry::global().insert(
        kOtherConnectorId,
        std::make_shared<facebook::axiom::connector::TestConnectorMetadata>(
            nullptr));
  }

  void TearDown() override {
    facebook::axiom::connector::ConnectorMetadataRegistry::global().erase(
        kOtherConnectorId);
    PrestoParserTestBase::TearDown();
  }
};

TEST_F(DdlParserTest, insertIntoTable) {
  {
    auto matcher = matchScan().project().tableWrite();
    testInsert("INSERT INTO nation SELECT * FROM nation", matcher);
  }

  {
    auto matcher = matchValues().project().tableWrite();
    testInsert(
        "INSERT INTO nation SELECT 100, 'n-100', 2, 'test comment'", matcher);

    // Omit n_comment. Expect to be filled with default value.
    testInsert(
        "INSERT INTO nation(n_nationkey, n_name, n_regionkey) SELECT 100, 'n-100', 2",
        matcher);

    // Change the order of columns.
    testInsert(
        "INSERT INTO nation(n_nationkey, n_regionkey, n_name) SELECT 100, 2, 'n-100'",
        matcher);

    // The column list names target columns case-insensitively, quoted or not.
    testInsert(
        "INSERT INTO nation(N_NationKey, \"n_REGIONKEY\", n_NAME) SELECT 100, 2, 'n-100'",
        matcher);
  }

  // Wrong types.
  VELOX_ASSERT_THROW(
      parseSql("INSERT INTO nation SELECT 100, 'n-100', 2, 3"),
      "Wrong column type: INTEGER vs. VARCHAR, column 'n_comment' in table \"default\".\"nation\"");

  // Non-existent target column. The error names it as the user wrote it.
  VELOX_ASSERT_THROW(
      parseSql("INSERT INTO nation(no_such_col) SELECT 1"),
      "Column not found: 'no_such_col' in table \"default\".\"nation\"");

  VELOX_ASSERT_THROW(
      parseSql("INSERT INTO nation(NoSuchCol) SELECT 1"),
      "Column not found: 'NoSuchCol' in table \"default\".\"nation\"");
}

TEST_F(DdlParserTest, insertColumnCountMismatch) {
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("INSERT INTO nation SELECT 100, 'n-100', 2"),
      "Insert query has 3 expression(s) but expected 4 target column(s) for table 'nation': 3 vs 4");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "EXPLAIN INSERT INTO default.nation VALUES (100, 'n', 2, 'c', 5)"),
      "Insert query has 5 expression(s) but expected 4 target column(s) for table 'default.nation': 5 vs 4");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("INSERT INTO nation(n_nationkey, n_name) SELECT 100"),
      "Insert query has 1 expression(s) but expected 2 target column(s) for table 'nation': 1 vs 2");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "INSERT INTO nation(n_nationkey, n_name) SELECT 100, 'n-100', 2"),
      "Insert query has 3 expression(s) but expected 2 target column(s) for table 'nation': 3 vs 2");
}

TEST_F(DdlParserTest, deleteFromTable) {
  {
    auto matcher = matchScan("nation").tableWrite();
    testDelete("DELETE FROM nation", matcher);
  }

  {
    auto matcher = matchScan("nation").filter().tableWrite();
    testDelete("DELETE FROM nation WHERE n_regionkey = 1", matcher);
  }

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("DELETE FROM no_such_table"), "Table not found: no_such_table");
}

TEST_F(DdlParserTest, createTableAsSelect) {
  {
    auto ctasMetadata =
        facebook::axiom::connector::ConnectorMetadataRegistry::get(
            kConnectorId);
    auto nationSchema =
        ctasMetadata
            ->findTable(facebook::axiom::SchemaTableName{"default", "nation"})
            ->type();

    auto matcher = matchScan().project().tableWrite();
    testCtas(
        "CREATE TABLE t AS SELECT * FROM nation", "t", nationSchema, matcher);
  }

  auto matcher = matchScan().project().tableWrite();

  testCtas(
      "CREATE TABLE t AS SELECT n_nationkey * 100 as a, n_name as b FROM nation",
      "t",
      ROW({"a", "b"}, {BIGINT(), VARCHAR()}),
      matcher);

  EXPECT_EQ(
      "table",
      parseSql("CREATE TABLE t COMMENT 'table' AS SELECT 1 AS a")
          ->as<CreateTableAsSelectStatement>()
          ->comment());

  // Missing column names.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "CREATE TABLE t AS SELECT n_nationkey * 100, n_name FROM nation"),
      "Column name not specified at position 1");

  testCtas(
      "CREATE TABLE t(a, b) AS SELECT n_nationkey * 100, n_name FROM nation",
      "t",
      ROW({"a", "b"}, {BIGINT(), VARCHAR()}),
      matcher);

  // Table properties.
  testCtas(
      "CREATE TABLE t WITH (partitioned_by = ARRAY['ds']) AS "
      "SELECT n_nationkey, n_name, '2025-10-04' as ds FROM nation",
      "t",
      ROW({"n_nationkey", "n_name", "ds"}, {BIGINT(), VARCHAR(), VARCHAR()}),
      matcher,
      {
          {"partitioned_by", "array_constructor(ds)"},
      });

  testCtas(
      "CREATE TABLE t WITH (partitioned_by = ARRAY['ds'], bucket_count = 4, bucketed_by = ARRAY['n_nationkey']) AS "
      "SELECT n_nationkey, n_name, '2025-10-04' as ds FROM nation",
      "t",
      ROW({"n_nationkey", "n_name", "ds"}, {BIGINT(), VARCHAR(), VARCHAR()}),
      matcher,
      {
          {"partitioned_by", "array_constructor(ds)"},
          {"bucket_count", "4"},
          {"bucketed_by", "array_constructor(n_nationkey)"},
      });
}

TEST_F(DdlParserTest, createTable) {
  testCreateTable("CREATE TABLE t (id INTEGER)", "t", ROW({"id"}, {INTEGER()}));

  // if not exists
  {
    auto statement = parseSql("CREATE TABLE IF NOT EXISTS t (id BIGINT)");
    ASSERT_TRUE(statement->isCreateTable());

    const auto* createTable = statement->as<CreateTableStatement>();
    ASSERT_EQ("t", createTable->tableName().table);
    ASSERT_TRUE(createTable->ifNotExists());
  }

  // Properties. Names are identifiers canonicalized to lowercase, so the same
  // option keys reach the connector whether written lowercase or uppercase.
  for (const auto* withClause : {
           "WITH (partitioned_by = ARRAY['ds'], format = 'ORC')",
           "WITH (PARTITIONED_BY = array['ds'], FORMAT = 'ORC')",
           "with (partitioned_By = ARRAY['ds'], Format = 'ORC')",
       }) {
    testCreateTable(
        std::string("CREATE TABLE t (id INTEGER, ds VARCHAR) ") + withClause,
        "t",
        ROW({"id", "ds"}, {INTEGER(), VARCHAR()}),
        /*properties=*/
        {{"partitioned_by", "array_constructor(ds)"}, {"format", "ORC"}});
  }

  // a variety of different types
  testCreateTable(
      "CREATE TABLE t ("
      "  tiny_col TINYINT,"
      "  small_col SMALLINT,"
      "  int_col INT,"
      "  big_col BIGINT,"
      "  real_col REAL,"
      "  double_col DOUBLE,"
      "  varchar_col VARCHAR,"
      "  bool_col BOOLEAN"
      ")",
      "t",
      ROW({"tiny_col",
           "small_col",
           "int_col",
           "big_col",
           "real_col",
           "double_col",
           "varchar_col",
           "bool_col"},
          {TINYINT(),
           SMALLINT(),
           INTEGER(),
           BIGINT(),
           REAL(),
           DOUBLE(),
           VARCHAR(),
           BOOLEAN()}));

  // complex types
  testCreateTable(
      "CREATE TABLE t (ids ARRAY<INTEGER>)",
      "t",
      ROW({"ids"}, {ARRAY(INTEGER())}));
  testCreateTable(
      "CREATE TABLE t (kv MAP<VARCHAR, BIGINT>)",
      "t",
      ROW({"kv"}, {MAP(VARCHAR(), BIGINT())}));
  testCreateTable(
      "CREATE TABLE t (nested_map MAP<VARCHAR, ARRAY<INTEGER>>)",
      "t",
      ROW({"nested_map"}, {MAP(VARCHAR(), ARRAY(INTEGER()))}));
  testCreateTable(
      "CREATE TABLE t (nested ROW(a INTEGER, b VARCHAR))",
      "t",
      ROW({"nested"}, {ROW({"a", "b"}, {INTEGER(), VARCHAR()})}));
  testCreateTable(
      "CREATE TABLE t (price DECIMAL(10, 2))",
      "t",
      ROW({"price"}, {DECIMAL(10, 2)}));

  // like clause
  {
    auto likeMetadata =
        facebook::axiom::connector::ConnectorMetadataRegistry::get(
            kConnectorId);
    auto likeSchema =
        likeMetadata
            ->findTable(facebook::axiom::SchemaTableName{"default", "nation"})
            ->type();
    testCreateTable("CREATE TABLE copy (LIKE nation)", "copy", likeSchema);
  }

  // like clause + some more columns
  {
    auto likeMetadata2 =
        facebook::axiom::connector::ConnectorMetadataRegistry::get(
            kConnectorId);
    auto likeSchema =
        likeMetadata2
            ->findTable(facebook::axiom::SchemaTableName{"default", "nation"})
            ->type();

    // should respect the order of (before, LIKE, after)
    std::vector<std::string> names = {"before"};
    std::vector<TypePtr> types = {INTEGER()};
    for (int i = 0; i < likeSchema->size(); ++i) {
      names.push_back(likeSchema->nameOf(i));
      types.push_back(likeSchema->childAt(i));
    }
    names.push_back("after");
    types.push_back(DOUBLE());

    testCreateTable(
        "CREATE TABLE extended (before INTEGER, LIKE nation, after DOUBLE)",
        "extended",
        ROW(std::move(names), std::move(types)));
  }

  // NOT NULL, comments, column properties and the primary key reach the
  // statement. The table and its columns are named as the connector stores
  // them: lowercase.
  {
    auto statement = parseSql(
        "CREATE TABLE MyT (Id BIGINT NOT NULL COMMENT 'key', "
        "V VARCHAR WITH (x = 1), PRIMARY KEY (ID)) COMMENT 'table'");
    const auto* create = statement->as<CreateTableStatement>();
    EXPECT_EQ("myt", create->tableName().table);
    const auto& columns = create->columns();
    ASSERT_EQ(2, columns.size());
    EXPECT_EQ("id", columns[0].name);
    EXPECT_EQ("v", columns[1].name);
    EXPECT_FALSE(columns[0].nullable);
    EXPECT_EQ("key", columns[0].comment);
    EXPECT_TRUE(columns[0].properties.empty());
    EXPECT_TRUE(columns[1].nullable);
    EXPECT_EQ(std::nullopt, columns[1].comment);
    assertProperties(columns[1].properties, {{"x", "1"}});
    EXPECT_EQ("table", create->comment());
    EXPECT_THAT(create->primaryKey(), testing::ElementsAre("id"));
  }

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("CREATE TABLE t (id INTEGER, UNIQUE (id))"),
      "UNIQUE is not supported yet");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("CREATE TABLE t (id INTEGER, CONSTRAINT pk PRIMARY KEY (id))"),
      "Constraint names are not supported yet: pk");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "CREATE TABLE t (id INTEGER, PRIMARY KEY (id), PRIMARY KEY (id))"),
      "Table has more than one PRIMARY KEY");

  // duplicate column names, matched ignoring case and named as written
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("CREATE TABLE t (id INTEGER, id VARCHAR)"),
      "Duplicate column name: id");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("CREATE TABLE t (id INTEGER, ID VARCHAR)"),
      "Duplicate column name: ID");

  // unknown type
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("CREATE TABLE t (id UNKNOWNTYPE)"), "Cannot resolve type");

  // invalid decimal type parameters
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("CREATE TABLE t (price DECIMAL(VARCHAR, ARRAY<INTEGER>))"),
      "Could not be converted to INTEGER_LITERAL");

  // unknown constraint column
  VELOX_ASSERT_THROW(
      parseSql("CREATE TABLE t (id INTEGER, PRIMARY KEY (unknown))"),
      "Constraint on unknown column: unknown");

  // duplicate constraint column
  VELOX_ASSERT_THROW(
      parseSql("CREATE TABLE t (id INTEGER, PRIMARY KEY (id, id))"),
      "Duplicate constraint column: id");
  VELOX_ASSERT_THROW(
      parseSql("CREATE TABLE t (id INTEGER, PRIMARY KEY (id, ID))"),
      "Duplicate constraint column: id");

  // duplicate table property
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "CREATE TABLE t (id INTEGER) WITH (format = 'ORC', format = 'PARQUET')"),
      "Duplicate property");
}

TEST_F(DdlParserTest, createTableLikeProperties) {
  auto metadata =
      facebook::axiom::connector::ConnectorMetadataRegistry::get(kConnectorId);

  const auto rowType = ROW({"a", "b"}, INTEGER());

  // Register a source table that carries a table property.
  folly::coro::blockingWait(metadata->co_createTable(
      /*session=*/nullptr,
      facebook::axiom::SchemaTableName{"default", "src"},
      facebook::axiom::connector::TableDefinition::create(
          rowType,
          {{std::string(
                facebook::axiom::connector::TestConnectorMetadata::kExplainIo),
            Variant::array(std::vector<Variant>{Variant("a")})}}),
      /*ifNotExists=*/false,
      /*explain=*/false));

  // LIKE ... INCLUDING PROPERTIES carries the source table's properties.
  testCreateTable(
      "CREATE TABLE copy (LIKE src INCLUDING PROPERTIES)",
      "copy",
      rowType,
      /*properties=*/{{"explain_io", "[\"a\"]"}});

  // An explicit WITH property overrides the inherited one.
  testCreateTable(
      "CREATE TABLE copy_override (LIKE src INCLUDING PROPERTIES) "
      "WITH (explain_io = ARRAY['b'])",
      "copy_override",
      rowType,
      /*properties=*/{{"explain_io", "array_constructor(b)"}});

  // The default (no option) copies columns only, not properties.
  testCreateTable("CREATE TABLE copy2 (LIKE src)", "copy2", rowType);

  // EXCLUDING PROPERTIES behaves like the default: columns only.
  testCreateTable(
      "CREATE TABLE copy3 (LIKE src EXCLUDING PROPERTIES)", "copy3", rowType);
}

TEST_F(DdlParserTest, dropTable) {
  {
    auto statement = parseSql("DROP TABLE t");
    ASSERT_TRUE(statement->isDropTable());

    const auto* dropTable = statement->as<DropTableStatement>();
    ASSERT_EQ("t", dropTable->tableName().table);
    ASSERT_FALSE(dropTable->ifExists());
  }

  {
    auto statement = parseSql("DROP TABLE IF EXISTS u");
    ASSERT_TRUE(statement->isDropTable());

    const auto* dropTable = statement->as<DropTableStatement>();
    ASSERT_EQ("u", dropTable->tableName().table);
    ASSERT_TRUE(dropTable->ifExists());
  }
}

TEST_F(DdlParserTest, vectorIndex) {
  {
    auto statement = parseSql(
        "ALTER TABLE t ADD VECTOR INDEX i (embedding) KEY (id) "
        "WITH (distance_metric = 'cosine', num_clusters = 10)");
    ASSERT_TRUE(statement->isAddVectorIndex());

    const auto* add = statement->as<AddVectorIndexStatement>();
    ASSERT_EQ("t", add->tableName().table);
    ASSERT_FALSE(add->ifTableExists());
    ASSERT_FALSE(add->ifNotExists());
    const auto& index = add->index();
    ASSERT_EQ("i", index.name);
    ASSERT_EQ("embedding", index.column);
    ASSERT_THAT(index.key, testing::ElementsAre("id"));
    assertProperties(
        index.properties,
        {
            {"distance_metric", "cosine"},
            {"num_clusters", "10"},
        });
  }

  {
    auto statement = parseSql(
        "ALTER TABLE IF EXISTS t ADD VECTOR INDEX IF NOT EXISTS i (e)");
    const auto* add = statement->as<AddVectorIndexStatement>();
    ASSERT_TRUE(add->ifTableExists());
    ASSERT_TRUE(add->ifNotExists());
    ASSERT_TRUE(add->index().key.empty());
    ASSERT_TRUE(add->index().properties.empty());
  }

  {
    auto statement = parseSql("ALTER TABLE t DROP VECTOR INDEX i");
    ASSERT_TRUE(statement->isDropVectorIndex());

    const auto* drop = statement->as<DropVectorIndexStatement>();
    ASSERT_EQ("t", drop->tableName().table);
    ASSERT_EQ("i", drop->name());
    ASSERT_FALSE(drop->ifTableExists());
    ASSERT_FALSE(drop->ifExists());

    statement =
        parseSql("ALTER TABLE IF EXISTS t DROP VECTOR INDEX IF EXISTS i");
    drop = statement->as<DropVectorIndexStatement>();
    ASSERT_TRUE(drop->ifTableExists());
    ASSERT_TRUE(drop->ifExists());
  }

  // An index, its column and its key are named as the connector stores them:
  // lowercase.
  {
    auto statement = parseSql(
        "ALTER TABLE nation ADD VECTOR INDEX MyIndex (N_NAME) KEY (N_NATIONKEY)");
    const auto& index = statement->as<AddVectorIndexStatement>()->index();
    ASSERT_EQ("myindex", index.name);
    ASSERT_EQ("n_name", index.column);
    ASSERT_THAT(index.key, testing::ElementsAre("n_nationkey"));

    statement = parseSql("ALTER TABLE nation DROP VECTOR INDEX MyIndex");
    ASSERT_EQ("myindex", statement->as<DropVectorIndexStatement>()->name());
  }

  // CREATE TABLE declares indexes as elements.
  {
    auto statement = parseSql(
        "CREATE TABLE t (Id BIGINT, Embedding ARRAY(REAL), ds VARCHAR, "
        "VECTOR INDEX i (embedding) WITH (num_clusters = 10), "
        "VECTOR INDEX j (EMBEDDING) KEY (id, DS))");
    const auto& indexes =
        statement->as<CreateTableStatement>()->vectorIndexes();
    ASSERT_EQ(2, indexes.size());
    ASSERT_EQ("i", indexes[0].name);
    ASSERT_EQ("embedding", indexes[0].column);
    ASSERT_TRUE(indexes[0].key.empty());
    assertProperties(indexes[0].properties, {{"num_clusters", "10"}});
    ASSERT_EQ("j", indexes[1].name);
    ASSERT_EQ("embedding", indexes[1].column);
    ASSERT_THAT(indexes[1].key, testing::ElementsAre("id", "ds"));
  }
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "CREATE TABLE t (e ARRAY(REAL), VECTOR INDEX i (e), "
          "VECTOR INDEX I (e))"),
      "Duplicate vector index name: i");

  // 'vector' and 'index' remain usable as names.
  ASSERT_TRUE(parseSql("SELECT 1 AS vector, 2 AS index")->isSelect());
}

// A refresh of a vector index plans two writes: the codecs, then the local
// indexes, of the rows of its table that its condition selects.
TEST_F(DdlParserTest, refreshVectorIndex) {
  using facebook::axiom::connector::VectorIndexCodecPolicy;
  const auto addIndexedTable = [&](const std::string& table,
                                   const RowTypePtr& partitionColumns,
                                   VectorIndexCodecPolicy codecPolicy) {
    connector_->addPartitionedTable(
        table,
        ROW({{"id", BIGINT()}, {"embedding", ARRAY(REAL())}})
            ->unionWith(partitionColumns),
        partitionColumns->names());
    connector_->addVectorIndex(
        table,
        {.name = "i",
         .column = "embedding",
         .key = {"id"},
         .properties = {
             {"distance_metric", Variant("cosine")},
             {"index_type", Variant("flat")},
             {"num_clusters", Variant(int64_t{4})},
             {"dimension", Variant(int64_t{2})},
             {"codec_policy",
              Variant(
                  std::string(
                      facebook::axiom::connector::VectorIndexCodecPolicyName::
                          toName(codecPolicy)))},
         }});
  };
  addIndexedTable(
      "t", ROW("ds", VARCHAR()), VectorIndexCodecPolicy::kPerPartition);
  const auto expectRefreshWrite = [](const lp::LogicalPlanNodePtr& plan,
                                     std::string_view table,
                                     const std::vector<std::string>& columns) {
    const auto* write = plan->as<lp::TableWriteNode>();
    ASSERT_NE(write, nullptr);
    EXPECT_EQ(write->tableName().table, table);
    EXPECT_EQ(write->writeKind(), lp::WriteKind::kVectorIndexRefresh);
    EXPECT_EQ(write->columnNames(), columns);
  };

  // The index and table names match ignoring case.
  {
    auto statement =
        parseSql("REFRESH VECTOR INDEX I ON T WHERE ds = '2026-01-01'");
    ASSERT_TRUE(statement->isRefreshVectorIndex());
    const auto* refresh = statement->as<RefreshVectorIndexStatement>();
    EXPECT_EQ("i", refresh->index()->name);

    const auto& plans = refresh->plans();
    expectRefreshWrite(
        plans.trainPlan, "t__i__codecs", {"codec", "ds", "codec_id"});
    expectRefreshWrite(
        plans.buildPlan,
        "t__i__index",
        {"codec_id", "cluster_id", "group_id", "local_index", "ds"});

    const auto& tables = refresh->referencedTables();
    EXPECT_THAT(
        tables.inputTables,
        testing::UnorderedElementsAre(
            facebook::axiom::CatalogSchemaTableName{
                kConnectorId, {"default", "t"}},
            facebook::axiom::CatalogSchemaTableName{
                kConnectorId, {"default", "t__i__codecs"}}));
    EXPECT_EQ(
        tables.outputTable,
        (facebook::axiom::CatalogSchemaTableName{
            kConnectorId, {"default", "t"}}));
  }

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("REFRESH VECTOR INDEX j ON t WHERE ds = '2026-01-01'"),
      "Vector index not found: j of t");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("REFRESH VECTOR INDEX i ON no_such_table WHERE ds = 'x'"),
      "Table not found: no_such_table");

  // A refresh writes whole partitions, so its condition reads only partition
  // columns.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("REFRESH VECTOR INDEX i ON t WHERE ds = 'x' AND id > 5"),
      "REFRESH VECTOR INDEX supports only conditions on partition columns: id");

  addIndexedTable(
      "t_hourly",
      ROW({"ds", "hr"}, VARCHAR()),
      VectorIndexCodecPolicy::kPerPartition);
  {
    auto statement =
        parseSql("REFRESH VECTOR INDEX i ON t_hourly WHERE ds = 'x'");
    const auto& plans = statement->as<RefreshVectorIndexStatement>()->plans();
    expectRefreshWrite(
        plans.trainPlan,
        "t_hourly__i__codecs",
        {"codec", "ds", "hr", "codec_id"});
    expectRefreshWrite(
        plans.buildPlan,
        "t_hourly__i__index",
        {"codec_id", "cluster_id", "group_id", "local_index", "ds", "hr"});
  }

  addIndexedTable(
      "t_shared", ROW("ds", VARCHAR()), VectorIndexCodecPolicy::kShared);
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("REFRESH VECTOR INDEX i ON t_shared WHERE ds = 'x'"),
      "Refreshing a vector index with codec_policy 'shared' is not supported yet: i");

  addIndexedTable("t_global", ROW({}), VectorIndexCodecPolicy::kPerPartition);
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("REFRESH VECTOR INDEX i ON t_global WHERE id > 0"),
      "Refreshing a vector index of a table with no partition columns is not supported yet: i");
}

// Plans about K sampled rows of each partition as the centroids: each row's
// key as its cluster ID and its embedding as its centroid, under names other
// than the contract's, since REFRESH takes the result's columns by position.
// With a mistake, the result's columns have that mistake.
class SampleCentroids : public VectorIndexCodecTrainer {
 public:
  enum class Mistake {
    kNone,
    kMissingId,
    kBigintPartition,
    kIntegerIds,
    kDoubleCentroids,
  };

  explicit SampleCentroids(Mistake mistake) : mistake_{mistake} {}

  lp::PlanBuilder plan(const VectorIndexSample& sample) const override {
    auto rows = sample.makeSample(sample.properties.numClusters);
    const auto columns = rows.findOrAssignOutputNames();
    const auto numPartitionColumns = sample.partitionColumns->size();
    std::vector<lp::ExprApi> projections;
    projections.reserve(numPartitionColumns + 2);
    for (size_t i = 0; i < numPartitionColumns; ++i) {
      projections.push_back(columns[i].toCol().as(fmt::format("part{}", i)));
    }
    if (mistake_ == Mistake::kBigintPartition) {
      projections.front() =
          lp::Call("length", columns.front().toCol()).as("part0");
    }
    const auto key = columns[numPartitionColumns].toCol();
    const auto embedding = columns[numPartitionColumns + 1].toCol();
    if (mistake_ == Mistake::kIntegerIds) {
      projections.push_back(lp::Cast(INTEGER(), key).as("cluster"));
    } else if (mistake_ != Mistake::kMissingId) {
      projections.push_back(key.as("cluster"));
    }
    if (mistake_ == Mistake::kDoubleCentroids) {
      projections.push_back(lp::Cast(ARRAY(DOUBLE()), embedding).as("center"));
    } else {
      projections.push_back(embedding.as("center"));
    }
    return rows.project(projections);
  }

 private:
  const Mistake mistake_;
};

// The train plan of a refresh trains each partition's codec with
// vector_index_train, or, with a codec trainer, packs the centroids the trainer
// plans from its sample with vector_index_pack. A sample is the valid rows
// under a cutoff on the documented sample hash, set from each partition's row
// count, which the connector's metadata answers, and the number of rows asked
// for: 256 * K for vector_index_train; nothing numbers the rows. REFRESH
// checks the columns of the trainer's result while planning.
TEST_F(DdlParserTest, codecTrainer) {
  connector_->addPartitionedTable(
      "t",
      ROW({"id", "embedding", "ds"}, {BIGINT(), ARRAY(REAL()), VARCHAR()}),
      {"ds"});
  connector_->addVectorIndex(
      "t",
      {.name = "i",
       .column = "embedding",
       .key = {"id"},
       .properties = {
           {"distance_metric", Variant("cosine")},
           {"index_type", Variant("flat")},
           {"num_clusters", Variant(int64_t{4})},
           {"dimension", Variant(int64_t{2})},
       }});
  const auto trainPlan = [&]() {
    return parseSql("REFRESH VECTOR INDEX i ON t WHERE ds = 'x'")
        ->as<RefreshVectorIndexStatement>()
        ->plans()
        .trainPlan;
  };

  // The rows of the refreshed partition, with the columns named 'prefix' +
  // key, embedding and p0.
  const auto matchRows = [](const std::string& prefix) {
    return lp::test::LogicalPlanMatcherBuilder()
        .tableScan("t")
        .aliases({prefix + "id", prefix + "embedding", prefix + "ds"})
        .filter(fmt::format("{}ds = 'x'", prefix))
        .project(
            {fmt::format("{0}id AS {0}id", prefix),
             fmt::format("{0}embedding AS {0}embedding", prefix),
             fmt::format("{0}ds AS {0}ds", prefix)})
        .project(
            {fmt::format("{0}id AS {0}key", prefix),
             fmt::format("{0}embedding AS {0}embedding", prefix),
             fmt::format("{0}ds AS {0}p0", prefix)});
  };
  // The cutoff is -2^63 + n * 2^64 / row count, with 'numerator' n * 2^64 for
  // n rows: 256 * K for vector_index_train and K for the trainer, with K = 4.
  const auto matchSample = [&](std::string_view numerator) {
    return matchRows("")
        .filter(
            "key IS NOT NULL AND cardinality(embedding) = 2 AND "
            "none_match("
            "    embedding, x -> x IS NULL OR NOT is_finite(CAST(x AS DOUBLE))) "
            "AND l2_norm(embedding) > 0.0 AND p0 IS NOT NULL")
        .join(matchRows("s_")
                  .aggregate(
                      {"s_p0 AS s_p0"}, {"metadata_row_count() AS num_rows"})
                  .project({"s_p0 AS n_p0", "num_rows AS num_rows"})
                  .build())
        .project(
            {"key",
             "embedding",
             "p0",
             "n_p0",
             "num_rows",
             "from_big_endian_64(xxhash64(to_big_endian_64(key))) "
             "AS sample_hash"})
        .filter(
            fmt::format(
                "CAST(sample_hash AS DOUBLE) < "
                "{} / CAST(num_rows AS DOUBLE) + -9.223372036854776e18",
                numerator))
        .project(
            {"p0 AS p0",
             "key AS key",
             "embedding AS embedding",
             "sample_hash AS sample_hash",
             "num_rows AS num_rows"});
  };
  const auto matchTrainPlan = [&](lp::test::LogicalPlanMatcherBuilder codecs) {
    return matchRows("t_")
        .filter("t_p0 IS NOT NULL")
        .aggregate({"t_p0 AS t_p0"}, {})
        .join(codecs.project({"p0 AS t_p0", "codec"}).build())
        .tableWrite()
        .build();
  };

  auto plan = trainPlan();
  EXPECT_TRUE(
      matchTrainPlan(
          matchSample("1.888946593147858e22")
              .aggregate(
                  {"p0 AS p0"},
                  {R"(vector_index_train(embedding, key, 4, 'cosine', "any"()) AS codec)"}))
          ->match(plan))
      << plan->toString();

  vectorIndexCodecTrainer_ =
      std::make_shared<SampleCentroids>(SampleCentroids::Mistake::kNone);
  plan = trainPlan();
  EXPECT_TRUE(
      matchTrainPlan(
          matchSample("7.378697629483821e19")
              .project({"p0 AS part0", "key AS cluster", "embedding AS center"})
              .project(
                  {"part0 AS p0",
                   "cluster AS cluster_id",
                   "center AS centroid"})
              .aggregate(
                  {"p0 AS p0"},
                  {"vector_index_pack(cluster_id, centroid, 'cosine', 4, 2) "
                   "AS codec"}))
          ->match(plan))
      << plan->toString();

  // The partition columns with their types, then BIGINT cluster IDs and
  // ARRAY(REAL) centroids.
  vectorIndexCodecTrainer_ =
      std::make_shared<SampleCentroids>(SampleCentroids::Mistake::kMissingId);
  VELOX_ASSERT_THROW(
      trainPlan(),
      "Vector index codec trainer must return the partition columns, a cluster ID and a centroid");

  vectorIndexCodecTrainer_ = std::make_shared<SampleCentroids>(
      SampleCentroids::Mistake::kBigintPartition);
  VELOX_ASSERT_THROW(
      trainPlan(),
      "Vector index codec trainer changed a partition column's type");

  vectorIndexCodecTrainer_ =
      std::make_shared<SampleCentroids>(SampleCentroids::Mistake::kIntegerIds);
  VELOX_ASSERT_THROW(
      trainPlan(), "Vector index codec trainer must return BIGINT cluster IDs");

  vectorIndexCodecTrainer_ = std::make_shared<SampleCentroids>(
      SampleCentroids::Mistake::kDoubleCentroids);
  VELOX_ASSERT_THROW(
      trainPlan(),
      "Vector index codec trainer must return ARRAY(REAL) centroids");
}

TEST_F(DdlParserTest, view) {
  facebook::axiom::SchemaTableName viewName{
      std::string(kDefaultSchema), "view"};
  connector_->createView(
      viewName,
      ROW({"n_nationkey", "cnt"}, BIGINT()),
      "SELECT n_regionkey as regionkey, count(*) cnt FROM nation GROUP BY 1");

  SCOPE_EXIT {
    connector_->dropView(viewName);
  };

  auto matcher = matchScan()
                     .join(matchScan().aggregate().build())
                     .filter()
                     .project()
                     .output({"n_name", "n_regionkey", "cnt"});
  testSelect(
      "SELECT n_name, n_regionkey, cnt FROM nation n, view v "
      "WHERE n_nationkey = regionkey",
      matcher,
      {"view"});
}

TEST_F(DdlParserTest, createTableAndInsert) {
  auto parser = makeParser();

  // Parse CREATE TABLE and INSERT statements.
  const auto statements = parser.parseMultiple(
      "CREATE TABLE test_table AS SELECT n_nationkey, n_name FROM nation; "
      "INSERT INTO nation SELECT * FROM nation");

  // Verify both statements parsed correctly with expected write types.
  ASSERT_EQ(2, statements.size());
  ASSERT_TRUE(statements[0]->isCreateTableAsSelect());
  ASSERT_TRUE(statements[1]->isInsert());

  const auto* ctasWrite = statements[0]
                              ->as<CreateTableAsSelectStatement>()
                              ->plan()
                              ->as<lp::TableWriteNode>();
  ASSERT_EQ(lp::WriteKind::kCreate, ctasWrite->writeKind());

  const auto* insertWrite =
      statements[1]->as<InsertStatement>()->plan()->as<lp::TableWriteNode>();
  ASSERT_EQ(lp::WriteKind::kInsert, insertWrite->writeKind());
}

TEST_F(DdlParserTest, addColumn) {
  // Basic ALTER TABLE ADD COLUMN.
  {
    auto statement = parseSql("ALTER TABLE t ADD COLUMN c BIGINT");
    ASSERT_TRUE(statement->isAddColumn());

    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_EQ("t", add->tableName().table);
    ASSERT_EQ("c", add->column().name);
    ASSERT_EQ(*BIGINT(), *add->column().type);
    ASSERT_FALSE(add->ifTableExists());
    ASSERT_FALSE(add->ifNotExists());
  }

  // NOT NULL and a comment reach the statement.
  {
    auto statement =
        parseSql("ALTER TABLE t ADD COLUMN c BIGINT NOT NULL COMMENT 'x'");
    const auto& column = statement->as<AddColumnStatement>()->column();
    EXPECT_FALSE(column.nullable);
    EXPECT_EQ("x", column.comment);
  }

  // IF NOT EXISTS on the column.
  {
    auto statement =
        parseSql("ALTER TABLE t ADD COLUMN IF NOT EXISTS c VARCHAR");
    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_FALSE(add->ifTableExists());
    ASSERT_TRUE(add->ifNotExists());
  }

  // IF EXISTS on the table.
  {
    auto statement = parseSql("ALTER TABLE IF EXISTS t ADD COLUMN c DOUBLE");
    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_TRUE(add->ifTableExists());
    ASSERT_FALSE(add->ifNotExists());
  }

  // Both IF clauses.
  {
    auto statement =
        parseSql("ALTER TABLE IF EXISTS t ADD COLUMN IF NOT EXISTS c INTEGER");
    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_TRUE(add->ifTableExists());
    ASSERT_TRUE(add->ifNotExists());
  }

  // Complex column types.
  {
    auto statement = parseSql("ALTER TABLE t ADD COLUMN c ARRAY<INTEGER>");
    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_EQ(*ARRAY(INTEGER()), *add->column().type);
  }
  {
    auto statement =
        parseSql("ALTER TABLE t ADD COLUMN c MAP<VARCHAR, BIGINT>");
    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_EQ(*MAP(VARCHAR(), BIGINT()), *add->column().type);
  }
  {
    auto statement =
        parseSql("ALTER TABLE t ADD COLUMN c ROW(a INTEGER, b VARCHAR)");
    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_EQ(*ROW({"a", "b"}, {INTEGER(), VARCHAR()}), *add->column().type);
  }

  // Schema-qualified table name.
  {
    auto statement = parseSql("ALTER TABLE myschema.t ADD COLUMN c BIGINT");
    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_EQ("myschema", add->tableName().schema);
    ASSERT_EQ("t", add->tableName().table);
    ASSERT_EQ("test", add->connectorId());
  }

  // Catalog-, schema-, and table-qualified name.
  {
    auto statement = parseSql("ALTER TABLE cat.myschema.t ADD COLUMN c BIGINT");
    const auto* add = statement->as<AddColumnStatement>();
    ASSERT_EQ("myschema", add->tableName().schema);
    ASSERT_EQ("t", add->tableName().table);
    ASSERT_EQ(kOtherConnectorId, add->connectorId());
  }
}

} // namespace
} // namespace axiom::sql::presto::test
