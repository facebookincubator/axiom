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

#include <folly/ScopeGuard.h>
#include <gmock/gmock.h>
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/system/InformationSchema.h"
#include "axiom/connectors/system/SystemConnectorMetadata.h"
#include "axiom/sql/presto/PrestoSqlError.h"
#include "axiom/sql/presto/tests/ExpectPrestoSqlError.h"
#include "axiom/sql/presto/tests/PrestoParserTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/QueryCtx.h"

namespace axiom::sql::presto::test {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

namespace {

namespace connector = facebook::axiom::connector;
using lp::test::LogicalPlanMatcherBuilder;

class PrestoParserTest : public PrestoParserTestBase {
 protected:
  // information_schema names resolve to the system connector, so it must be
  // registered for them to parse.
  void SetUp() override {
    PrestoParserTestBase::SetUp();

    systemConnector_ = std::make_shared<connector::system::SystemConnector>(
        kSystemConnectorId,
        connector::ConnectorMetadataRegistry::global(),
        /*queryInfoProvider=*/nullptr,
        /*sessionPropertiesProvider=*/nullptr);
    connector::ConnectorMetadataRegistry::global().insert(
        kSystemConnectorId,
        std::make_shared<connector::system::SystemConnectorMetadata>(
            systemConnector_.get()));
  }

  void TearDown() override {
    connector::ConnectorMetadataRegistry::global().erase(kSystemConnectorId);
    systemConnector_.reset();

    PrestoParserTestBase::TearDown();
  }

  const std::string kSystemConnectorId{
      ParserOptions::kInformationSchemaConnectorIdDefault};

  std::shared_ptr<connector::system::SystemConnector> systemConnector_;
};

TEST_F(PrestoParserTest, unnest) {
  {
    auto matcher = matchValues().unnest().output();
    testSelect("SELECT * FROM unnest(array[1, 2, 3])", matcher);

    testSelect(
        "SELECT * FROM unnest(array[1, 2, 3], array[4, 5]) with ordinality",
        matcher);

    testSelect(
        "SELECT * FROM unnest(map(array[1, 2, 3], array[10, 20, 30]))",
        matcher);
  }

  testSelect(
      "SELECT * FROM unnest(array[1, 2, 3]) as t(x)",
      matchValues().unnest().project().output({"x"}));

  // Alias count must match total column count (including ordinality).
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      testSelect(
          "SELECT * FROM unnest(array[1, 2, 3], array[4, 5]) with ordinality as t(x, y)",
          matchValues().unnest().output()),
      "Column alias list size does not match");

  // CROSS JOIN UNNEST's column list must name every unnested column and the
  // ordinality column.
  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT * FROM (SELECT ARRAY[1] AS a) "
          "CROSS JOIN UNNEST(a) AS u(x, y)"),
      "Column alias list size does not match");

  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT * FROM (SELECT MAP(ARRAY[1], ARRAY[2]) AS m) "
          "CROSS JOIN UNNEST(m) AS u(k)"),
      "Column alias list size does not match");

  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT * FROM (SELECT ARRAY[1] AS a) "
          "CROSS JOIN UNNEST(a) WITH ORDINALITY AS u(x)"),
      "Column alias list size does not match");

  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT * FROM (SELECT MAP(ARRAY[1], ARRAY[2]) AS m, "
          "ARRAY[ROW(1, 2)] AS a) "
          "CROSS JOIN UNNEST(m, a) AS u(k)"),
      "Column alias list size does not match");

  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT * FROM (SELECT ARRAY[ROW(1, 2)] AS a) "
          "CROSS JOIN UNNEST(a) WITH ORDINALITY AS u(x)"),
      "Column alias list size does not match");

  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT * FROM (SELECT ARRAY[ROW(1, 2)] AS a) "
          "CROSS JOIN UNNEST(a) AS u(x, y)"),
      "Column alias list size does not match");
  testSelect(
      "SELECT * FROM (SELECT ARRAY[ROW(1, 2)] AS a) "
      "CROSS JOIN UNNEST(a) AS u(x)",
      matchValues().project().unnest().output({"a", "x"}));

  testSelect(
      "SELECT * FROM unnest(array[1, 2, 3], array[4, 5]) with ordinality as t(x, y, ord)",
      matchValues().unnest().project().output({"x", "y", "ord"}));

  // Ordinality column alias.
  testSelect(
      "SELECT ord FROM unnest(array[1, 2, 3]) with ordinality as t(x, ord)",
      matchValues().unnest().project().project().output({"ord"}));

  {
    auto matcher = matchScan().unnest().project().output();
    testSelect(
        "SELECT * FROM nation, unnest(array[n_nationkey, n_regionkey])",
        matcher);
  }

  {
    auto matcher = matchScan().unnest().project().output(
        {"n_nationkey", "n_name", "n_regionkey", "n_comment", "x"});

    testSelect(
        "SELECT * FROM nation, unnest(array[n_nationkey, n_regionkey]) as t(x)",
        matcher);

    testSelect(
        "SELECT * FROM (nation cross join unnest(array[1,2,3]) as t(x))",
        matcher);
  }

  // An aliased UNNEST in parentheses under a second alias unnests each row of
  // the left side, so its arguments read the left side's columns.
  testSelect(
      "SELECT n_nationkey, u.x FROM nation "
      "CROSS JOIN (unnest(array[n_nationkey, n_regionkey]) as t(x)) AS u",
      matchScan().unnest().project().output({"n_nationkey", "x"}));

  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT * FROM nation "
          "CROSS JOIN (unnest(array[n_nationkey]) as t(x)) AS u(a, b)"),
      "Column alias list size does not match the number of unnest output "
      "columns: u");

  // An inner column list must fit even when an outer one overrides it.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT * FROM nation "
          "CROSS JOIN (unnest(array[n_nationkey]) as t(x, y)) AS u(a)"),
      "Column alias list size does not match");

  // Cross join unnest with ordinality alias.
  testSelect(
      "SELECT * FROM nation cross join unnest(array[n_nationkey]) with ordinality as t(x, ord)",
      matchScan().unnest().project().output(
          {"n_nationkey", "n_name", "n_regionkey", "n_comment", "x", "ord"}));

  {
    auto matcher = matchValues().project().unnest().project().output();

    testSelect(
        "WITH a AS (SELECT array[1,2,3] as x) SELECT t.x + 1 FROM a, unnest(A.x) as T(X)",
        matcher);
  }

  // A relation alias with no column list still names the unnested relation, so
  // `alias.*` expands to the unnested column.
  {
    auto plan = parseSelect(
        "SELECT u.* FROM (VALUES (1, ARRAY[10, 20])) AS t(a, b) "
        "CROSS JOIN UNNEST(b) AS u");
    EXPECT_EQ(1, plan->outputType()->size());
  }
}

TEST_F(PrestoParserTest, tableFunction) {
  connector_->addTable("e", ROW({"src", "dst"}, BIGINT()));

  // Arguments bind by position or by name, and a constant argument folds. The
  // function reads its table twice.
  for (
      const auto* sql : {
          "SELECT * FROM TABLE(above_then_all(TABLE(SELECT src AS k FROM e), 5))",
          "SELECT * FROM TABLE(above_then_all("
          "  threshold => 2 + 3, input => TABLE(SELECT src AS k FROM e)))",
      }) {
    SCOPED_TRACE(sql);
    testSelect(
        sql,
        matchScan("e")
            .aliases({"s"})
            .project({"s AS k"})
            .project({"k"})
            .filter("k > 5")
            .unionAll(matchScan("e")
                          .aliases({"s"})
                          .project({"s AS k"})
                          .project({"k"})
                          .build())
            .output({"k"}));
  }

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT * FROM TABLE(f(x => 1))"),
      "Table function not found: f");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT * FROM TABLE(s.f(x => 1))"),
      "Qualified table function names are not supported yet");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT * FROM TABLE(row_sum(DESCRIPTOR(a)))"),
      "Descriptor arguments are not supported: row_sum");
}

TEST_F(PrestoParserTest, vectorSearch) {
  connector_->addTable(
      "v",
      ROW({{"id", BIGINT()}, {"embedding", ARRAY(REAL())}, {"ds", VARCHAR()}}));
  connector_->addTable(
      "t", ROW({{"a", ARRAY(REAL())}, {"b", ARRAY(REAL())}, {"id", BIGINT()}}));
  connector_->addTable("u", ROW({{"c", VARCHAR()}, {"e", ARRAY(REAL())}}));

  // A search of a table of queries compares the columns 'embeddings' names by
  // the metric. It returns the requested score, the queries' columns, and the
  // corpus's columns. index, num_probes and options become the search's
  // hints.
  testSelect(
      "SELECT * FROM TABLE(vector_search("
      "  queries => TABLE(u), "
      "  corpus => TABLE(SELECT * FROM v WHERE ds = 'x'), "
      "  embeddings => DESCRIPTOR(e, embedding), metric => 'cosine', "
      "  k => 2, score => DESCRIPTOR(score), "
      "  hints => MAP(ARRAY['index', 'num_probes', 'ivf.nprobe'], "
      "    ARRAY['v_index', '3', '4'])))",
      matchScan("u")
          .project()
          .vectorSearch(
              matchScan("v").filter("ds = 'x'").project().project().build(),
              [](const lp::LogicalPlanNodePtr& node) {
                const auto* search = node->as<lp::VectorSearchNode>();
                EXPECT_EQ(lp::JoinType::kInner, search->joinType());
                EXPECT_EQ(nullptr, search->condition());
                EXPECT_EQ("e", search->probeEmbedding());
                EXPECT_EQ("embedding", search->buildEmbedding());
                EXPECT_EQ(
                    common::vectorindex::VectorIndexMetric::kCosine,
                    search->metric());
                EXPECT_EQ(2, search->k());
                EXPECT_EQ("score", search->scoreName());
                EXPECT_THAT(
                    search->hints(),
                    testing::ElementsAre(
                        std::pair<std::string, std::string>{"index", "v_index"},
                        std::pair<std::string, std::string>{"num_probes", "3"},
                        std::pair<std::string, std::string>{
                            "ivf.nprobe", "4"}));
              })
          .project()
          .output({"score", "c", "e", "id", "embedding", "ds"}));

  // A search for one embedding, without hints or a score. 'embeddings' names
  // only the corpus's column.
  testSelect(
      "SELECT * FROM TABLE(vector_search("
      "  query => ARRAY[REAL '1', REAL '0'], corpus => TABLE(v), "
      "  embeddings => DESCRIPTOR(embedding), metric => 'cosine', k => 1))",
      matchValues()
          .project()
          .vectorSearch(
              matchScan("v").project().build(),
              [](const lp::LogicalPlanNodePtr& node) {
                const auto* search = node->as<lp::VectorSearchNode>();
                EXPECT_EQ(1, search->k());
                EXPECT_TRUE(search->hints().empty());
                EXPECT_EQ(std::nullopt, search->scoreName());
              })
          .project()
          .output({"embedding", "id", "embedding", "ds"}));

  // 'embeddings' picks the queries' column among several ARRAY(REAL) columns,
  // and 'score' names the score.
  testSelect(
      "SELECT * FROM TABLE(vector_search("
      "  queries => TABLE(SELECT a, b FROM t), corpus => TABLE(v), "
      "  embeddings => DESCRIPTOR(b, embedding), metric => 'cosine', k => 1, "
      "  score => DESCRIPTOR(similarity)))",
      matchScan("t")
          .project()
          .project()
          .vectorSearch(
              matchScan("v").project().build(),
              [](const lp::LogicalPlanNodePtr& node) {
                const auto* search = node->as<lp::VectorSearchNode>();
                EXPECT_EQ("b", search->probeEmbedding());
                EXPECT_EQ("embedding", search->buildEmbedding());
              })
          .project()
          .output({"similarity", "a", "b", "id", "embedding", "ds"}));

  // A column both sides have resolves qualified by the alias of its table
  // argument, or by its table's name, as in a join. The alias may rename the
  // columns. One name in 'embeddings' names a column both sides
  // have.
  const auto qualifiedSearch = [](std::string_view select,
                                  std::string_view score) {
    return fmt::format(
        "SELECT {} FROM TABLE(vector_search("
        "  queries => TABLE(SELECT a, b, id FROM t) AS q(embedding, id, score), "
        "  corpus => TABLE(v), embeddings => DESCRIPTOR(embedding), metric => 'cosine', "
        "  k => 1{}))",
        select,
        score);
  };
  testSelect(
      qualifiedSearch("q.id, v.id, q.score", ""),
      matchScan("t")
          .project()
          .project()
          .project()
          .vectorSearch(matchScan("v").project().build())
          .project()
          .project()
          .output(
              ROW({"id", "id", "score"}, {ARRAY(REAL()), BIGINT(), BIGINT()})));

  // A score named like a column of the queries makes the bare name ambiguous.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(qualifiedSearch("score", ", score => DESCRIPTOR(score)")),
      "Column is ambiguous: score");

  const auto search = [&](std::string_view arguments) {
    return parseSql(
        fmt::format("SELECT * FROM TABLE(vector_search({}))", arguments));
  };
  const std::string_view query =
      "query => ARRAY[REAL '1', REAL '0'], embeddings => DESCRIPTOR(embedding), "
      "metric => 'cosine'";

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(fmt::format("{}, TABLE(v), k => 1", query)),
      "vector_search arguments must be named");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(fmt::format("{}, corpus => TABLE(v), k => 1, x => 1", query)),
      "Unknown vector_search argument: x");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(fmt::format("{}, corpus => TABLE(v), k => 1, k => 2", query)),
      "Duplicate vector_search argument: k");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(fmt::format("{}, corpus => TABLE(v)", query)),
      "Missing vector_search argument: k");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(fmt::format("{}, corpus => TABLE(v), k => 0", query)),
      "vector_search argument must be a positive integer: k");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          fmt::format(
              "{}, corpus => TABLE(v), k => 1, hints => MAP(ARRAY['a'], ARRAY[1])",
              query)),
      "vector_search argument hints must be MAP(ARRAY[...], ARRAY[...]) of VARCHAR literals");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          fmt::format(
              "{}, corpus => TABLE(v), k => 1, "
              "hints => MAP(ARRAY['a', 'b'], ARRAY['1'])",
              query)),
      "vector_search argument hints must have one value per name");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          fmt::format(
              "{}, corpus => TABLE(v), k => 1, "
              "hints => MAP(ARRAY['num_probes'], ARRAY['0'])",
              query)),
      "vector_search hint num_probes must be a positive integer: 0");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search("corpus => TABLE(v), k => 1"),
      "vector_search takes one of queries and query");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          fmt::format(
              "{}, queries => TABLE(t), corpus => TABLE(v), k => 1", query)),
      "vector_search takes one of queries and query");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "query => ARRAY[REAL '1', REAL '0'], corpus => TABLE(v), "
          "metric => 'cosine', k => 1"),
      "Missing vector_search argument: embeddings");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "query => ARRAY[REAL '1', REAL '0'], corpus => TABLE(v), "
          "embeddings => DESCRIPTOR(embedding), k => 1"),
      "Missing vector_search argument: metric");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "queries => TABLE(t), corpus => TABLE(v), embeddings => DESCRIPTOR(a, b, c), "
          "metric => 'cosine', k => 1"),
      "vector_search argument embeddings must be DESCRIPTOR(column) or DESCRIPTOR(query column, corpus column)");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "query => ARRAY[REAL '1', REAL '0'], corpus => TABLE(v), "
          "embeddings => DESCRIPTOR(a, embedding), metric => 'cosine', k => 1"),
      "vector_search argument embeddings must be DESCRIPTOR(column) with query");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "query => ARRAY[REAL '1', REAL '0'], corpus => TABLE(v), "
          "embeddings => DESCRIPTOR(embedding), metric => 1, k => 1"),
      "vector_search argument metric must be a VARCHAR literal");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "query => ARRAY[REAL '1', REAL '0'], corpus => TABLE(v), "
          "embeddings => DESCRIPTOR(embedding), metric => 'l2', k => 1"),
      "Unknown vector_search metric: l2");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(fmt::format("{}, corpus => 1, k => 1", query)),
      "vector_search argument must be a table: corpus");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "query => 1, corpus => TABLE(v), embeddings => DESCRIPTOR(embedding), "
          "metric => 'cosine', k => 1"),
      "vector_search argument query must be ARRAY(REAL)");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "queries => TABLE(t), corpus => TABLE(v), embeddings => DESCRIPTOR(x, embedding), "
          "metric => 'cosine', k => 1"),
      "vector_search column not found: queries.x");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "queries => TABLE(t), corpus => TABLE(v), embeddings => DESCRIPTOR(id, embedding), "
          "metric => 'cosine', k => 1"),
      "vector_search column must be ARRAY(REAL): queries.id");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "query => ARRAY[REAL '1', REAL '0'], corpus => TABLE(v), "
          "embeddings => DESCRIPTOR(x), metric => 'cosine', k => 1"),
      "vector_search column not found: corpus.x");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "query => ARRAY[REAL '1', REAL '0'], corpus => TABLE(v), "
          "embeddings => DESCRIPTOR(id), metric => 'cosine', k => 1"),
      "vector_search column must be ARRAY(REAL): corpus.id");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          "queries => TABLE(SELECT a, id FROM t) AS q(embedding), "
          "corpus => TABLE(v), embeddings => DESCRIPTOR(embedding), "
          "metric => 'cosine', k => 1"),
      "Column alias list size does not match the number of output columns");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      search(
          fmt::format(
              "{}, corpus => TABLE(v), k => 1, score => DESCRIPTOR(a, b)",
              query)),
      "vector_search argument must be DESCRIPTOR(column): score");
}

TEST_F(PrestoParserTest, lateralJoin) {
  // CROSS JOIN LATERAL over a body with no FROM (the body references the left
  // side) builds a LateralJoinNode whose right side is the body.
  testSelect(
      "SELECT n_nationkey, d FROM nation "
      "CROSS JOIN LATERAL (SELECT n_nationkey + 1 AS d) AS x",
      matchScan("nation")
          .lateralJoin(matchValues().project().build())
          .project()
          .output());

  // A correlated column may retain the same visible name as the left input.
  testSelect(
      "SELECT * FROM (VALUES (1)) t(x) "
      "CROSS JOIN LATERAL (SELECT x) u",
      matchValues()
          .project()
          .lateralJoin(matchValues().project().build())
          .output({"x", "x"}));

  // A LATERAL body with a FROM clause is a multi-row correlated relation.
  testSelect(
      "SELECT nation.n_nationkey, n FROM nation "
      "CROSS JOIN LATERAL ("
      "  SELECT n2.n_name AS n FROM nation n2 "
      "  WHERE n2.n_nationkey = nation.n_regionkey) AS x",
      matchScan("nation")
          .lateralJoin(matchScan("nation").filter().project().build())
          .project()
          .output());

  // LEFT JOIN LATERAL with an ON condition.
  testSelect(
      "SELECT nation.n_nationkey, n FROM nation "
      "LEFT JOIN LATERAL ("
      "  SELECT n2.n_name AS n FROM nation n2 "
      "  WHERE n2.n_nationkey = nation.n_regionkey) AS x ON true",
      matchScan("nation")
          .lateralJoin(matchScan("nation").filter().project().build())
          .project()
          .output());

  // RIGHT and FULL JOIN LATERAL are rejected: the right side is not preserved,
  // so it cannot depend on the left.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT n_nationkey FROM nation "
          "RIGHT JOIN LATERAL (SELECT n_nationkey AS d) AS x ON true"),
      "LATERAL is only supported with CROSS, INNER, or LEFT JOIN");

  // A LATERAL in parentheses under a second alias is still LATERAL.
  testSelect(
      "SELECT n_nationkey, d FROM nation "
      "CROSS JOIN (LATERAL (SELECT n_nationkey + 1 AS d) AS x) AS y",
      matchScan("nation")
          .lateralJoin(matchValues().project().build())
          .project()
          .output());

  // Without LATERAL, the right side cannot read the left side's columns.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT n_nationkey, d FROM nation "
          "CROSS JOIN (SELECT n_nationkey + 1 AS d) AS x"),
      "Cannot resolve column");
}

TEST_F(PrestoParserTest, qualifiedColumnAccess) {
  {
    connector_->addTable("t", ROW({"x"}, {INTEGER()}));

    // Qualified and unqualified column access.
    testSelect("SELECT t.x FROM t", matchScan().project().output({"x"}));
    testSelect("SELECT x FROM t", matchScan().project().output({"x"}));

    // Case insensitive column and table alias; output preserves the
    // user-written case.
    testSelect("SELECT t.X FROM t", matchScan().project().output({"X"}));
    testSelect("SELECT T.X FROM t", matchScan().project().output({"X"}));
  }

  // Table alias takes priority over struct column name. Table 'u' has a
  // column 'x' (INTEGER) and a struct column 't' with fields 'x' (VARCHAR)
  // and 'y' (DOUBLE). When aliased as 't':
  //   - 't' resolves to the struct column (ROW).
  //   - 't.x' resolves to the table-qualified column (INTEGER), not the
  //     struct field (VARCHAR), because the table alias takes priority.
  //   - 't.y' resolves to the struct field (DOUBLE), because 'u' has no
  //     column 'y' and the fallback to struct dereference kicks in.
  {
    connector_->addTable(
        "u",
        ROW({"t", "x"}, {ROW({"x", "y"}, {VARCHAR(), DOUBLE()}), INTEGER()}));
    auto matcher =
        matchScan()
            .project([&](const auto& node) {
              const auto& outputType = node->outputType();
              EXPECT_EQ(outputType->childAt(0)->kind(), TypeKind::ROW);
              EXPECT_EQ(outputType->childAt(1)->kind(), TypeKind::INTEGER);
              EXPECT_EQ(outputType->childAt(2)->kind(), TypeKind::DOUBLE);
            })
            .output({"t", "x", "y"});
    testSelect("SELECT t, t.x, t.y FROM u AS t", matcher);

    // Struct field 'x' is shadowed by the table-qualified column. Legacy
    // positional access also fails because the struct has named fields.
    VELOX_ASSERT_THROW(
        parseSql("SELECT t.field0 FROM u AS t"),
        "Cannot access named field using legacy field name");
  }
}

TEST_F(PrestoParserTest, schemaQualifiedColumnAccess) {
  // A column reference may carry any suffix of the relation's qualified name.
  auto matcher = matchScan().project().output({"n_name"});
  testSelect("SELECT default.nation.n_name FROM nation", matcher);
  testSelect("SELECT test.default.nation.n_name FROM nation", matcher);
  testSelect("SELECT default.nation.n_name FROM default.nation", matcher);

  // A qualifier that names no relation in scope resolves nothing.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT bogus.nation.n_name FROM nation"),
      "Cannot resolve column");

  // An alias replaces the relation's name, so the schema no longer qualifies
  // it.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT default.nation.n_name FROM nation AS n"),
      "Cannot resolve column");

  // A CTE name is query-local, so no schema qualifies it.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("WITH c AS (SELECT 1 AS a) SELECT default.c.a FROM c"),
      "Cannot resolve column");

  // Set-operation branches are independent scopes, so a relation used in more
  // than one of them still answers to its schema-qualified name.
  testSelect(
      "SELECT default.nation.n_name FROM nation "
      "UNION ALL "
      "SELECT default.nation.n_name FROM nation",
      matchScan()
          .project()
          .unionAll(matchScan().project().build())
          .output({"n_name"}));

  // A view's name qualifies its columns the same way a table's does.
  connector_->createView(
      facebook::axiom::SchemaTableName{"default", "nation_view"},
      ROW("n_name", VARCHAR()),
      "SELECT n_name FROM nation");
  testSelect(
      "SELECT default.nation_view.n_name FROM nation_view",
      matchScan().project().project().output({"n_name"}),
      {"nation_view"});
}

TEST_F(PrestoParserTest, tableShorthand) {
  // `TABLE t` is shorthand for `SELECT * FROM t`.
  auto matcher = matchScan().project().output(
      {"n_nationkey", "n_name", "n_regionkey", "n_comment"});
  testSelect("TABLE nation", matcher);
  testSelect("(TABLE nation)", matcher);
  testSelect("SELECT * FROM (TABLE nation)", matcher);
}

TEST_F(PrestoParserTest, selectStar) {
  {
    auto matcher = matchScan().project().output(
        {"n_nationkey", "n_name", "n_regionkey", "n_comment"});
    testSelect("SELECT * FROM nation", matcher);
    testSelect("(SELECT * FROM nation)", matcher);
  }

  {
    // SELECT *, * duplicates column names via OutputNode.
    auto matcher = matchScan().project().output(
        {"n_nationkey",
         "n_name",
         "n_regionkey",
         "n_comment",
         "n_nationkey",
         "n_name",
         "n_regionkey",
         "n_comment"});
    testSelect("SELECT *, * FROM nation", matcher);

    // These produce Project → Output (Output renames disambiguated columns
    // back to original names).
    testSelect(
        "SELECT *, n_nationkey FROM nation",
        matchScan().project().output(
            {"n_nationkey",
             "n_name",
             "n_regionkey",
             "n_comment",
             "n_nationkey"}));

    // These produce just Project (output names already match).
    testSelect(
        "SELECT nation.* FROM nation",
        matchScan().project().output(
            {"n_nationkey", "n_name", "n_regionkey", "n_comment"}));
    testSelect(
        "SELECT nation.*, n_nationkey + 1 FROM nation",
        matchScan().project().output());
  }

  {
    auto matcher =
        matchScan().join(matchScan().build()).filter().project().output();
    testSelect(
        "SELECT nation.*, r_regionkey + 1 FROM nation, region WHERE n_regionkey = r_regionkey",
        matcher);
  }

  VELOX_ASSERT_THROW(parseSql("SELECT r.* FROM region"), "Alias not found: r");
  VELOX_ASSERT_THROW(parseSql("SELECT r.*"), "Alias not found: r");

  // A query without FROM has no columns for * to expand to.
  for (const auto* sql :
       {"SELECT *",
        "SELECT 1, *",
        "SELECT count(*), *",
        "SELECT * FROM (VALUES (1)) t(a) CROSS JOIN LATERAL (SELECT *) u"}) {
    SCOPED_TRACE(sql);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(sql), "SELECT * not allowed in queries without FROM clause");
  }
}

// Tests for star expansion with duplicate column names from joins.
TEST_F(PrestoParserTest, selectStarDuplicateColumns) {
  auto matchJoin = [&]() {
    return matchScan("nation")
        .join(
            matchScan("nation").build(),
            {
                "a_nk",
                "a_name",
                "a_rk",
                "a_comment",
                "a_row_id",
                "b_nk",
                "b_name",
                "b_rk",
                "b_comment",
                "b_row_id",
            })
        .filter("a_nk = b_nk")
        .project();
  };

  // SELECT *, expr with self-join.
  testSelect(
      "SELECT *, 1 FROM nation a, nation b "
      "WHERE a.n_nationkey = b.n_nationkey",
      matchJoin().output());

  // Star expansion preserves duplicate names from unaliased relations.
  testSelect(
      "SELECT *, 3 AS extra FROM (SELECT 1 AS x) "
      "JOIN (SELECT 2 AS x) ON TRUE",
      matchValues()
          .project()
          .join(matchValues().project().build())
          .project()
          .output({"x", "x", "extra"}));

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT x FROM (SELECT *, 3 AS extra FROM (SELECT 1 AS x) "
          "JOIN (SELECT 2 AS x) ON TRUE)"),
      "Column is ambiguous: x");

  testSelect(
      "SELECT * EXCLUDE (x), 3 AS extra FROM (SELECT 1 AS x, 4 AS y) "
      "JOIN (SELECT 2 AS x) ON TRUE",
      matchValues()
          .project()
          .join(matchValues().project().build())
          .project()
          .output({"y", "extra"}));

  // Qualified star with additional columns.
  testSelect(
      "SELECT a.*, b.n_nationkey FROM nation a, nation b "
      "WHERE a.n_nationkey = b.n_nationkey",
      matchJoin().output());

  // Star expansion includes anonymous columns from subqueries.
  {
    auto plan = parseSelect(
        "SELECT *, 1 FROM (SELECT n_nationkey, n_nationkey + 1 FROM nation)");
    EXPECT_EQ(3, plan->outputType()->size());
  }

  // Nested window function with duplicate column names.
  testSelect(
      "SELECT *, sum(a.n_nationkey) OVER () + 1 FROM nation a, nation b "
      "WHERE a.n_nationkey = b.n_nationkey",
      matchJoin().project().output());

  // ORDER BY ordinal with duplicate column names.
  testSelect(
      "SELECT *, 1 FROM nation a, nation b "
      "WHERE a.n_nationkey = b.n_nationkey ORDER BY 1",
      matchJoin().sort().output());
}

TEST_F(PrestoParserTest, hiddenColumns) {
  connector_->addTable(
      "t", ROW({"a", "b"}, INTEGER()), ROW({"$c", "$d"}, VARCHAR()));

  {
    // SELECT * filters out hidden columns.
    auto matcher = matchScan().project().output({"a", "b"});
    testSelect("SELECT * FROM t", matcher);
  }
  {
    // Hidden columns can be explicitly referenced.
    testSelect(
        R"(SELECT "$c", * FROM t)",
        matchScan().project().output({"$c", "a", "b"}));
    testSelect(
        R"(SELECT a, "$c" FROM t)", matchScan().project().output({"a", "$c"}));
  }

  {
    // Duplicate columns from * produce correct output names.
    auto matcher = matchScan().project().output({"a", "b", "a"});
    testSelect("SELECT *, a FROM t", matcher);
  }

  {
    auto matcher = matchScan().project().output({"a", "b", "a", "b"});
    testSelect("SELECT *, * FROM t", matcher);
  }
}

TEST_F(PrestoParserTest, mixedCaseColumnNames) {
  // Output schema preserves the user-written case of column references.
  testSelect(
      "SELECT N_NAME, n_ReGiOnKeY FROM nation",
      matchScan().project().output({"N_NAME", "n_ReGiOnKeY"}));

  auto matcher = matchScan().project().output({"n_name"});
  testSelect("SELECT nation.n_name FROM nation", matcher);
  testSelect("SELECT NATION.n_name FROM nation", matcher);
  testSelect("SELECT \"NATION\".n_name FROM nation", matcher);
}

TEST_F(PrestoParserTest, numericSuffixColumnAlias) {
  // A column alias that is entirely an underscore-plus-digits suffix (e.g.
  // "_5") is preserved in the output.
  testSelect("SELECT 1 AS \"_5\"", matchValues().project().output({"_5"}));
}

TEST_F(PrestoParserTest, withBasic) {
  {
    auto matcher = matchValues().project().output({"x"});
    testSelect("WITH a as (SELECT 1 as x) SELECT * FROM a", matcher);
    testSelect("WITH a as (SELECT 1 as x) SELECT * FROM A", matcher);
    testSelect("WITH A as (SELECT 1 as x) SELECT * FROM a", matcher);
  }

  {
    auto matcher = matchValues().project().project().output({"x"});
    testSelect("WITH a as (SELECT 1 as x) SELECT A.x FROM a", matcher);
  }
}

TEST_F(PrestoParserTest, subqueryDepthCapped) {
  // Chained CTEs have a shallow AST but recurse once per level in planning.
  static constexpr auto kChainedCtes =
      "WITH a AS (SELECT 1 AS x), "
      "b AS (SELECT 2 FROM a), "
      "c AS (SELECT 3 FROM b) "
      "SELECT 4 AS r FROM c";

  testSelect(
      kChainedCtes,
      matchValues().project().project().project().project().output({"r"}));

  // The same query is rejected once the cap drops below the chain length.
  auto parseWithDepth = [&](std::string_view sql, uint32_t maxSubqueryDepth) {
    ParserOptions options;
    options.maxSubqueryDepth = maxSubqueryDepth;
    PrestoParser parser(
        kConnectorId, "default", makeParserSession(std::move(options)));
    return parser.parse(sql);
  };
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseWithDepth(kChainedCtes, 2),
      "Subquery exceeds maximum nesting depth");

  // The cap also covers nested derived tables, not just CTE chains.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseWithDepth(
          "SELECT * FROM (SELECT * FROM (SELECT * FROM (SELECT 1 AS x)))", 2),
      "Subquery exceeds maximum nesting depth");
}

TEST_F(PrestoParserTest, leafNodeCountCapped) {
  static constexpr auto kError =
      "Number of leaf nodes in logical plan exceeds threshold set in "
      "max_leaf_nodes";

  connector_->createView(
      facebook::axiom::SchemaTableName{"default", "w"},
      ROW("a", BIGINT()),
      "SELECT n_nationkey AS a FROM nation");

  // Each table scan and VALUES clause counts, and a CTE or view body counts
  // again at each reference: the scan in t is planned four times.
  const std::vector<std::pair<std::string_view, uint32_t>> queries = {
      {"WITH t AS (SELECT n_nationkey AS a FROM nation), "
       "u AS (SELECT a FROM t UNION ALL SELECT a FROM t), "
       "v AS (SELECT a FROM u UNION ALL SELECT a FROM u) "
       "SELECT a FROM v",
       4},
      {"SELECT a FROM w UNION ALL SELECT a FROM w", 2},
      {"SELECT * FROM nation, region, (VALUES 1) AS t(a)", 3},
  };
  for (const auto& [sql, numLeafNodes] : queries) {
    SCOPED_TRACE(sql);
    parserOptions_.maxLeafNodes = numLeafNodes;
    EXPECT_NO_THROW(parseSql(sql));

    parserOptions_.maxLeafNodes = numLeafNodes - 1;
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(parseSql(sql), kError);
  }

  // The error points at the first leaf past the limit.
  parserOptions_.maxLeafNodes = 2;
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT * FROM nation, region, (VALUES 1) AS t(a)"),
      fmt::format("Semantic error at 0:31: {}", kError));

  // Subqueries without a table, and a SELECT without FROM, add none.
  parserOptions_.maxLeafNodes = 0;
  EXPECT_NO_THROW(parseSql("SELECT (SELECT 1), (SELECT 2)"));
}

TEST_F(PrestoParserTest, parseDepthCapped) {
  // Deeply nested parentheses recurse the parser before any AST exists.
  const std::string sql =
      "SELECT " + std::string(50, '(') + "1" + std::string(50, ')') + " AS x";

  testSelect(sql, matchValues().project().output({"x"}));

  ParserOptions options;
  options.maxExpressionDepth = 100;
  auto parseWithLimit = [&](std::string_view query) {
    PrestoParser parser(kConnectorId, "default", makeParserSession(options));
    return parser.parse(query);
  };

  // Brackets nested past the parser's limit fail at the first one past it,
  // before parsing, so they need not form valid SQL. ( and [ count together.
  const std::string prefix{"SELECT "};
  const uint32_t limit{options.maxExpressionDepth};
  for (const std::string_view opens : {"(", "[", "(["}) {
    SCOPED_TRACE(opens);
    std::string nested{prefix};
    for (uint32_t i = 0; i <= limit; ++i) {
      nested.push_back(opens[i % opens.size()]);
    }
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseWithLimit(nested),
        fmt::format(
            "at 0:{}: Expression exceeds maximum nesting depth",
            prefix.size() + limit));
  }

  // A closing bracket with nothing open does not lower the count.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseWithLimit(prefix + ")" + std::string(limit + 1, '(')),
      fmt::format(
          "at 0:{}: Expression exceeds maximum nesting depth",
          prefix.size() + 1 + limit));

  // Brackets that close before the next one opens do not add up.
  std::string sequential{prefix};
  for (uint32_t i = 0; i < limit; ++i) {
    sequential.append("(ARRAY[1])[1], ");
  }
  sequential.append("1");
  EXPECT_NO_THROW(parseWithLimit(sequential));

  // NOT nests grammar rules without brackets.
  std::string nots{prefix};
  for (uint32_t i = 0; i < limit; ++i) {
    nots.append("NOT ");
  }
  nots.append("true");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseWithLimit(nots), "Expression exceeds maximum nesting depth");
}

TEST_F(PrestoParserTest, withShadowingCte) {
  // Inner CTE shadows outer CTE with the same name. The inner CTE uses a table
  // scan (producing a Scan node) while the outer uses VALUES. Without proper
  // shadowing, the subquery would resolve to the outer CTE and produce a Values
  // node instead.
  auto matcher = matchScan().project().output({"n_nationkey"});
  testSelect(
      "WITH t AS (SELECT 1 AS x) "
      "SELECT * FROM (WITH t AS (SELECT n_nationkey FROM nation) SELECT * FROM t) sub",
      matcher);
}

TEST_F(PrestoParserTest, withNestedSameNameResolvesToOuter) {
  // A non-recursive CTE is not in scope within its own body, so a nested
  // same-name WITH resolves to the enclosing binding. The shadowing CTEs differ
  // in arity and names, so a wrong binding fails to resolve: the inner body
  // needs the outer t(a), the main query needs the inner t(b, c).
  testSelect(
      "WITH t(a) AS (SELECT 1) "
      "SELECT * FROM ("
      "  WITH t(b, c) AS (SELECT a, a + 1 FROM t) "
      "  SELECT b + c AS r FROM t) sub",
      matchValues()
          .project()
          .project()
          .project({"a", "a + 1"})
          .project()
          .project({"b + c"})
          .output({"r"}));

  // Same rule across nesting levels: each inner body binds to the next
  // enclosing CTE (inner reads mid's b, mid reads outer's a).
  testSelect(
      "WITH t(a) AS (SELECT 1) "
      "SELECT * FROM ("
      "  WITH t(b) AS (SELECT a FROM t) "
      "  SELECT * FROM (WITH t(c) AS (SELECT b FROM t) "
      "    SELECT c AS r FROM t) s2) s1",
      matchValues()
          .project()
          .project()
          .project({"a"})
          .project()
          .project({"b"})
          .project()
          .project()
          .output({"r"}));
}

TEST_F(PrestoParserTest, withSelfReferenceFails) {
  // No enclosing CTE and no base table of that name, so the self-reference
  // resolves to nothing and must error.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT * FROM (WITH t AS (SELECT * FROM t) SELECT * FROM t) sub"),
      "Table not found: t");
}

TEST_F(PrestoParserTest, withNoLeaking) {
  // CTE defined inside a subquery is not visible outside.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT * FROM (WITH t AS (SELECT 1 AS x) SELECT * FROM t) sub "
          "CROSS JOIN t"),
      "Table not found: t");
}

TEST_F(PrestoParserTest, withBodyResolvesInDefiningScope) {
  // A CTE body names only what its own FROM and the WITH's scope offer. The
  // referencing query reads a table 'u', which must not answer the qualifier
  // 'u' inside the body: there 'u' is the struct column of 's', so 's.u.k' is
  // a field access.
  connector_->addTable("s", ROW("u", ROW("k", BIGINT())));
  connector_->addTable("u", ROW({"k", "b"}, {BIGINT(), VARCHAR()}));

  testSelect(
      "WITH c AS (SELECT s.u.k AS k FROM s) "
      "SELECT u.b FROM u LEFT JOIN c ON u.k = c.k",
      matchScan()
          .join(matchScan().project({"u.k"}).build())
          .project({"b"})
          .output({"b"}));

  // Neither a relation nor a column of the body's own FROM answers 'u', even
  // though the referencing query reads a table by that name.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "WITH c AS (SELECT u.b AS b FROM nation) "
          "SELECT u.b FROM u LEFT JOIN c ON u.k = 1"),
      "Cannot resolve column: u");

  // A schema-qualified name reaches the tables in scope, which are the body's
  // own. 'default.u' names the referencing query's table, so it resolves
  // nothing here even though the body has a column 'u'.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "WITH c AS (SELECT default.u.k AS k FROM s) "
          "SELECT u.b FROM u LEFT JOIN c ON u.k = c.k"),
      "Cannot resolve column");

  // The query that reads a CTE resolves its other names in its own scope: a
  // subquery reading 'c' still correlates to the enclosing query.
  testSelect(
      "WITH c AS (SELECT k FROM u) "
      "SELECT (SELECT max(c.k) FROM c WHERE c.k = s.u.k) FROM s",
      matchScan("s").project().output());
}

TEST_F(PrestoParserTest, withShadowingBaseTable) {
  // CTE with the same name as a base table it references. The inner reference
  // to 'nation' inside the CTE body must resolve to the base table, not recurse
  // into the CTE itself.
  auto matcher = matchScan().project().output({"n_nationkey"});
  testSelect(
      "WITH nation AS (SELECT n_nationkey FROM nation) "
      "SELECT * FROM nation",
      matcher);
}

TEST_F(PrestoParserTest, qualifiedTableNotShadowedByCte) {
  // A qualified table reference is a base table even when its last component
  // matches a CTE name; the CTE must not shadow it. Covers both the
  // catalog.schema.table and schema.table forms.
  auto matcher = matchScan().project().output({"n_name"});
  testSelect(
      "WITH nation AS (SELECT 1 AS x) "
      "SELECT n.n_name FROM test.default.nation n",
      matcher);

  testSelect(
      "WITH nation AS (SELECT 1 AS x) "
      "SELECT n.n_name FROM default.nation n",
      matcher);
}

TEST_F(PrestoParserTest, withMultipleCtes) {
  // Later CTE references earlier CTE.
  testSelect(
      "WITH a AS (SELECT n_nationkey, n_name FROM nation), "
      "     b AS (SELECT * FROM a) "
      "SELECT * FROM b",
      matchScan().project().output({"n_nationkey", "n_name"}));

  // An earlier CTE does not see a later one, so 'nation' is the base table.
  testSelect(
      "WITH a AS (SELECT n_name FROM nation), "
      "     nation AS (SELECT 1 AS k) "
      "SELECT * FROM a",
      matchScan().project().output({"n_name"}));
}

TEST_F(PrestoParserTest, withColumnAliases) {
  auto matcher = matchValues().project().project().output({"a", "b"});
  testSelect("WITH t(a, b) AS (VALUES (1, 'x')) SELECT a, b FROM t", matcher);

  // Mismatched alias-list size is rejected.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("WITH t(a, b) AS (VALUES (1)) SELECT * FROM t"),
      "Column alias list size does not match the number of output columns");
}

TEST_F(PrestoParserTest, withDuplicateNamesRejected) {
  // A name may appear at most once within a single WITH list.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "WITH a AS (SELECT 1 AS x), a AS (SELECT 2 AS y) SELECT * FROM a"),
      "WITH query name specified more than once: a");

  // Case-insensitive: 'A' and 'a' collide.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "WITH a AS (SELECT 1 AS x), A AS (SELECT 2 AS y) SELECT * FROM a"),
      "WITH query name specified more than once: a");

  // A nested WITH reusing an enclosing name is allowed (shadowing, not a
  // duplicate within one list).
  testSelect(
      "WITH a AS (SELECT 1 AS x) "
      "SELECT * FROM (WITH a AS (SELECT 2 AS y) SELECT * FROM a) sub",
      matchValues().project().output({"y"}));
}

TEST_F(PrestoParserTest, withReferencedMultipleTimes) {
  // Same CTE referenced twice in a JOIN.
  auto matcher = matchScan()
                     .project()
                     .join(matchScan().project().build())
                     .project()
                     .output({"n_nationkey"});
  testSelect(
      "WITH a AS (SELECT n_nationkey FROM nation) "
      "SELECT x.n_nationkey FROM a x JOIN a y ON x.n_nationkey = y.n_nationkey",
      matcher);
}

TEST_F(PrestoParserTest, join) {
  {
    auto matcher = matchScan()
                       .join(matchScan().build())
                       .project()
                       .output(
                           {"n_nationkey",
                            "n_name",
                            "n_regionkey",
                            "n_comment",
                            "r_regionkey",
                            "r_name",
                            "r_comment"});

    testSelect("SELECT * FROM nation, region", matcher);

    testSelect(
        "SELECT * FROM nation LEFT JOIN region ON n_regionkey = r_regionkey",
        matcher);

    testSelect(
        "SELECT * FROM nation RIGHT JOIN region ON nation.n_regionkey = region.r_regionkey",
        matcher);

    testSelect(
        "SELECT * FROM nation n LEFT JOIN region r ON n.n_regionkey = r.r_regionkey",
        matcher);

    testSelect(
        "SELECT * FROM nation FULL OUTER JOIN region ON n_regionkey = r_regionkey",
        matcher);
  }

  {
    connector_->addTable("t1", ROW({"id", "a"}, {INTEGER(), VARCHAR()}));
    connector_->addTable("t2", ROW({"id", "b"}, {INTEGER(), VARCHAR()}));
    connector_->addTable(
        "t3", ROW({"x", "y", "z"}, {INTEGER(), INTEGER(), VARCHAR()}));

    // Unqualified reference to a column on both sides is ambiguous.
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql("SELECT * FROM t1 JOIN t2 ON id = id"),
        "Column is ambiguous: id");

    // Also when an enclosing query has a column of that name.
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(
            "SELECT (SELECT id FROM t1 JOIN t2 ON t1.id = t2.id) "
            "FROM t1 AS o"),
        "Column is ambiguous: id");

    // A name that a relation gives two columns is ambiguous, with or without
    // the relation's alias, and on either side of a join.
    for (const auto* sql : {
             "SELECT x FROM (SELECT 1 AS x, 2 AS x) t",
             "SELECT t.x FROM (SELECT 1 AS x, 2 AS x) t",
             "SELECT x FROM (SELECT 1 AS x, 2 AS x) t CROSS JOIN t3",
             "SELECT x FROM t3 CROSS JOIN (SELECT 1 AS x, 2 AS x) t",
             "SELECT x FROM (SELECT 1 AS x, 1 AS x) t",
             "SELECT t.x FROM (SELECT 1 AS x, 1 AS x) t",
             "SELECT x FROM (SELECT 1 AS x, 1 AS x) t CROSS JOIN t3",
             "SELECT x FROM (SELECT 1 AS x, 1 AS x) t CROSS JOIN t1",
         }) {
      SCOPED_TRACE(sql);
      AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
          parseSql(sql), "Column is ambiguous: x");
    }

    // Qualified references are not ambiguous.
    auto matcher = matchScan()
                       .join(matchScan().build())
                       .project()
                       .output({"id", "a", "id", "b"});
    testSelect("SELECT * FROM t1 JOIN t2 ON t1.id = t2.id", matcher);

    // Non-existent column in ON clause.
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql("SELECT * FROM t1 JOIN t2 ON t1.id = no_such_column"),
        "Cannot resolve column");

    // Correlated subquery in ON clause with unqualified reference to a column
    // that exists on both sides of the join is ambiguous. This exercises the
    // joinScope lambda (resolveJoinColumn) rather than the NameMappings::merge
    // path used for simple ON conditions.
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(
            "SELECT * FROM t1 JOIN t2 "
            "ON t1.id = (SELECT max(x) FROM t3 WHERE t3.y = id)"),
        "Column is ambiguous: id");

    // Correlated subquery referencing a column unique to one side works.
    // Column 'a' exists only on t1, so it resolves unambiguously.
    testSelect(
        "SELECT * FROM t1 JOIN t2 "
        "ON t1.id = (SELECT max(x) FROM t3 WHERE t3.z = a)",
        matcher);

    // Qualified reference to ambiguous column in subquery is not ambiguous.
    testSelect(
        "SELECT * FROM t1 JOIN t2 "
        "ON t1.id = (SELECT max(x) FROM t3 WHERE t3.y = t1.id)",
        matcher);
  }

  {
    auto matcher = matchScan()
                       .join(matchScan().build())
                       .filter()
                       .project()
                       .output(
                           {"n_nationkey",
                            "n_name",
                            "n_regionkey",
                            "n_comment",
                            "r_regionkey",
                            "r_name",
                            "r_comment"});

    testSelect(
        "SELECT * FROM nation, region WHERE n_regionkey = r_regionkey",
        matcher);
  }

  {
    auto matcher = matchScan()
                       .join(matchScan().build())
                       .filter()
                       .project()
                       .output({"n_name", "r_name"});

    testSelect(
        "SELECT n_name, r_name FROM nation, region WHERE n_regionkey = r_regionkey",
        matcher);
  }
}

TEST_F(PrestoParserTest, joinUsing) {
  connector_->addTable("t1", ROW({"id", "a"}, {INTEGER(), VARCHAR()}));
  connector_->addTable("t2", ROW({"id", "b"}, {INTEGER(), VARCHAR()}));
  connector_->addTable("t3", ROW({"id", "c"}, {INTEGER(), VARCHAR()}));

  // INNER JOIN USING.
  {
    auto matcher = matchScan("t1")
                       .join(matchScan("t2").build())
                       .project()
                       .output({"id", "a", "b"});
    testSelect("SELECT * FROM t1 JOIN t2 USING (id)", matcher);
  }

  // Chained JOIN USING.
  {
    auto matcher = matchScan("t1")
                       .join(matchScan("t2").build())
                       .project()
                       .join(matchScan("t3").build())
                       .project()
                       .output({"id", "a", "b", "c"});
    testSelect(
        "SELECT * FROM t1 JOIN t2 USING (id) JOIN t3 USING (id)", matcher);
  }

  // LEFT JOIN USING.
  {
    auto matcher = matchScan("t1")
                       .join(matchScan("t2").build())
                       .project()
                       .output({"id", "a", "b"});
    testSelect("SELECT * FROM t1 LEFT JOIN t2 USING (id)", matcher);
  }

  // RIGHT JOIN USING: OutputNode renames id_0 -> id.
  {
    auto matcher = matchScan("t1")
                       .join(matchScan("t2").build())
                       .project()
                       .output({"id", "a", "b"});
    testSelect("SELECT * FROM t1 RIGHT JOIN t2 USING (id)", matcher);
  }

  // FULL JOIN USING: project coalesces USING columns, OutputNode renames.
  {
    auto matcher =
        matchScan("t1")
            .join(matchScan("t2").build())
            .project([&](const auto& node) {
              auto project =
                  std::dynamic_pointer_cast<const lp::ProjectNode>(node);
              ASSERT_EQ(3, project->expressions().size());
              auto* coalesce = dynamic_cast<const lp::SpecialFormExpr*>(
                  project->expressionAt(0).get());
              ASSERT_NE(nullptr, coalesce);
              EXPECT_EQ(lp::SpecialForm::kCoalesce, coalesce->form());
            })
            .output({"id", "a", "b"});
    testSelect("SELECT * FROM t1 FULL JOIN t2 USING (id)", matcher);
  }

  // Aliased table in JOIN USING. Column aliases from both sides are used as
  // output names. The USING column appears once with the left side's alias,
  // followed by non-USING columns from both sides.
  {
    auto matcher = matchScan("t1")
                       .project()
                       .join(matchScan("t2").project().build())
                       .project()
                       .output({"x", "y", "b"});
    testSelect(
        "SELECT * FROM t1 AS s1(x, y) JOIN t2 AS s2(x, b) USING (x)", matcher);
    testSelect(
        "SELECT * FROM t1 AS s1(x, y) LEFT JOIN t2 AS s2(x, b) USING (x)",
        matcher);
    testSelect(
        "SELECT * FROM t1 AS s1(x, y) RIGHT JOIN t2 AS s2(x, b) USING (x)",
        matcher);
    testSelect(
        "SELECT * FROM t1 AS s1(x, y) FULL JOIN t2 AS s2(x, b) USING (x)",
        matcher);
  }

  // Duplicate column aliases with JOIN USING.
  {
    connector_->addTable(
        "t4", ROW({"x", "y", "z"}, {INTEGER(), INTEGER(), INTEGER()}));
    connector_->addTable(
        "t5", ROW({"x", "y", "z"}, {INTEGER(), INTEGER(), INTEGER()}));
    auto matcher = matchScan("t4")
                       .project()
                       .join(matchScan("t5").project().build())
                       .project()
                       .output({"id", "a", "a", "b", "b"});
    testSelect(
        "SELECT * FROM t4 AS r(id, a, a) JOIN t5 AS t(id, b, b) USING (id)",
        matcher);
  }

  // JOIN USING with type coercion (INTEGER vs BIGINT).
  {
    connector_->addTable("t_int", ROW({"id", "a"}, {INTEGER(), VARCHAR()}));
    connector_->addTable("t_big", ROW({"id", "b"}, {BIGINT(), VARCHAR()}));
    auto matcher = matchScan("t_int")
                       .join(matchScan("t_big").build())
                       .project()
                       .output({"id", "a", "b"});
    testSelect("SELECT * FROM t_int JOIN t_big USING (id)", matcher);
  }

  // A column name both sides have, other than a USING column, stays
  // ambiguous, also when only one side has an alias.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT a FROM (SELECT id, a FROM t1) JOIN t1 AS s USING (id)"),
      "Column is ambiguous: a");
}

// A scalar subquery (subquery used as an expression) must return
// exactly one column.
TEST_F(PrestoParserTest, scalarSubqueryMultipleColumnsRejected) {
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT (SELECT n_nationkey, n_name FROM nation) FROM nation"),
      "Scalar subquery must return exactly one column");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT (SELECT max(t.n_nationkey), min(t.n_nationkey) FROM (VALUES (1)) AS _(x)) "
          "FROM nation t"),
      "Scalar subquery must return exactly one column");
}

// EXISTS over a body whose aggregate's args reference only outer
// columns is rejected at parse time.
TEST_F(PrestoParserTest, existsOuterScopeAggregateRejected) {
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT t.n_nationkey FROM nation t "
          "WHERE EXISTS (SELECT max(t.n_nationkey) FROM (VALUES (1)) AS u(x) WHERE u.x > 999)"),
      "Outer-scope aggregate in an EXISTS body is not supported.");
}

TEST_F(PrestoParserTest, joinOnSubquery) {
  auto matcher = matchScan()
                     .join(matchScan().build())
                     .project()
                     .output(
                         {"n_nationkey",
                          "n_name",
                          "n_regionkey",
                          "n_comment",
                          "r_regionkey",
                          "r_name",
                          "r_comment"});

  // Correlated subquery in JOIN ON clause referencing left-side columns works.
  testSelect(
      "SELECT * FROM nation n JOIN region r "
      "ON n.n_regionkey = r.r_regionkey "
      "AND n.n_nationkey IN (SELECT s_nationkey FROM supplier s WHERE s.s_nationkey = n.n_nationkey)",
      matcher);

  // Correlated subquery in JOIN ON clause referencing right-side columns.
  testSelect(
      "SELECT * FROM nation n JOIN region r "
      "ON n.n_regionkey = r.r_regionkey "
      "AND r.r_regionkey IN (SELECT s_nationkey FROM supplier s WHERE s.s_nationkey = r.r_regionkey)",
      matcher);

  // Correlated EXISTS referencing right-side columns.
  testSelect(
      "SELECT * FROM nation n JOIN region r "
      "ON n.n_regionkey = r.r_regionkey "
      "AND EXISTS (SELECT 1 FROM supplier s WHERE s.s_nationkey = r.r_regionkey)",
      matcher);

  // LEFT JOIN with correlated subquery referencing right-side (null-supplying)
  // columns.
  testSelect(
      "SELECT * FROM nation n LEFT JOIN region r "
      "ON n.n_regionkey = r.r_regionkey "
      "AND EXISTS (SELECT 1 FROM supplier s WHERE s.s_nationkey = r.r_regionkey)",
      matcher);
}

TEST_F(PrestoParserTest, unionAll) {
  {
    auto matcher = matchScan()
                       .project()
                       .unionAll(matchScan().project().build())
                       .output({"n_name"});

    testSelect(
        "SELECT n_name FROM nation UNION ALL SELECT r_name FROM region",
        matcher);
  }

  // 3-way UNION ALL produces nested SetNodes.
  {
    auto matcher = matchScan()
                       .project()
                       .unionAll(matchScan().project().build())
                       .unionAll(matchScan().project().build())
                       .output({"n_name"});

    testSelect(
        "SELECT n_name FROM nation "
        "UNION ALL SELECT r_name FROM region "
        "UNION ALL SELECT n_name FROM nation",
        matcher);
  }
}

TEST_F(PrestoParserTest, unionAllFollowedByInSubqueryCoercion) {
  auto matcher = matchValues()
                     .project()
                     .unionAll(matchValues().project().build())
                     .project()
                     .output();
  testSelect(
      "SELECT t.x IN (SELECT 1) "
      "FROM (SELECT CAST(1 AS BIGINT) AS x UNION ALL SELECT CAST(2 AS BIGINT)) t",
      matcher);
}

TEST_F(PrestoParserTest, union) {
  // UNION and UNION DISTINCT are equivalent. Deduplication is part of the
  // kUnion set operation semantics.
  auto matcher = matchScan()
                     .project()
                     .unionDistinct(matchScan().project().build())
                     .output({"n_name"});

  testSelect(
      "SELECT n_name FROM nation UNION SELECT r_name FROM region", matcher);
  testSelect(
      "SELECT n_name FROM nation UNION DISTINCT SELECT r_name FROM region",
      matcher);
}

TEST_F(PrestoParserTest, except) {
  // EXCEPT and EXCEPT DISTINCT are equivalent. Deduplication is part of the
  // kExcept set operation semantics.
  auto matcher = matchScan()
                     .project()
                     .except(matchScan().project().build())
                     .output({"n_name"});

  testSelect(
      "SELECT n_name FROM nation EXCEPT SELECT r_name FROM region", matcher);
  testSelect(
      "SELECT n_name FROM nation EXCEPT DISTINCT SELECT r_name FROM region",
      matcher);

  // EXCEPT ALL uses kExceptAll which preserves duplicates.
  auto matcherAll = matchScan()
                        .project()
                        .exceptAll(matchScan().project().build())
                        .output({"n_name"});

  testSelect(
      "SELECT n_name FROM nation EXCEPT ALL SELECT r_name FROM region",
      matcherAll);
}

TEST_F(PrestoParserTest, intersect) {
  // INTERSECT and INTERSECT DISTINCT are equivalent. Deduplication is part of
  // the kIntersect set operation semantics.
  auto matcher = matchScan()
                     .project()
                     .intersect(matchScan().project().build())
                     .output({"n_name"});

  testSelect(
      "SELECT n_name FROM nation INTERSECT SELECT r_name FROM region", matcher);
  testSelect(
      "SELECT n_name FROM nation INTERSECT DISTINCT SELECT r_name FROM region",
      matcher);

  // INTERSECT ALL uses kIntersectAll which preserves duplicates.
  auto matcherAll = matchScan()
                        .project()
                        .intersectAll(matchScan().project().build())
                        .output({"n_name"});

  testSelect(
      "SELECT n_name FROM nation INTERSECT ALL SELECT r_name FROM region",
      matcherAll);
}

TEST_F(PrestoParserTest, unionAllUnresolvedColumn) {
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT n_name FROM nation UNION ALL SELECT n_name FROM region"),
      "Cannot resolve column");
}

TEST_F(PrestoParserTest, exists) {
  {
    auto matcher = matchScan().filter().project().output(
        {"r_regionkey", "r_name", "r_comment"});

    testSelect(
        "SELECT * FROM region WHERE exists (SELECT * from nation WHERE n_name like 'A%' and r_regionkey = n_regionkey)",
        matcher);

    testSelect(
        "SELECT * FROM region WHERE not exists (SELECT * from nation WHERE n_name like 'A%' and r_regionkey = n_regionkey)",
        matcher);
  }

  {
    auto matcher = matchScan().project().output();

    testSelect(
        "SELECT EXISTS (SELECT * from nation WHERE n_regionkey = r_regionkey) FROM region",
        matcher);
  }
}

// JOIN ON in a correlated subquery body resolves outer-scope columns
// the same way WHERE does.
TEST_F(PrestoParserTest, correlatedSubqueryWithOuterReferenceInJoinOn) {
  auto matcher = matchScan("region").project().output();
  testSelect(
      "SELECT ("
      " SELECT max(s.s_nationkey) "
      " FROM supplier s LEFT JOIN nation n ON n.n_nationkey = r.r_regionkey"
      ") FROM region r",
      matcher);
}

TEST_F(PrestoParserTest, structDereferenceInCorrelatedSubquery) {
  connector_->addTable(
      "t",
      ROW({"s", "x"}, {ROW({"a", "b"}, {INTEGER(), VARCHAR()}), INTEGER()}));
  connector_->addTable("u", ROW({"y"}, {INTEGER()}));

  // Correlated subquery references a struct field from the outer query.
  auto matcher = matchScan().filter().project().output({"s", "x"});
  testSelect(
      "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE s.a = y)", matcher);
}

TEST_F(PrestoParserTest, values) {
  {
    auto matcher =
        matchValues(
            ROW({{"c0", INTEGER()}, {"c1", DOUBLE()}, {"c2", VARCHAR()}}))
            .output();

    testSelect(
        "SELECT * FROM (VALUES (1, 1.1, 'foo'), (2, null, 'bar'))", matcher);

    testSelect(
        "SELECT * FROM (VALUES (1, null, 'foo'), (2, 2.2, 'bar'))", matcher);
  }

  {
    auto matcher = matchValues(ROW("c0", INTEGER())).output();
    testSelect("SELECT * FROM (VALUES (1), (2), (3), (4))", matcher);
  }

  {
    auto matcher =
        matchValues(ROW({{"c0", REAL()}, {"c1", INTEGER()}})).output();
    testSelect("SELECT * FROM (VALUES (real '1', 1 + 2))", matcher);
  }

  // A row constructor contributes one column per item; any other row is one
  // column.
  {
    auto matcher = lp::test::LogicalPlanMatcherBuilder()
                       .values(ROW("c0", INTEGER()))
                       .output();
    testSelect("SELECT * FROM (VALUES ROW(1), 2)", matcher);
    testSelect("SELECT * FROM (VALUES ROW(1), NULL)", matcher);
    testSelect("SELECT * FROM (VALUES 1, ROW(2))", matcher);
  }

  {
    auto matcher = lp::test::LogicalPlanMatcherBuilder()
                       .values(ROW({"c0", "c1"}, INTEGER()))
                       .output();
    testSelect("SELECT * FROM (VALUES (1, 2), ROW(3 AS a, 4 AS b))", matcher);
    testSelect("SELECT * FROM (VALUES ROW(1 AS a, 2 AS b), (3, 4))", matcher);
  }

  // The columns of a VALUES without a column alias list have no names.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT c0 FROM (VALUES 1)"), "Cannot resolve column: c0");

  // So c0 in a subquery over such a VALUES reads the outer column.
  testSelect(
      "SELECT * FROM (VALUES 'a') AS t(c0) "
      "CROSS JOIN LATERAL (SELECT c0 AS d FROM (VALUES 1))",
      matchValues(ROW("a", VARCHAR()))
          .project({"a AS c0"})
          .lateralJoin(
              matchValues(ROW("b", INTEGER())).project({"c0 AS d"}).build())
          .output({"c0", "d"}));
}

// Every VALUES row must contribute as many columns as the first.
TEST_F(PrestoParserTest, valuesColumnCount) {
  for (const auto* sql : {
           "SELECT * FROM (VALUES (1, 2), 3)",
           "SELECT * FROM (VALUES (1, 2), (3))",
           "SELECT * FROM (VALUES (1, 2), NULL)",
           "SELECT * FROM (VALUES NULL, (1, 2))",
           "SELECT * FROM (VALUES (1, 2), (3, 4, 5))",
           "SELECT * FROM (VALUES (1, 2), "
           "CAST(ROW(3, 4) AS ROW(a INTEGER, b INTEGER)))",
           "INSERT INTO region VALUES (1, 'a', 'b'), (2)",
       }) {
    SCOPED_TRACE(sql);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(sql), "VALUES rows have different numbers of columns");
  }
}

TEST_F(PrestoParserTest, tablesample) {
  {
    auto matcher = matchScan().sample().project().output(
        {"n_nationkey", "n_name", "n_regionkey", "n_comment"});

    testSelect("SELECT * FROM nation TABLESAMPLE BERNOULLI (10.0)", matcher);
    testSelect("SELECT * FROM nation TABLESAMPLE SYSTEM (1.5)", matcher);

    testSelect("SELECT * FROM nation TABLESAMPLE BERNOULLI (10)", matcher);
    testSelect("SELECT * FROM nation TABLESAMPLE BERNOULLI (1 + 2)", matcher);
  }

  {
    auto matcher =
        matchScan().aggregate().sample().output({"l_orderkey", "count"});

    testSelect(
        "SELECT * FROM (SELECT l_orderkey, count(*) FROM lineitem GROUP BY 1) "
        "TABLESAMPLE BERNOULLI (1.5)",
        matcher);
  }
}

TEST_F(PrestoParserTest, tableVersion) {
  auto verify = [&](std::string_view version) {
    SCOPED_TRACE(version);
    AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
        parseSql(fmt::format("SELECT * FROM nation {}", version)),
        "Table version (time travel) is not supported yet");
  };

  verify("FOR VERSION AS OF 8");
  verify("FOR VERSION BEFORE 8");
  verify("FOR SYSTEM_VERSION AS OF 8");
  verify("FOR TIMESTAMP AS OF TIMESTAMP '2020-01-01 00:00:00'");
  verify("FOR SYSTEM_TIME BEFORE TIMESTAMP '2020-01-01 00:00:00'");
}

TEST_F(PrestoParserTest, everything) {
  auto matcher = matchScan()
                     .join(matchScan().build())
                     .filter()
                     .aggregate()
                     .sort({"count desc"})
                     .output({"r_name", "count"});

  testSelect(
      "SELECT r_name, count(*) FROM nation, region "
      "WHERE n_regionkey = r_regionkey "
      "GROUP BY 1 "
      "ORDER BY 2 DESC",
      matcher);
}

TEST_F(PrestoParserTest, explainSelect) {
  {
    auto matcher = matchScan().project().output(
        {"n_nationkey", "n_name", "n_regionkey", "n_comment"});
    testExplain("EXPLAIN SELECT * FROM nation", matcher);
  }

  {
    auto statement = parseSql("EXPLAIN ANALYZE SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_TRUE(explainStatement->isAnalyze());
    ASSERT_FALSE(explainStatement->options().verbose);
  }

  // The parser carries VERBOSE with or without ANALYZE; the engine decides
  // what it means.
  {
    auto statement = parseSql("EXPLAIN ANALYZE VERBOSE SELECT * FROM nation");
    ASSERT_TRUE(statement->as<ExplainStatement>()->options().verbose);

    statement = parseSql("EXPLAIN VERBOSE SELECT * FROM nation");
    ASSERT_TRUE(statement->as<ExplainStatement>()->options().verbose);
  }

  {
    auto statement = parseSql("EXPLAIN (TYPE LOGICAL) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_FALSE(explainStatement->isAnalyze());
    ASSERT_TRUE(explainStatement->type() == ExplainStatement::Type::kLogical);
  }

  {
    auto statement = parseSql("EXPLAIN (TYPE GRAPH) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_FALSE(explainStatement->isAnalyze());
    ASSERT_TRUE(explainStatement->type() == ExplainStatement::Type::kGraph);
  }

  {
    auto statement = parseSql("EXPLAIN (TYPE OPTIMIZED) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_FALSE(explainStatement->isAnalyze());
    ASSERT_TRUE(explainStatement->type() == ExplainStatement::Type::kOptimized);
  }

  {
    auto statement = parseSql("EXPLAIN (TYPE EXECUTABLE) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_FALSE(explainStatement->isAnalyze());
    ASSERT_TRUE(
        explainStatement->type() == ExplainStatement::Type::kExecutable);
  }

  {
    auto statement =
        parseSql("EXPLAIN (TYPE DISTRIBUTED) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_FALSE(explainStatement->isAnalyze());
    ASSERT_TRUE(
        explainStatement->type() == ExplainStatement::Type::kExecutable);
  }

  {
    auto statement = parseSql("EXPLAIN (TYPE IO) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_FALSE(explainStatement->isAnalyze());
    ASSERT_EQ(explainStatement->type(), ExplainStatement::Type::kIo);
  }

  {
    auto statement = parseSql("EXPLAIN (TYPE VALIDATE) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_FALSE(explainStatement->isAnalyze());
    ASSERT_EQ(explainStatement->type(), ExplainStatement::Type::kValidate);
  }
}

TEST_F(PrestoParserTest, explainFormat) {
  std::vector<std::pair<std::string, ExplainStatement::Format>> formats = {
      {"TEXT", ExplainStatement::Format::kText},
      {"GRAPHVIZ", ExplainStatement::Format::kGraphviz},
      {"JSON", ExplainStatement::Format::kJson},
  };

  for (const auto& [formatName, expectedFormat] : formats) {
    SCOPED_TRACE(formatName);
    auto statement = parseSql(
        fmt::format(
            "EXPLAIN (TYPE LOGICAL, FORMAT {}) SELECT * FROM nation",
            formatName));
    ASSERT_TRUE(statement->isExplain());

    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_EQ(explainStatement->type(), ExplainStatement::Type::kLogical);
    ASSERT_EQ(explainStatement->format(), expectedFormat);
  }

  // Default format is TEXT.
  {
    auto statement = parseSql("EXPLAIN (TYPE LOGICAL) SELECT * FROM nation");
    auto explainStatement = statement->as<ExplainStatement>();
    ASSERT_EQ(explainStatement->format(), ExplainStatement::Format::kText);
  }
}

TEST_F(PrestoParserTest, explainSettings) {
  {
    auto statement = parseSql(
        "EXPLAIN (TYPE OPTIMIZED WITH (last_pass = 'plan_physical')) "
        "SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto* explainStatement = statement->as<ExplainStatement>();
    EXPECT_EQ(explainStatement->type(), ExplainStatement::Type::kOptimized);
    EXPECT_THAT(
        explainStatement->settings(),
        ::testing::UnorderedElementsAre(
            std::pair<const std::string, std::string>{
                "last_pass", "plan_physical"}));
  }

  // A type without settings carries none.
  {
    auto statement = parseSql("EXPLAIN (TYPE OPTIMIZED) SELECT * FROM nation");
    EXPECT_THAT(
        statement->as<ExplainStatement>()->settings(), ::testing::IsEmpty());
  }

  // The parser does not interpret the names, so an unknown one parses.
  {
    auto statement = parseSql(
        "EXPLAIN (TYPE OPTIMIZED WITH (whatever = 'x')) SELECT * FROM nation");
    EXPECT_THAT(
        statement->as<ExplainStatement>()->settings(),
        ::testing::UnorderedElementsAre(
            std::pair<const std::string, std::string>{"whatever", "x"}));
  }

  VELOX_ASSERT_USER_THROW(
      parseSql(
          "EXPLAIN (TYPE OPTIMIZED WITH (last_pass = 5)) SELECT * FROM nation"),
      "EXPLAIN setting must be a string: last_pass");

  VELOX_ASSERT_USER_THROW(
      parseSql(
          "EXPLAIN (TYPE OPTIMIZED WITH (last_pass = 'a', last_pass = 'b')) "
          "SELECT * FROM nation"),
      "Duplicate EXPLAIN setting: last_pass");
}

TEST_F(PrestoParserTest, explainOptionPrecedence) {
  // The first type and the first format win.
  {
    auto statement =
        parseSql("EXPLAIN (TYPE LOGICAL, TYPE IO) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());
    EXPECT_EQ(
        statement->as<ExplainStatement>()->type(),
        ExplainStatement::Type::kLogical);
  }

  {
    auto statement = parseSql(
        "EXPLAIN (TYPE LOGICAL, FORMAT JSON, FORMAT TEXT) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());
    EXPECT_EQ(
        statement->as<ExplainStatement>()->format(),
        ExplainStatement::Format::kJson);
  }

  // VALIDATE wins from any position, over ANALYZE, and over a format.
  for (const auto& sql :
       {"EXPLAIN (TYPE VALIDATE, TYPE IO) SELECT * FROM nation",
        "EXPLAIN (TYPE IO, TYPE VALIDATE) SELECT * FROM nation",
        "EXPLAIN (TYPE VALIDATE, FORMAT JSON) SELECT * FROM nation",
        "EXPLAIN ANALYZE (TYPE VALIDATE) SELECT * FROM nation"}) {
    SCOPED_TRACE(sql);
    auto statement = parseSql(sql);
    ASSERT_TRUE(statement->isExplain());

    auto* explain = statement->as<ExplainStatement>();
    EXPECT_EQ(explain->type(), ExplainStatement::Type::kValidate);
    EXPECT_EQ(explain->format(), ExplainStatement::Format::kText);
    EXPECT_FALSE(explain->isAnalyze());
  }

  // ANALYZE reports the plan it ran, so it ignores the type and format asked
  // for.
  {
    auto statement = parseSql(
        "EXPLAIN ANALYZE (TYPE LOGICAL, FORMAT JSON) SELECT * FROM nation");
    ASSERT_TRUE(statement->isExplain());

    auto* explain = statement->as<ExplainStatement>();
    EXPECT_TRUE(explain->isAnalyze());
    EXPECT_EQ(explain->type(), ExplainStatement::Type::kExecutable);
    EXPECT_EQ(explain->format(), ExplainStatement::Format::kText);
  }
}

TEST_F(PrestoParserTest, explainShow) {
  auto matcher = matchValues();
  testExplain("EXPLAIN SHOW CATALOGS", matcher);

  testExplain("EXPLAIN SHOW TABLES", matcher);

  testExplain("EXPLAIN SHOW COLUMNS FROM nation", matcher);

  testExplain("EXPLAIN SHOW FUNCTIONS", matcher);

  testExplain("EXPLAIN SHOW STATS FOR nation", matcher);
}

TEST_F(PrestoParserTest, explainInsert) {
  {
    auto matcher = matchScan().project().tableWrite();
    testExplain("EXPLAIN INSERT INTO region SELECT * FROM region", matcher);
  }

  {
    auto matcher = matchValues().tableWrite();
    testExplain("EXPLAIN INSERT INTO region VALUES (1, 'foo', 'bar')", matcher);
  }
}

TEST_F(PrestoParserTest, explainCreateTable) {
  testExplainDdl(
      "EXPLAIN CREATE TABLE t (id INTEGER)", SqlStatementKind::kCreateTable);
  testExplainDdl(
      "EXPLAIN CREATE TABLE IF NOT EXISTS t (id INTEGER)",
      SqlStatementKind::kCreateTable);
  testExplainDdl(
      "EXPLAIN CREATE TABLE t (id INTEGER, ds VARCHAR) "
      "WITH (partitioned_by = ARRAY['ds'])",
      SqlStatementKind::kCreateTable);
}

TEST_F(PrestoParserTest, explainDropTable) {
  testExplainDdl("EXPLAIN DROP TABLE t", SqlStatementKind::kDropTable);
  testExplainDdl(
      "EXPLAIN DROP TABLE IF EXISTS u", SqlStatementKind::kDropTable);
}

TEST_F(PrestoParserTest, showCatalogs) {
  {
    auto matcher = matchValues();
    testSelect("SHOW CATALOGS", matcher);
  }

  {
    auto matcher = matchValues().filter();
    testSelect("SHOW CATALOGS LIKE 'tpch'", matcher);
  }
}

TEST_F(PrestoParserTest, showTables) {
  testSelect("SHOW TABLES", matchValues());
  testSelect("SHOW TABLES FROM default", matchValues());
  testSelect("SHOW TABLES LIKE 'line%'", matchValues().filter());
  testSelect("SHOW TABLES FROM default LIKE 'nation'", matchValues().filter());

  VELOX_ASSERT_THROW(
      parseSelect("SHOW TABLES FROM a.b.c"), "Invalid schema reference");

  VELOX_ASSERT_THROW(
      parseSelect("SHOW TABLES FROM nonexistent_schema"),
      "Schema does not exist");
}

TEST_F(PrestoParserTest, describeTable) {
  auto matcher = matchValues();
  testSelect("DESCRIBE nation", matcher);

  testSelect("DESC orders", matcher);

  testSelect("SHOW COLUMNS FROM lineitem", matcher);
}

TEST_F(PrestoParserTest, describeView) {
  connector_->createView(
      facebook::axiom::SchemaTableName{"default", "view"},
      ROW({"a", "b"}, {INTEGER(), VARCHAR()}),
      "SELECT 1 AS a, 'x' AS b");
  testSelect("DESCRIBE view", matchValues());
  testSelect("SHOW COLUMNS FROM view", matchValues());
}

TEST_F(PrestoParserTest, showFunctions) {
  {
    auto matcher = matchValues();
    testSelect("SHOW FUNCTIONS", matcher);
  }

  {
    auto matcher = matchValues().filter();
    testSelect("SHOW FUNCTIONS LIKE 'array%'", matcher);
  }

  // Table functions are listed one row per signature.
  {
    auto plan = parseSelect("SHOW FUNCTIONS");
    const auto& rows =
        std::get<lp::ValuesNode::Variants>(plan->as<lp::ValuesNode>()->data());
    EXPECT_THAT(
        rows,
        testing::IsSupersetOf({
            Variant::row(
                {"above_then_all",
                 "table",
                 "(input table(k bigint), threshold bigint = 0) -> "
                 "table(k bigint)"}),
            Variant::row(
                {"row_sum",
                 "table",
                 "(input table(bigint,bigint)) -> table(total bigint)"}),
            Variant::row(
                {"sequence",
                 "table",
                 "(stop bigint) -> table(sequential_number bigint)"}),
            Variant::row(
                {"sequence",
                 "table",
                 "(start bigint, stop bigint, step bigint = 1) -> "
                 "table(sequential_number bigint)"}),
        }));
  }
}

TEST_F(PrestoParserTest, showStats) {
  auto matcher = matchValues();
  testSelect("SHOW STATS FOR nation", matcher);

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect("SHOW STATS FOR no_such_table"), "Table not found");

  // SHOW STATS FOR (<query>) returns a ShowStatsForQueryStatement wrapping
  // the inner SELECT's logical plan.
  {
    auto statement = parseSql("SHOW STATS FOR (SELECT * FROM nation)");
    ASSERT_TRUE(statement->isShowStatsForQuery());

    auto* showStats = statement->as<ShowStatsForQueryStatement>();
    ASSERT_TRUE(showStats->statement()->isSelect());
  }

  {
    auto statement = parseSql(
        "SHOW STATS FOR (SELECT n_nationkey FROM nation WHERE n_regionkey = 1)");
    ASSERT_TRUE(statement->isShowStatsForQuery());

    auto* showStats = statement->as<ShowStatsForQueryStatement>();
    ASSERT_TRUE(showStats->statement()->isSelect());
  }
}

TEST_F(PrestoParserTest, unqualifiedAccessAfterJoin) {
  auto matcher = matchScan()
                     .join(matchScan().build())
                     .project()
                     .project()
                     .output({"n_name"});
  testSelect(
      "SELECT n_name FROM (SELECT n1.n_name as n_name FROM nation n1, nation n2)",
      matcher);
}

TEST_F(PrestoParserTest, duplicateAliases) {
  {
    auto matcher = matchValues().project().project().output({"x", "x"});
    testSelect(
        "SELECT a as x, b as x FROM (VALUES (1, 2)) AS t(a, b)", matcher);
  }

  {
    auto matcher =
        matchValues().project().unnest().project().output({"x", "x"});
    testSelect(
        "SELECT a as x, u.x FROM (VALUES (1, ARRAY[10, 20])) AS t(a, b) "
        "CROSS JOIN UNNEST(b) AS u(x)",
        matcher);
  }

  // A column list may repeat a name.
  {
    auto matcher = matchValues().project().unnest().output({"a", "x", "x"});
    testSelect(
        "SELECT * FROM (VALUES 1) t(a) "
        "CROSS JOIN UNNEST(ARRAY[7, 8], ARRAY[9]) AS u(x, x)",
        matcher);
  }

  // Duplicate aliases with aggregates.
  {
    auto matcher = matchValues().project().aggregate().output({"x", "x"});
    testSelect(
        "SELECT sum(a) as x, sum(b) as x FROM (VALUES (1, 2)) AS t(a, b)",
        matcher);
  }

  // Referencing a duplicate column is ambiguous.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT x FROM (SELECT a as x, b as x FROM (VALUES (1, 2)) AS t(a, b))"),
      "Column is ambiguous: x");

  // Two CROSS JOIN UNNEST relations may reuse a relation alias and a column
  // name (both `t` with column `u` here). The shared name `t.u` is ambiguous,
  // so the unambiguous columns still plan.
  {
    auto matcher =
        matchValues().unnest().project().unnest().project().output({"a", "b"});
    testSelect(
        "SELECT a, b FROM UNNEST(ARRAY[1], ARRAY[2]) AS t(a, u) "
        "CROSS JOIN UNNEST(ARRAY[3], ARRAY[4]) AS t(b, u)",
        matcher);
  }

  // Referencing the ambiguous shared column fails.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT u FROM UNNEST(ARRAY[1], ARRAY[2]) AS t(a, u) "
          "CROSS JOIN UNNEST(ARRAY[3], ARRAY[4]) AS t(b, u)"),
      "Column is ambiguous: u");
}

// A derived table exposes only column names. The relation aliases used inside
// it are not visible outside, so the enclosing query may reuse one.
TEST_F(PrestoParserTest, derivedTableHidesInnerAlias) {
  auto matcher =
      matchValues().project().project().unnest().project().output({"a", "b"});
  testSelect(
      "SELECT a, t.b "
      "FROM (SELECT a, b FROM (VALUES (1, ARRAY[10, 20])) AS t(a, b)) "
      "CROSS JOIN UNNEST(b) AS t(b)",
      matcher);

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT t.a FROM (SELECT a FROM (VALUES 1) AS t(a))"),
      "Cannot resolve column: t");

  // A column whose unqualified name is ambiguous is reachable only through an
  // alias inside the derived table, and so not reachable at all outside it.
  testSelect(
      "SELECT * FROM "
      "(SELECT * FROM (VALUES 1) AS t1(a), (VALUES 2) AS t2(a))",
      matchValues()
          .project()
          .join(matchValues().project().build())
          .output({"a", "a"}));

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT a FROM (SELECT * FROM (VALUES 1) AS t1(a), (VALUES 2) AS t2(a))"),
      "Column is ambiguous: a");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT t.a FROM (VALUES 1) AS x(z), "
          "LATERAL (SELECT a FROM (VALUES 2) AS t(a))"),
      "Cannot resolve column: t");
}

// An UNNEST is applied to every row of the other side, which only a CROSS or
// comma join expresses. Any other join type is rejected whatever its ON clause
// says, matching Presto.
TEST_F(PrestoParserTest, unnestJoin) {
  testSelect(
      "SELECT a FROM (VALUES 1) AS t(a), UNNEST(ARRAY[1, 2]) AS u(s) "
      "WHERE a = s",
      matchValues().project().unnest().filter("a = s").project().output({"a"}));

  for (
      const auto* query : {
          "SELECT a FROM (VALUES 1) AS t(a) JOIN UNNEST(ARRAY[1, 2]) AS u(s) ON a = s",
          "SELECT a FROM (VALUES 1) AS t(a) JOIN UNNEST(ARRAY[1, 2]) AS u(s) ON TRUE",
          "SELECT a FROM (VALUES 1) AS t(a) LEFT JOIN UNNEST(ARRAY[1, 2]) AS u(s) ON TRUE",
          "SELECT a FROM (VALUES 1) AS t(a) FULL JOIN UNNEST(ARRAY[1, 2]) AS u(s) ON TRUE",
      }) {
    SCOPED_TRACE(query);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(query),
        "UNNEST on other than the right side of CROSS JOIN is not supported");
  }
}

TEST_F(PrestoParserTest, outputNames) {
  auto test = [&](const std::string& sql,
                  const std::vector<std::string>& expectedNames) {
    SCOPED_TRACE(sql);
    auto plan = parseSelect(sql);
    EXPECT_THAT(
        plan->outputType()->names(), testing::ElementsAreArray(expectedNames));
  };

  // Direct SELECT with empty and duplicate aliases.
  test(R"(SELECT 1 as "", 2 as "", 3 as x, 4 as x)", {"", "", "x", "x"});

  // Empty aliases are preserved on aggregate output columns.
  test(R"(SELECT count(1) AS "")", {""});

  // SELECT * from subquery preserves empty and duplicate names.
  test(
      R"(SELECT * FROM (SELECT 1 as "", 2 as "", 3 as x, 4 as x))",
      {"", "", "x", "x"});

  // SELECT t.* from subquery preserves empty and duplicate names.
  test(
      R"(SELECT t.* FROM (SELECT 1 as "", 2 as "", 3 as x, 4 as x) t)",
      {"", "", "x", "x"});

  // Cross join of subqueries preserves empty and duplicate names.
  test(
      R"(SELECT * FROM (SELECT 1 as ""), (SELECT 2 as ""), )"
      R"((SELECT 3 as x), (SELECT 4 as x))",
      {"", "", "x", "x"});

  // Mixed qualified star preserves empty and duplicate names per alias.
  test(
      R"(SELECT t.*, v.*, w.* FROM )"
      R"((SELECT 1 as "") as t, )"
      R"((SELECT 2 as "") as u, )"
      R"((SELECT 3 as x) as v, )"
      R"((SELECT 4 as x) as w)",
      {"", "x", "x"});

  // Column aliases override empty output names from inner subquery.
  test(R"(SELECT * FROM (SELECT 1 as "", 2 as "") t(a, b))", {"a", "b"});

  // Mixed select with * and explicit columns preserves empty names.
  test(R"(SELECT *, 5 as y FROM (SELECT 1 as ""))", {"", "y"});

  // Double * preserves empty names in both expansions.
  test(R"(SELECT *, * FROM (SELECT 1 as ""))", {"", ""});

  // Double * with explicit columns in between.
  test(
      "SELECT *, 'foo' as x, 'bar' as y, * FROM (SELECT 1 as x)",
      {"x", "x", "y", "x"});

  // Nested subqueries preserve output names through multiple layers.
  test(
      R"(SELECT * FROM (SELECT * FROM (SELECT 1 as "", 2 as x, 3 as x)))",
      {"", "x", "x"});

  // UNION uses left side's output names.
  test(R"(SELECT 1 as "", 2 as x UNION ALL SELECT 3, 4)", {"", "x"});

  // UNNEST with duplicate column aliases.
  test(
      "SELECT * FROM UNNEST(ARRAY[1, 2, 3], ARRAY[1, 2, 3]) AS t(x, x)",
      {"x", "x"});

  // UNNEST with empty column aliases.
  test(
      R"(SELECT * FROM UNNEST(ARRAY[1, 2, 3], ARRAY[1, 2, 3]) AS t("", ""))",
      {"", ""});

  // UNNEST without aliases produces auto-generated names.
  {
    auto plan =
        parseSelect("SELECT * FROM UNNEST(ARRAY[1, 2, 3], ARRAY[1, 2, 3])");
    const auto& names = plan->outputType()->names();
    EXPECT_EQ(2, names.size());
    EXPECT_FALSE(names[0].empty());
    EXPECT_FALSE(names[1].empty());
    EXPECT_NE(names[0], names[1]);
  }

  // Bare expression uses default name; explicit empty alias uses "".
  {
    auto plan = parseSelect(R"(SELECT 1, 1 as "")");
    const auto& names = plan->outputType()->names();
    EXPECT_EQ(2, names.size());
    EXPECT_FALSE(names[0].empty());
    EXPECT_TRUE(names[1].empty());
  }

  // Duplicate qualified star produces duplicate column names.
  test(
      "SELECT nation.*, nation.* FROM nation",
      {"n_nationkey",
       "n_name",
       "n_regionkey",
       "n_comment",
       "n_nationkey",
       "n_name",
       "n_regionkey",
       "n_comment"});

  // Duplicate output column names are preserved as-is (not deduplicated to
  // x, x_0).
  test("SELECT a as x, b as x FROM (VALUES (1, 2)) AS t(a, b)", {"x", "x"});

  // SELECT * over a subquery with duplicate output aliases preserves the
  // duplicate aliases.
  test(
      "SELECT * FROM (SELECT a as x, b as x FROM (VALUES (1, 2)) AS t(a, b))",
      {"x", "x"});
}

// Explicit SELECT aliases preserve the user's original case in the output
// schema, even though identifier matching is case-insensitive.
TEST_F(PrestoParserTest, outputNamesPreserveAliasCase) {
  auto outputNames = [&](const std::string& sql) {
    SCOPED_TRACE(sql);
    return parseSelect(sql)->outputType()->names();
  };

  EXPECT_THAT(
      outputNames("SELECT 1 AS FooBar, 2 AS MyCol"),
      testing::ElementsAre("FooBar", "MyCol"));

  EXPECT_THAT(
      outputNames(R"(SELECT 1 AS "FooBar", 2 AS "MyCol")"),
      testing::ElementsAre("FooBar", "MyCol"));

  // Two aliases with the same canonical form are kept as distinct output
  // columns, each with its user-written case.
  EXPECT_THAT(
      outputNames(R"(SELECT 1 AS "ABC", 2 AS "abc")"),
      testing::ElementsAre("ABC", "abc"));

  EXPECT_THAT(outputNames("SELECT 1 AS foo"), testing::ElementsAre("foo"));

  // Column reference: output name follows the reference's written case,
  // not the source's.
  EXPECT_THAT(
      outputNames("SELECT FooBar FROM (SELECT 1 AS FooBar) s"),
      testing::ElementsAre("FooBar"));

  EXPECT_THAT(
      outputNames("SELECT FOOBAR FROM (SELECT 1 AS FooBar) s"),
      testing::ElementsAre("FOOBAR"));

  EXPECT_THAT(
      outputNames(R"(SELECT "FooBar" FROM (SELECT 1 AS FooBar) s)"),
      testing::ElementsAre("FooBar"));

  // Global aggregation over a multi-column subquery parses and yields a
  // single output column.
  EXPECT_NO_THROW(parseSelect("SELECT sum(z) FROM (SELECT 1 AS x, 2 AS z) s"));

  // Global aggregation preserves the user-written alias case.
  EXPECT_THAT(
      outputNames("SELECT sum(z) AS Total FROM (SELECT 1 AS z) s"),
      testing::ElementsAre("Total"));

  // Aliases stay on their own columns when an aggregate expands to several
  // columns.
  EXPECT_THAT(
      outputNames(
          "SELECT max(COLUMNS('n_nationkey|n_regionkey')), count(*) AS Total "
          "FROM nation"),
      testing::ElementsAre("max", "max_0", "Total"));

  // An IN/scalar subquery in WHERE does not affect the outer SELECT's
  // output names.
  EXPECT_THAT(
      outputNames("SELECT 1 AS OuterCol WHERE 1 IN (SELECT 1 AS InnerCol)"),
      testing::ElementsAre("OuterCol"));

  // Set-operation output names come from the left input.
  EXPECT_THAT(
      outputNames("SELECT 1 AS FooBar UNION ALL SELECT 2 AS Bar"),
      testing::ElementsAre("FooBar"));
  EXPECT_THAT(
      outputNames("SELECT 1 AS FooBar INTERSECT SELECT 2 AS Bar"),
      testing::ElementsAre("FooBar"));
  EXPECT_THAT(
      outputNames("SELECT 1 AS FooBar EXCEPT SELECT 2 AS Bar"),
      testing::ElementsAre("FooBar"));

  // Qualified column reference: output name follows the rightmost field's
  // written case.
  EXPECT_THAT(
      outputNames("SELECT s.FooBar FROM (SELECT 1 AS FooBar) s"),
      testing::ElementsAre("FooBar"));

  // Star expansion propagates the source relation's per-column case.
  EXPECT_THAT(
      outputNames("SELECT * FROM (SELECT 1 AS FooBar) s"),
      testing::ElementsAre("FooBar"));

  EXPECT_THAT(
      outputNames("SELECT s.* FROM (SELECT 1 AS FooBar) s"),
      testing::ElementsAre("FooBar"));

  // CTE star expansion propagates the inner SELECT's case.
  EXPECT_THAT(
      outputNames("WITH cte AS (SELECT 1 AS FooBar) SELECT * FROM cte"),
      testing::ElementsAre("FooBar"));
  EXPECT_THAT(
      outputNames("WITH cte AS (SELECT 1 AS FooBar) SELECT cte.* FROM cte"),
      testing::ElementsAre("FooBar"));

  // CTE with an explicit column-alias list uses the alias-list case.
  EXPECT_THAT(
      outputNames("WITH cte(Bar) AS (SELECT 1 AS FooBar) SELECT * FROM cte"),
      testing::ElementsAre("Bar"));

  // Aliased subquery with an explicit column-alias list uses the
  // alias-list case.
  EXPECT_THAT(
      outputNames("SELECT * FROM (SELECT 1) s(Bar)"),
      testing::ElementsAre("Bar"));

  // Star over a set operation propagates the left side's case (set-op
  // output columns come from the left).
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT 1 AS FooBar) UNION ALL (SELECT 2 AS Bar)) u"),
      testing::ElementsAre("FooBar"));
}

// Output column names retain their user-written case when a JOIN is wrapped
// in an AliasedRelation.
TEST_F(PrestoParserTest, outputNamesPreserveAliasCaseAcrossJoin) {
  auto outputNames = [&](const std::string& sql) {
    SCOPED_TRACE(sql);
    return parseSelect(sql)->outputType()->names();
  };

  // Explicit qualified column references.
  EXPECT_THAT(
      outputNames(
          "SELECT a.X, a.Y FROM ((SELECT 1 AS X) CROSS JOIN (SELECT 2 AS Y)) a"),
      testing::ElementsAre("X", "Y"));

  // Bare star expansion.
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT 1 AS X) CROSS JOIN (SELECT 2 AS Y)) a"),
      testing::ElementsAre("X", "Y"));

  // A wrapped CROSS JOIN preserves the case of its input and UNNEST output.
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT ARRAY[1] AS A) CROSS JOIN UNNEST(a) AS u(X)) t"),
      testing::ElementsAre("A", "X"));
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT MAP(ARRAY[1], ARRAY[2]) AS M) "
          "CROSS JOIN UNNEST(m) AS u(K, V)) t"),
      testing::ElementsAre("M", "K", "V"));
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT ARRAY[1] AS A) "
          "CROSS JOIN UNNEST(a) WITH ORDINALITY AS u(X, N)) t"),
      testing::ElementsAre("A", "X", "N"));

  // Qualified and chained joins preserve each UNNEST column alias's case.
  EXPECT_THAT(
      outputNames(
          "SELECT u.* FROM (SELECT ARRAY[1] AS A) CROSS JOIN UNNEST(a) AS u(X)"),
      testing::ElementsAre("X"));
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT ARRAY[1] AS A, ARRAY[2] AS B) "
          "CROSS JOIN UNNEST(a) AS u(X) "
          "CROSS JOIN UNNEST(b) AS v(Y)) t"),
      testing::ElementsAre("A", "B", "X", "Y"));

  // Alias-qualified star expansion.
  EXPECT_THAT(
      outputNames(
          "SELECT a.* FROM ((SELECT 1 AS X) CROSS JOIN (SELECT 2 AS Y)) a"),
      testing::ElementsAre("X", "Y"));

  // INNER JOIN ON.
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT 1 AS X) JOIN (SELECT 2 AS Y) ON true) a"),
      testing::ElementsAre("X", "Y"));

  // LEFT JOIN ON.
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT 1 AS X) LEFT JOIN (SELECT 2 AS Y) ON true) a"),
      testing::ElementsAre("X", "Y"));

  // JOIN USING - the USING column appears once in the output.
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT 1 AS X, 2 AS K) JOIN (SELECT 3 AS Y, 2 AS K) USING(K)) a"),
      testing::ElementsAre("K", "X", "Y"));

  // Nested JOIN inside the right leg.
  EXPECT_THAT(
      outputNames(
          "SELECT * FROM ((SELECT 1 AS X) "
          "CROSS JOIN ((SELECT 2 AS Y) "
          "CROSS JOIN (SELECT 3 AS Z))) a"),
      testing::ElementsAre("X", "Y", "Z"));
}

TEST_F(PrestoParserTest, renameToAliasMatchingInnerColumnName) {
  // A SELECT-list rename must be honored even when the alias coincides
  // with a column name appearing in an inner subquery.
  EXPECT_THAT(
      parseSelect(
          "WITH src AS (SELECT 1 AS x_2024),"
          "     renamed AS (SELECT x_2024 AS x FROM src) "
          "SELECT x FROM renamed")
          ->outputType()
          ->names(),
      testing::ElementsAre("x"));
}

TEST_F(PrestoParserTest, qualifiedStarInUnionAfterJoin) {
  auto matcher = matchValues()
                     .project()
                     .unionAll(
                         matchValues()
                             .project()
                             .join(matchValues().project().build())
                             .project()
                             .build())
                     .output({"id"});
  testSelect(
      "SELECT * FROM (VALUES (1)) t(id) "
      "UNION ALL "
      "SELECT a.* FROM (VALUES (1)) a(id) JOIN (VALUES (2)) b(id) ON a.id = b.id",
      matcher);
}

TEST_F(PrestoParserTest, qualifiedStarWithAmbiguousColumnAfterJoin) {
  // SELECT t.* after a JOIN where both sides have columns with the same names.
  // Verifies that t.* correctly resolves ambiguous column names using qualified
  // references.
  testSelect(
      "SELECT n1.* FROM nation n1 JOIN nation n2 ON n1.n_regionkey = n2.n_regionkey",
      matchScan()
          .join(matchScan().build())
          .project({
              "n_nationkey",
              "n_name",
              "n_regionkey",
              "n_comment",
          })
          .output({"n_nationkey", "n_name", "n_regionkey", "n_comment"}));
}

// A SELECT projection alias that collides with a table alias must not be
// substituted for the table alias when used as a dereference qualifier
// later in the same SELECT. The qualifier in a dereference is a scope
// reference, not a value, so lateral column alias substitution must not
// apply to it. The JOIN with same-named columns keeps the qualifier from
// being dropped before reaching the resolution path under test.
TEST_F(PrestoParserTest, lateralAliasCollidingWithTableAlias) {
  testSelect(
      "SELECT a.x + 1 AS a, a.x + 2 "
      "FROM (VALUES (1)) t(x) JOIN (VALUES (1)) a(x) ON t.x = a.x",
      matchValues()
          .project()
          .join(matchValues().project().build(), {"t_x", "a_x"})
          .project({"a_x + 1", "a_x + 2"})
          .output());
}

// FETCH FIRST n ROWS ONLY is equivalent to LIMIT n. Each LIMIT query below is
// paired with a FETCH FIRST query to verify they produce the same plan.
TEST_F(PrestoParserTest, limit) {
  auto nationColumns = std::vector<std::string>{
      "n_nationkey", "n_name", "n_regionkey", "n_comment"};

  {
    auto matcher = matchScan().project().limit(0, 10).output(nationColumns);
    testSelect("SELECT * FROM nation LIMIT 10", matcher);
    testSelect("SELECT * FROM nation FETCH FIRST 10 ROWS ONLY", matcher);
  }

  {
    auto matcher =
        matchScan().aggregate().limit(0, 5).output({"n_regionkey", "count"});
    testSelect(
        "SELECT n_regionkey, count(1) FROM nation GROUP BY 1 LIMIT 5", matcher);
    testSelect(
        "SELECT n_regionkey, count(1) FROM nation GROUP BY 1 FETCH FIRST 5 ROWS ONLY",
        matcher);
  }

  {
    auto matcher = matchScan()
                       .sort({"n_name"})
                       .project()
                       .limit(0, 100)
                       .output(nationColumns);
    testSelect("SELECT * FROM nation ORDER BY n_name LIMIT 100", matcher);
    testSelect(
        "SELECT * FROM nation ORDER BY n_name FETCH FIRST 100 ROWS ONLY",
        matcher);
  }

  {
    auto matcher =
        matchScan().project().limit(0, 2'147'483'647).output(nationColumns);
    testSelect("SELECT * FROM nation LIMIT 2147483647", matcher);
  }

  {
    auto matcher =
        matchScan().project().limit(0, 2'147'483'648).output(nationColumns);
    testSelect("SELECT * FROM nation LIMIT 2147483648", matcher);
  }

  {
    auto matcher =
        matchScan().project().limit(0, 24'859'023'574).output(nationColumns);
    testSelect("SELECT * FROM nation LIMIT 24859023574", matcher);
  }

  // LIMIT ALL means "no limit" — should not add a LimitNode.
  // Similarly, LIMIT of INT64_MAX is effectively no limit.
  {
    auto matcher = matchScan().project().output(nationColumns);
    testSelect("SELECT * FROM nation LIMIT ALL", matcher);
    testSelect("SELECT * FROM nation LIMIT 9223372036854775807", matcher);
  }

  {
    auto matcher = matchScan().sort({"n_name"}).project().output(nationColumns);
    testSelect("SELECT * FROM nation ORDER BY n_name LIMIT ALL", matcher);
  }

  // Underscores separate digits, as in other integer literals.
  {
    auto matcher = matchScan().project().limit(0, 1'000).output(nationColumns);
    testSelect("SELECT * FROM nation LIMIT 1_000", matcher);
    testSelect("SELECT * FROM nation FETCH FIRST 1_000 ROWS ONLY", matcher);
  }

  VELOX_ASSERT_THROW(
      parseStrictSql("SELECT * FROM nation LIMIT 1_000"),
      "Underscores in numeric literals require Friendly SQL mode");
  VELOX_ASSERT_THROW(
      parseStrictSql("SELECT * FROM nation FETCH FIRST 1_000 ROWS ONLY"),
      "Underscores in numeric literals require Friendly SQL mode");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT * FROM nation LIMIT 9223372036854775808"),
      "Integer literal out of range");
}

TEST_F(PrestoParserTest, offset) {
  auto nationColumns = std::vector<std::string>{
      "n_nationkey", "n_name", "n_regionkey", "n_comment"};

  {
    auto matcher = matchScan()
                       .project()
                       .limit(5, std::numeric_limits<int64_t>::max())
                       .output(nationColumns);
    testSelect("SELECT * FROM nation OFFSET 5", matcher);
    // Underscores separate digits, as in other integer literals.
    testSelect("SELECT * FROM nation OFFSET 0_5", matcher);
  }

  {
    auto matcher = matchScan()
                       .project()
                       .limit(5, std::numeric_limits<int64_t>::max())
                       .limit(0, 10)
                       .output(nationColumns);
    testSelect("SELECT * FROM nation OFFSET 5 LIMIT 10", matcher);
    testSelect(
        "SELECT * FROM nation OFFSET 5 FETCH FIRST 10 ROWS ONLY", matcher);
  }

  {
    auto matcher = matchScan()
                       .project()
                       .limit(1, std::numeric_limits<int64_t>::max())
                       .output(nationColumns);
    testSelect("SELECT * FROM nation OFFSET 1", matcher);
  }

  {
    auto matcher = matchScan().project().output(nationColumns);
    testSelect("SELECT * FROM nation OFFSET 0", matcher);
  }

  {
    auto matcher = matchScan().sort({"n_name"}).project().output(nationColumns);
    testSelect("SELECT * FROM nation ORDER BY n_name OFFSET 0", matcher);
  }

  {
    auto matcher = matchScan().project().limit(0, 10).output(nationColumns);
    testSelect("SELECT * FROM nation OFFSET 0 LIMIT 10", matcher);
  }

  {
    auto matcher = matchScan().project().limit(0, 0).output(nationColumns);
    testSelect("SELECT * FROM nation OFFSET 0 LIMIT 0", matcher);
  }

  VELOX_ASSERT_THROW(
      parseStrictSql("SELECT * FROM nation OFFSET 0_5"),
      "Underscores in numeric literals require Friendly SQL mode");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT * FROM nation OFFSET 9223372036854775808"),
      "Integer literal out of range");
}

TEST_F(PrestoParserTest, use) {
  {
    auto statement = parseSql("USE my_schema");
    ASSERT_TRUE(statement->isUse());

    const auto* use = statement->as<UseStatement>();
    ASSERT_FALSE(use->catalog().has_value());
    ASSERT_EQ("my_schema", use->schema());
  }

  {
    auto statement = parseSql("USE my_catalog.my_schema");
    ASSERT_TRUE(statement->isUse());

    const auto* use = statement->as<UseStatement>();
    ASSERT_TRUE(use->catalog().has_value());
    ASSERT_EQ("my_catalog", use->catalog().value());
    ASSERT_EQ("my_schema", use->schema());
  }
}

TEST_F(PrestoParserTest, windowFunction) {
  // SQL standard default frame when ORDER BY is present without explicit frame
  // is RANGE UNBOUNDED PRECEDING to CURRENT ROW.
  testSelect(
      "SELECT n_name, row_number() OVER (ORDER BY n_nationkey) FROM nation",
      matchScan()
          .project({
              "n_name",
              "row_number() OVER (ORDER BY n_nationkey ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
          })
          .output());
}

TEST_F(PrestoParserTest, nestedWindowFunction) {
  connector_->addTable("t", ROW({"a", "b"}, {BIGINT(), BIGINT()}));

  // Window function nested in an arithmetic expression produces two project
  // nodes: the first computes the window function, the second applies the
  // scalar expression using a column reference to the window result.
  testSelect(
      "SELECT sum(a) OVER (PARTITION BY b) * 2 AS doubled FROM t",
      matchScan("t")
          .project({
              "a",
              "b",
              R"("$row_id")",
              "sum(a) OVER (PARTITION BY b) AS w",
          })
          .project({"w * 2"})
          .output({"doubled"}));

  // Multiple nested window functions with aliases.
  testSelect(
      "SELECT sum(a) OVER (PARTITION BY b) + 1 AS s, "
      "count(*) OVER () * 2 AS c FROM t",
      matchScan("t")
          .project({
              "a",
              "b",
              R"("$row_id")",
              "sum(a) OVER (PARTITION BY b) AS s",
              "count() OVER () AS c",
          })
          .project({"s + 1", "c * 2"})
          .output({"s", "c"}));

  // Mix of top-level and nested window functions. Only the nested window
  // (inside the multiply) is extracted into its own project. The top-level
  // window stays in the main project alongside the scalar expression.
  testSelect(
      "SELECT row_number() OVER (ORDER BY a) AS rn, "
      "sum(a) OVER (PARTITION BY b) * 2 AS doubled FROM t",
      matchScan("t")
          .project({
              "a",
              "b",
              R"("$row_id")",
              "sum(a) OVER (PARTITION BY b) AS w",
          })
          .project({
              "row_number() OVER (ORDER BY a ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
              "w * 2",
          })
          .output({"rn", "doubled"}));

  // Window function without alias in expression.
  testSelect(
      "SELECT b, sum(a) OVER (PARTITION BY b) * 2 FROM t",
      matchScan("t")
          .project({
              "a",
              "b",
              R"("$row_id")",
              "sum(a) OVER (PARTITION BY b) AS w",
          })
          .project({"b", "w * 2"})
          .output());
}

TEST_F(PrestoParserTest, rangeWindowFrame) {
  connector_->addTable("t", ROW({"a", "b"}, INTEGER()));

  // RANGE BETWEEN n PRECEDING AND n FOLLOWING over ASC ordering rewrites each
  // bound as a materialized boundary value of the ORDER BY type: 'a - n' for
  // PRECEDING, 'a + n' for FOLLOWING.
  testSelect(
      "SELECT a, sum(b) OVER (ORDER BY a RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t",
      matchScan("t")
          .project({
              "a",
              "sum(b) OVER (ORDER BY a ASC NULLS LAST RANGE BETWEEN minus(a, 1) PRECEDING AND plus(a, 2) FOLLOWING)",
          })
          .output());

  // DESC ordering flips the operator selection: PRECEDING uses plus, FOLLOWING
  // uses minus.
  testSelect(
      "SELECT a, sum(b) OVER (ORDER BY a DESC RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t",
      matchScan("t")
          .project({
              "a",
              "sum(b) OVER (ORDER BY a DESC NULLS LAST RANGE BETWEEN plus(a, 1) PRECEDING AND minus(a, 2) FOLLOWING)",
          })
          .output());

  // RANGE without offset bounds is left unchanged.
  testSelect(
      "SELECT a, sum(b) OVER (ORDER BY a RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
      matchScan("t")
          .project({
              "a",
              "sum(b) OVER (ORDER BY a ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
          })
          .output());

  // ROWS frames are not rewritten; the integer bound passes through.
  testSelect(
      "SELECT a, sum(b) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t",
      matchScan("t")
          .project({
              "a",
              "sum(b) OVER (ORDER BY a ASC NULLS LAST ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)",
          })
          .output());

  // RANGE + offset bound requires exactly one ORDER BY key.
  VELOX_ASSERT_THROW(
      parseSql(
          "SELECT a, sum(b) OVER (ORDER BY a, b RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t"),
      "RANGE frame with offset bound requires exactly one ORDER BY key");
}

TEST_F(PrestoParserTest, friendlySqlTrailingCommaSelect) {
  auto statement = makeParser().parse("SELECT 1, 2, FROM nation");
  ASSERT_TRUE(statement->isSelect());

  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseStrictSql("SELECT 1, 2, FROM nation"),
      "Trailing commas in SELECT list require Friendly SQL mode");

  // No trailing comma works in both modes.
  statement = parseStrictSql("SELECT 1, 2 FROM nation");
  ASSERT_TRUE(statement->isSelect());
}

TEST_F(PrestoParserTest, friendlySqlTrailingCommaWith) {
  auto statement = makeParser().parse(
      "WITH a AS (SELECT 1), b AS (SELECT 2), SELECT * FROM a, b");
  ASSERT_TRUE(statement->isSelect());

  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseStrictSql(
          "WITH a AS (SELECT 1), b AS (SELECT 2), SELECT * FROM a, b"),
      "Trailing commas in WITH clause require Friendly SQL mode");

  // No trailing comma works in both modes.
  statement = parseStrictSql(
      "WITH a AS (SELECT 1), b AS (SELECT 2) SELECT * FROM a, b");
  ASSERT_TRUE(statement->isSelect());

  // Commas inside subqueries don't count as trailing commas.
  statement = parseStrictSql("WITH a AS (SELECT 1, 2, 3) SELECT * FROM a");
  ASSERT_TRUE(statement->isSelect());
}

TEST_F(PrestoParserTest, friendlySqlTrailingCommaValues) {
  auto statement = makeParser().parse("VALUES 1, 2, 3,");
  ASSERT_TRUE(statement->isSelect());

  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseStrictSql("VALUES 1, 2, 3,"),
      "Trailing commas in VALUES clause require Friendly SQL mode");

  // No trailing comma works in both modes.
  statement = parseStrictSql("VALUES 1, 2, 3");
  ASSERT_TRUE(statement->isSelect());

  // Commas inside ROW expressions don't count as trailing commas.
  statement = parseStrictSql("VALUES ROW(1, 2), ROW(3, 4)");
  ASSERT_TRUE(statement->isSelect());
}

TEST_F(PrestoParserTest, friendlySqlFromFirst) {
  // FROM-first syntax works with Friendly SQL (default).
  auto statement = parseSql("FROM nation");
  ASSERT_TRUE(statement->isSelect());

  // With WHERE clause.
  statement = parseSql("FROM nation WHERE n_regionkey = 1");
  ASSERT_TRUE(statement->isSelect());

  // Rejected when Friendly SQL is disabled.
  AXIOM_EXPECT_PRESTO_SYNTAX_ERROR(
      parseStrictSql("FROM nation"),
      "FROM-first syntax requires Friendly SQL mode");
}

TEST_F(PrestoParserTest, syntaxErrorHasMessageTemplate) {
  try {
    parseSql("SELECT * FROM WHERE");
    ADD_FAILURE() << "Expected PrestoSqlError";
  } catch (const PrestoSqlError& e) {
    EXPECT_EQ(e.kind(), PrestoSqlErrorKind::kSyntax);
    EXPECT_FALSE(std::string_view(e.messageTemplate()).empty())
        << "ANTLR syntax errors must have a messageTemplate for Scuba grouping";
  }
}

TEST_F(PrestoParserTest, semanticErrorHasMessageTemplate) {
  try {
    parseSql("SELECT * FROM nonexistent_table_xyz");
    ADD_FAILURE() << "Expected PrestoSqlError";
  } catch (const PrestoSqlError& e) {
    EXPECT_EQ(e.kind(), PrestoSqlErrorKind::kSemantic);
    EXPECT_FALSE(std::string_view(e.messageTemplate()).empty())
        << "Semantic errors must have a messageTemplate for Scuba grouping";
    EXPECT_EQ(std::string(e.messageTemplate()), "Table not found: {}");
  }
}

// A name that refers to a catalog the session does not know fails with a
// semantic error naming the catalog.
TEST_F(PrestoParserTest, unknownCatalog) {
  for (const auto* sql : {
           "SELECT * FROM x.y.z",
           "SELECT * FROM x.information_schema.tables",
           "SHOW SCHEMAS FROM x",
           "SHOW TABLES FROM x.y",
           "CREATE SCHEMA x.y",
           "DROP SCHEMA x.y",
           "CALL x.y.p()",
       }) {
    SCOPED_TRACE(sql);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(parseSql(sql), "Catalog not found: x");
  }
}

// A catalog's information_schema relations are served by the system connector,
// so the name resolves there with the catalog carried in the schema.
TEST_F(PrestoParserTest, informationSchemaRoutesToSystemConnector) {
  // The schema names the catalog the relations describe.
  const auto matchInformationSchema = [&](const lp::LogicalPlanNodePtr& node) {
    const auto* scan = node->as<lp::TableScanNode>();
    EXPECT_EQ(scan->connectorId(), "system");
    EXPECT_EQ(scan->tableName().schema, "$info_schema@test");
    EXPECT_EQ(scan->tableName().table, "columns");
  };

  auto matcher = LogicalPlanMatcherBuilder()
                     .tableScan(matchInformationSchema)
                     .filter()
                     .project()
                     .output();

  // The catalog defaults to the session's when the name does not give one.
  testSelect(
      "SELECT column_name FROM information_schema.columns "
      "WHERE table_schema = 's' AND table_name = 't'",
      matcher);

  // A name that gives the catalog resolves the same way, in any case.
  testSelect(
      fmt::format(
          "SELECT column_name FROM {}.INFORMATION_SCHEMA.columns "
          "WHERE table_schema = 's' AND table_name = 't'",
          kConnectorId),
      matcher);
}

} // namespace
} // namespace axiom::sql::presto::test
