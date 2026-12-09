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

#include "axiom/logical_plan/ExprApi.h"
#include "axiom/sql/presto/tests/ExpectPrestoSqlError.h"
#include "axiom/sql/presto/tests/PrestoParserTestBase.h"

namespace axiom::sql::presto::test {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

namespace {

class SortParserTest : public PrestoParserTestBase {};

TEST_F(SortParserTest, basic) {
  {
    auto matcher = matchScan("nation")
                       .aggregate({"n_regionkey"}, {"count(1)"})
                       .sort({"count"})
                       .project({"n_regionkey"})
                       .output({"n_regionkey"});

    testSelect(
        "SELECT n_regionkey FROM nation GROUP BY 1 ORDER BY count(1)", matcher);
  }

  {
    auto matcher = matchScan("nation")
                       .aggregate({"n_regionkey"}, {"count(1)"})
                       .sort({"count"})
                       .output({"n_regionkey", "count"});

    testSelect(
        "SELECT n_regionkey, count(1) FROM nation GROUP BY 1 ORDER BY count(1)",
        matcher);

    testSelect(
        "SELECT n_regionkey, count(1) FROM nation GROUP BY 1 ORDER BY 2",
        matcher);

    testSelect(
        "SELECT n_regionkey, count(1) AS c FROM nation GROUP BY 1 ORDER BY c",
        matchScan("nation")
            .aggregate({"n_regionkey"}, {"count(1)"})
            .sort({"c"})
            .output({"n_regionkey", "c"}));
  }

  {
    auto matcher = matchScan("nation")
                       .aggregate({"n_regionkey"}, {"count(1)"})
                       .project({"n_regionkey", "count * 2 as x"})
                       .sort({"x"})
                       .output({"n_regionkey", "x"});

    testSelect(
        "SELECT n_regionkey, count(1) * 2 AS x FROM nation GROUP BY 1 ORDER BY 2",
        matcher);

    testSelect(
        "SELECT n_regionkey, count(1) * 2 AS x "
        "FROM nation "
        "GROUP BY 1 "
        "ORDER BY count(1) * 2",
        matcher);
  }

  {
    auto matcher =
        matchScan("nation")
            .aggregate({"n_regionkey"}, {"count(1)"})
            .project(
                {"n_regionkey", "count * 2 as doubled", "count * 3 as tripled"})
            .sort({"tripled"})
            .project({"n_regionkey", "doubled"})
            .output({"n_regionkey", "doubled"});

    testSelect(
        "SELECT n_regionkey, count(1) * 2 AS doubled "
        "FROM nation "
        "GROUP BY 1 "
        "ORDER BY count(1) * 3",
        matcher);
  }

  // Multiple sort keys with mixed directions.
  {
    auto matcher =
        matchScan("nation")
            .sort({"n_regionkey", "n_name desc"})
            .project()
            .output({"n_nationkey", "n_name", "n_regionkey", "n_comment"});

    testSelect(
        "SELECT * FROM nation ORDER BY n_regionkey, n_name DESC", matcher);
  }
}

TEST_F(SortParserTest, groupBy) {
  connector_->addTable("t", ROW({"a", "b"}, INTEGER()));

  {
    auto matcher = matchScan()
                       .aggregate({"a"}, {})
                       .project({"a as b"})
                       .sort({"b"})
                       .output({"b"});

    testSelect("SELECT a AS b FROM t GROUP BY a ORDER BY b", matcher);
  }

  {
    auto matcher = matchScan()
                       .aggregate({"a"}, {"sum(b)"})
                       .project({"a as b", "sum"})
                       .sort({"b"})
                       .output({"b", "sum"});

    testSelect("SELECT a AS b, sum(b) FROM t GROUP BY a ORDER BY b", matcher);
  }

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT a, sum(b) FROM t GROUP BY a ORDER BY b"),
      "Column must be an aggregate expression or appear in GROUP BY clause: b");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT a, sum(b) FROM t GROUP BY a ORDER BY 3"),
      "ORDER BY position is not in the select list: 3");

  // An aggregate in ORDER BY reads the input, not the output columns.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT a AS b FROM t GROUP BY a ORDER BY sum(b)"),
      "Invalid reference to output projection attribute from ORDER BY aggregation");
}

TEST_F(SortParserTest, nonSelectedColumn) {
  connector_->addTable("t", ROW({"a", "b", "c", "d", "e", "f"}, INTEGER()));

  // Base SELECT query with a mix of features:
  // - SELECT a as b: alias shadows original column name
  // - SELECT b + 1 as a: expression with alias that shadows another column
  // - SELECT c * d AS product: expression with explicit alias
  // - SELECT c + e as x: expression with new alias
  // The first PROJECT makes the SELECT list and the full schema visible so
  // ORDER BY can reference columns outside the SELECT list. The second PROJECT
  // trims back to just the SELECT list.
  const std::string baseSelect =
      "SELECT a as b, b + 1 as a, c * d AS product, c + e as x FROM t";

  auto testOrderBy = [&](const std::string& orderByClause,
                         const std::vector<std::string>& extraColumns,
                         const std::vector<std::string>& sortKeys) {
    std::vector<std::string> projections = {
        "a as b", "b + 1 as a", "c * d as product", "c + e as x"};
    projections.insert(
        projections.end(), extraColumns.begin(), extraColumns.end());

    auto builder = matchScan().project(projections).sort(sortKeys);

    if (!extraColumns.empty()) {
      builder.project({"b", "a", "product", "x"});
    }

    auto matcher = builder.output({"b", "a", "product", "x"});
    testSelect(baseSelect + " ORDER BY " + orderByClause, matcher);
  };

  testOrderBy("e", {"e"}, {"e"});
  testOrderBy("f", {"f"}, {"f"});
  testOrderBy("b", {}, {"b"});
  testOrderBy("x", {}, {"x"});
  testOrderBy("1", {}, {"b"});
  testOrderBy("3", {}, {"product"});
  testOrderBy("e, x, 1", {"e"}, {"e", "x", "b"});

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(baseSelect + " ORDER BY 5"), "is not in the select list");
}

TEST_F(SortParserTest, windowInOrderBy) {
  connector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  // A window nested in an ORDER BY expression that also appears in the SELECT
  // list: the sort key matches the SELECT item and reuses its window rather
  // than being re-added as an unresolvable nested-window projection. The window
  // is projected once, then the SELECT list, then the sort.
  testSelect(
      "SELECT a, a / sum(a) OVER () AS s FROM t ORDER BY a / sum(a) OVER () DESC",
      matchScan("t").project().project().sort().output({"a", "s"}));

  // The window appears only in the ORDER BY expression: it is widened into the
  // projection, sorted on, then trimmed back to the SELECT list.
  testSelect(
      "SELECT a FROM t ORDER BY a / sum(a) OVER () DESC",
      matchScan("t").project().project().sort().project().output({"a"}));

  // SELECT DISTINCT: a nested window in ORDER BY that repeats a SELECT item
  // sorts on the distinct output.
  testSelect(
      "SELECT DISTINCT a / sum(a) OVER () AS s FROM t ORDER BY a / sum(a) OVER ()",
      matchScan("t").project().project().aggregate().sort().output({"s"}));

  // SELECT DISTINCT rejects an ORDER BY expression not in the SELECT list.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT DISTINCT a AS s FROM t ORDER BY sum(a) OVER ()"),
      "For SELECT DISTINCT, ORDER BY expressions must be output expressions");
}

TEST_F(SortParserTest, ambiguousAlias) {
  connector_->addTable("t", ROW({"a", "b", "c"}, INTEGER()));

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT a as b, b FROM t ORDER BY b"), "Column is ambiguous");

  testSelect(
      "SELECT a as b, b FROM t ORDER BY c",
      matchScan()
          .project({"a as first_b", "b as second_b", "c"})
          .sort({"c"})
          .project({"first_b", "second_b"})
          .output({"b", "b"}));

  testSelect(
      "SELECT a as b, b FROM t ORDER BY 1",
      matchScan()
          .project({"a as first_b", "b as second_b"})
          .sort({"first_b"})
          .output({"b", "b"}));

  testSelect(
      "SELECT a as b, b FROM t ORDER BY 2",
      matchScan()
          .project({"a as first_b", "b as second_b"})
          .sort({"second_b"})
          .output({"b", "b"}));

  testSelect(
      "SELECT a as b FROM t ORDER BY b",
      matchScan().project({"a as b"}).sort({"b"}).output({"b"}));

  // SELECT entries that share an output name but project the same
  // expression are not ambiguous: ORDER BY on the shared name resolves to
  // the common expression. Works with a bare column, with a qualified
  // column, with an expression, and with duplicates mixed with unique
  // columns.
  testSelect(
      "SELECT a, a FROM t ORDER BY a",
      matchScan().project({"a", "a as a_0"}).sort({"a"}).output({"a", "a"}));

  testSelect(
      "SELECT t.a, t.a FROM t ORDER BY t.a",
      matchScan().project({"a", "a as a_0"}).sort({"a"}).output({"a", "a"}));

  testSelect(
      "SELECT a + 1, a + 1 FROM t ORDER BY a + 1",
      matchScan().project().sort().output());

  testSelect(
      "SELECT a, b, a FROM t ORDER BY a",
      matchScan()
          .project({"a", "b", "a as a_0"})
          .sort({"a"})
          .output({"a", "b", "a"}));
}

TEST_F(SortParserTest, star) {
  connector_->addTable("t", ROW({"a", "b", "c", "d", "e", "f"}, INTEGER()));

  testSelect(
      "SELECT * FROM t ORDER BY 1, 3, e, f, a + c",
      matchScan()
          .sort({"a", "c", "e", "f", "a + c"})
          .project()
          .output({"a", "b", "c", "d", "e", "f"}));
}

TEST_F(SortParserTest, starWithHiddenColumn) {
  connector_->addTable(
      "t", ROW({"a", "b"}, INTEGER()), ROW({"$path"}, VARCHAR()));

  lp::LogicalPlanNodePtr outputNode;
  testSelect(
      "SELECT * FROM t ORDER BY \"$path\"",
      matchScan()
          .sort({"\"$path\""})
          .project([&](const auto& node) { outputNode = node; })
          .output({"a", "b"}));
  ASSERT_THAT(
      outputNode->outputType()->names(),
      ::testing::Pointwise(::testing::Eq(), {"a", "b"}));
}

// A qualified sort key names one side of a join, so it resolves even when both
// sides contribute an output column of that name.
TEST_F(SortParserTest, qualifiedSortKeyWithDuplicateOutputNames) {
  connector_->addTable("t", ROW({"k", "v"}, INTEGER()));

  testSelect(
      "SELECT x.*, y.* FROM t x JOIN t y ON x.k = y.k "
      "ORDER BY x.v DESC",
      matchScan()
          .join(
              matchScan().build(),
              {"left_k",
               "left_v",
               "left_row_id",
               "right_k",
               "right_v",
               "right_row_id"})
          .project({"left_k", "left_v", "right_k", "right_v"})
          .sort({"left_v desc"})
          .output({"k", "v", "k", "v"}));
}

// An enclosing query can reference an output column whose name a sort key over
// a different expression also uses.
TEST_F(SortParserTest, sortKeyShadowsOutputName) {
  connector_->addTable("t", ROW({"k", "a"}, INTEGER()));

  testSelect(
      "SELECT a FROM ("
      "  SELECT v.a AS a FROM t u JOIN t v ON u.k = v.k ORDER BY u.a DESC)",
      matchScan()
          .join(
              matchScan().build(),
              {"left_k",
               "left_a",
               "left_row_id",
               "right_k",
               "right_a",
               "right_row_id"})
          .project({"right_a as out", "left_a as sortKey"})
          .sort({"sortKey desc"})
          .project({"out as trimmed"})
          .project({"trimmed"})
          .output({"a"}));
}

// Under SELECT DISTINCT a qualified sort key picks the side of the join it
// names, even though both sides contribute an output column of that name.
TEST_F(SortParserTest, distinctQualifiedSortKeyOnJoin) {
  connector_->addTable("t", ROW({"k", "v"}, INTEGER()));

  testSelect(
      "SELECT DISTINCT x.v AS xv, y.v AS yv FROM t x JOIN t y ON x.k = y.k "
      "ORDER BY y.v DESC",
      matchScan()
          .join(
              matchScan().build(),
              {"left_k",
               "left_v",
               "left_row_id",
               "right_k",
               "right_v",
               "right_row_id"})
          .project({"left_v as xv", "right_v as yv"})
          .aggregate({"xv", "yv"}, {})
          .sort({"yv desc"})
          .output({"xv", "yv"}));
}

TEST_F(SortParserTest, joinedTable) {
  testSelect(
      "SELECT n_name "
      "FROM nation, region "
      "WHERE n_regionkey = r_regionkey "
      "ORDER BY r_name",
      matchScan()
          .join(matchScan().build())
          .filter()
          .project({"n_name", "r_name"})
          .sort({"r_name"})
          .project({"n_name"})
          .output({"n_name"}));
}

TEST_F(SortParserTest, distinct) {
  connector_->addTable("t", ROW({"a", "b"}, INTEGER()));
  auto matcher =
      matchScan().project({"a"}).aggregate({"a"}, {}).sort({"a"}).output({"a"});

  testSelect("SELECT DISTINCT a FROM t ORDER BY a", matcher);
  testSelect("SELECT DISTINCT a FROM t ORDER BY 1", matcher);

  // A qualified sort key names a column of the relation the SELECT list reads
  // from, and matches the SELECT item whichever way that item is written.
  testSelect("SELECT DISTINCT t.a FROM t ORDER BY t.a", matcher);
  testSelect("SELECT DISTINCT a FROM t ORDER BY t.a", matcher);
  testSelect("SELECT DISTINCT t.a FROM t ORDER BY a", matcher);
  testSelect(
      "SELECT DISTINCT t.a AS z FROM t ORDER BY t.a",
      matchScan().project({"a"}).aggregate({"z"}, {}).sort({"z"}).output(
          {"z"}));

  // A sort key that reads an output alias matches the item with the same
  // expression once the alias is expanded.
  testSelect(
      "SELECT DISTINCT a * 2 AS b, a * 2 + 1 AS c FROM t ORDER BY b + 1",
      matchScan()
          .project({"a * 2 as b", "a * 2 + 1 as c"})
          .aggregate({"b", "c"}, {})
          .sort({"c"})
          .output({"b", "c"}));

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT DISTINCT a "
          "FROM (VALUES (1, 2), (3, 4)) AS t(a, b) "
          "ORDER BY b DESC"),
      "ORDER BY expressions must be output expressions");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT DISTINCT a + b "
          "FROM (VALUES (1, 2), (3, 4)) AS t(a, b) "
          "ORDER BY a DESC"),
      "ORDER BY expressions must be output expressions");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT DISTINCT a "
          "FROM (VALUES (1, 2), (3, 4)) AS t(a, b) "
          "ORDER BY 2 DESC"),
      "ORDER BY position is not in the select list: 2");

  // A negative value is a constant expression to sort by, not a position.
  parseSql(
      "SELECT a, b "
      "FROM (VALUES (1, 2), (3, 4)) AS t(a, b) "
      "ORDER BY -1");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT a + b "
          "FROM (VALUES (1, 2), (3, 4)) AS t(a, b) "
          "GROUP BY 1 "
          "ORDER BY a DESC"),
      "Column must be an aggregate expression or appear in GROUP BY clause: a");
}

// SELECT DISTINCT combined with GROUP BY and ORDER BY. The Sort node must
// land ABOVE the DISTINCT aggregate, and ORDER BY may reference only
// SELECT-list columns.
TEST_F(SortParserTest, distinctWithGroupBy) {
  connector_->addTable("t", ROW({"a", "b"}, INTEGER()));

  // ORDER BY a SELECT-list column.
  {
    auto matcher = matchScan("t")
                       .aggregate({"a"}, {"count(1)"})
                       .aggregate({"a", "count"}, {})
                       .sort({"a"})
                       .output({"a", "count"});

    testSelect(
        "SELECT DISTINCT a, COUNT(1) FROM t GROUP BY a ORDER BY a", matcher);
    testSelect(
        "SELECT DISTINCT a, COUNT(1) FROM t GROUP BY a ORDER BY 1", matcher);
    testSelect(
        "SELECT DISTINCT t.a, COUNT(1) FROM t GROUP BY t.a ORDER BY t.a",
        matcher);
  }

  // ORDER BY a column that is in GROUP BY but not in the SELECT list — must
  // fail because SELECT DISTINCT requires ORDER BY to reference SELECT-list
  // columns only.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT DISTINCT a FROM t GROUP BY a, b ORDER BY b"),
      "ORDER BY expressions must be output expressions");

  // ORDER BY ordinal beyond the SELECT list.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT DISTINCT a FROM t GROUP BY a, b ORDER BY 2"),
      "ORDER BY position is not in the select list: 2");
}

TEST_F(SortParserTest, distinctOrderByOriginalName) {
  connector_->addTable("t", ROW({"a", "b"}, INTEGER()));

  testSelect(
      "SELECT DISTINCT a AS id FROM t ORDER BY a",
      matchScan("t")
          .project({"a"})
          .aggregate({"id"}, {})
          .sort({"id"})
          .output({"id"}));

  testSelect(
      "SELECT DISTINCT a AS x, b AS y FROM t ORDER BY b",
      matchScan("t")
          .project({"a", "b"})
          .aggregate({"x", "y"}, {})
          .sort({"y"})
          .output({"x", "y"}));
}

TEST_F(SortParserTest, complexExpressionIdentity) {
  connector_->addTable("t", ROW({"a", "b", "c"}, INTEGER()));

  testSelect(
      "SELECT CASE WHEN a > 0 THEN b ELSE c END AS result "
      "FROM t "
      "ORDER BY result",
      matchScan()
          .project(
              {lp::Call("switch", lp::Col("a") > 0, lp::Col("b"), lp::Col("c"))
                   .as("result")})
          .sort({"result"})
          .output({"result"}));

  testSelect(
      "SELECT COALESCE(a, b) AS coalesced FROM t ORDER BY coalesced",
      matchScan()
          .project({"COALESCE(a, b) AS coalesced"})
          .sort({"coalesced"})
          .output({"coalesced"}));
}

TEST_F(SortParserTest, differentExpressions) {
  connector_->addTable("t", ROW({"a", "b", "c"}, INTEGER()));

  testSelect(
      "SELECT a + b AS ab_sum FROM t ORDER BY a + c",
      matchScan()
          .project({"a + b as ab_sum", "a + c as ac_sum"})
          .sort({"ac_sum"})
          .project({"ab_sum"})
          .output({"ab_sum"}));
}

// An ORDER BY expression that names an output alias reads the SELECT item's
// column. A computed item is projected below the sort key that reads it, so
// it is evaluated once.
TEST_F(SortParserTest, outputAliasInExpression) {
  connector_->addTable("t", ROW({"a"}, INTEGER()));
  connector_->addTable("t2", ROW({"a", "b"}, INTEGER()));

  testSelect(
      "SELECT a * 2 AS b FROM t ORDER BY b * -1",
      matchScan()
          .project({"a", "\"$row_id\"", "a * 2 as b"})
          .project({"b", "b * -1 as key"})
          .sort({"key"})
          .project({"b"})
          .output({"b"}));

  testSelect(
      "SELECT a * 2 AS b FROM t ORDER BY b",
      matchScan().project({"a * 2 as b"}).sort({"b"}).output({"b"}));

  // The alias names its item even when another item has the same expression.
  testSelect(
      "SELECT random() AS x, random() AS y FROM t ORDER BY y",
      matchScan()
          .project({"rand() as x", "rand() as y"})
          .sort({"y"})
          .output({"x", "y"}));

  testSelect(
      "SELECT a * -2 AS a FROM t ORDER BY a * -1",
      matchScan()
          .project({"a", "\"$row_id\"", "a * -2 as item"})
          .project({"item as output", "item * -1 as key"})
          .sort({"key"})
          .project({"output"})
          .output({"a"}));

  testSelect(
      "SELECT a AS b, a * -2 AS c FROM t ORDER BY b + c",
      matchScan()
          .project({"a", "\"$row_id\"", "a * -2 as c"})
          .project({"a as b", "c", "a + c as key"})
          .sort({"key"})
          .project({"b", "c"})
          .output({"b", "c"}));

  testSelect(
      "SELECT 1 AS x FROM t ORDER BY x + 1",
      matchScan()
          .project({"a", "\"$row_id\"", "1 as x"})
          .project({"x", "x + 1 as key"})
          .sort({"key"})
          .project({"x"})
          .output({"x"}));

  testSelect(
      "SELECT random() AS r FROM t ORDER BY r + 1",
      matchScan()
          .project({"a", "\"$row_id\"", "rand() as r"})
          .project({"r", "r + 1.0 as key"})
          .sort({"key"})
          .project({"r"})
          .output({"r"}));

  testSelect(
      "SELECT a, random() AS r FROM t GROUP BY a ORDER BY r + 1",
      matchScan()
          .aggregate({"a"}, {})
          .project({"a", "rand() as r"})
          .project({"a", "r", "r + 1.0 as key"})
          .sort({"key"})
          .project({"a", "r"})
          .output({"a", "r"}));

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT 1 AS a, a FROM t2 ORDER BY a + 1"),
      "Column is ambiguous");

  testSelect(
      "SELECT 1 AS a, a FROM t2 ORDER BY b + 1",
      matchScan()
          .project({"1 as alias", "a as col", "b + 1 as key"})
          .sort({"key"})
          .project({"alias", "col"})
          .output({"a", "a"}));
}

TEST_F(SortParserTest, union) {
  {
    auto matcher = matchScan()
                       .project({"n_name"})
                       .unionAll(matchScan().project({"r_name"}).build())
                       .sort({"n_name"})
                       .output({"n_name"});

    testSelect(
        "SELECT n_name FROM nation "
        "UNION ALL SELECT r_name FROM region "
        "ORDER BY n_name",
        matcher);

    testSelect(
        "SELECT n_name FROM nation "
        "UNION ALL SELECT r_name FROM region "
        "ORDER BY 1",
        matcher);
  }

  {
    auto matcher = matchScan()
                       .project({"n_name"})
                       .unionDistinct(matchScan().project({"r_name"}).build())
                       .sort({"n_name desc"})
                       .output({"n_name"});

    testSelect(
        "SELECT n_name FROM nation "
        "UNION SELECT r_name FROM region "
        "ORDER BY n_name DESC",
        matcher);
  }

  {
    auto matcher = matchScan()
                       .project({"n_name"})
                       .unionAll(matchScan().project({"r_name"}).build())
                       .unionAll(matchScan().project().build())
                       .sort({"n_name"})
                       .output({"n_name"});

    testSelect(
        "SELECT n_name FROM nation "
        "UNION ALL SELECT r_name FROM region "
        "UNION ALL SELECT n_name FROM nation "
        "ORDER BY 1",
        matcher);
  }

  // A set operation's output belongs to no relation. 't.k' is field 'k' of the
  // output column 't'. A leg's relation alias does not resolve, and a name the
  // first leg repeats is ambiguous.
  connector_->addTable("t", ROW({"k", "v"}, INTEGER()));
  connector_->addTable("u", ROW("y", INTEGER()));
  testSelect(
      "SELECT ROW(v AS k) AS t, k FROM t "
      "UNION ALL SELECT ROW(y AS k), y FROM u "
      "ORDER BY t.k",
      matchScan()
          .project({"row_constructor(v) AS t", "k"})
          .unionAll(matchScan().project({"row_constructor(y)", "y"}).build())
          .sort({"t.k"})
          .output({"t", "k"}));

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT n_name FROM nation n "
          "UNION ALL SELECT r_name FROM region "
          "ORDER BY n.n_name"),
      "Cannot resolve column: n");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT x.v, y.v FROM t x JOIN t y ON x.k = y.k "
          "UNION ALL SELECT k, v FROM t "
          "ORDER BY v"),
      "Column is ambiguous: v");
}

} // namespace
} // namespace axiom::sql::presto::test
