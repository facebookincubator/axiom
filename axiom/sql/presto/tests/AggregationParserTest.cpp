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
#include <fmt/ranges.h>
#include <numeric>
#include "axiom/sql/presto/tests/ExpectPrestoSqlError.h"
#include "axiom/sql/presto/tests/PrestoParserTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace axiom::sql::presto::test {

using namespace facebook::velox;
namespace lp = facebook::axiom::logical_plan;

namespace {

class AggregationParserTest : public PrestoParserTestBase {
 protected:
  // Adds table 'wide' with BIGINT columns c0 to c63 and returns their names.
  std::vector<std::string> addWideTable() {
    std::vector<std::string> names;
    names.reserve(64);
    for (int32_t i = 0; i < 64; ++i) {
      names.push_back(fmt::format("c{}", i));
    }
    connector_->addTable("wide", ROW(names, BIGINT()));
    return names;
  }
};

TEST_F(AggregationParserTest, countStar) {
  {
    auto matcher = matchScan().aggregate().output();

    testSelect("SELECT count(*) FROM nation", matcher);
    testSelect("SELECT count(1) FROM nation", matcher);

    testSelect("SELECT count(1) \"count\" FROM nation", matcher);
    testSelect("SELECT count(1) AS \"count\" FROM nation", matcher);
  }

  {
    // Global aggregation with HAVING clause.
    auto matcher = matchScan().aggregate().filter().output();
    testSelect("SELECT count(*) FROM nation HAVING count(*) > 100", matcher);
  }

  {
    // ORDER BY over a global aggregation: the sort key resolves to the
    // aggregate output, whether written as the aggregate expression, the
    // SELECT alias, or an ordinal.
    auto matcher = matchScan().aggregate().sort().output();
    testSelect("SELECT count(*) FROM nation ORDER BY count(*) DESC", matcher);
    testSelect("SELECT count(*) AS c FROM nation ORDER BY c DESC", matcher);
    testSelect("SELECT count(*) FROM nation ORDER BY 1", matcher);
  }

  {
    // HAVING and ORDER BY together over a global aggregation.
    auto matcher = matchScan().aggregate().filter().sort().output();
    testSelect(
        "SELECT count(*) FROM nation HAVING count(*) > 100 ORDER BY count(*)",
        matcher);
  }
}

// A window whose ORDER BY key is an aggregate and whose frame is a RANGE
// offset, over a GROUP BY.
TEST_F(AggregationParserTest, aggregateInWindowFrameBound) {
  testSelect(
      "SELECT count(*) OVER ("
      "         ORDER BY max(n_nationkey) "
      "         RANGE BETWEEN 5 PRECEDING AND CURRENT ROW) "
      "FROM nation GROUP BY n_regionkey",
      matchScan("nation").aggregate().project().output());
}

// HAVING is applied before the window functions, so a window nested in an
// expression aggregates only the rows HAVING keeps.
TEST_F(AggregationParserTest, havingBeforeWindow) {
  connector_->addTable("t", ROW({"a", "b"}, BIGINT()));

  testSelect(
      "SELECT a, count(*) / sum(count(*)) OVER (PARTITION BY a) "
      "FROM t GROUP BY a, b HAVING count(*) > 1",
      matchScan("t").aggregate().filter().project().project().output());
}

// On a scalar function, DISTINCT is ignored while FILTER and ORDER BY are
// rejected, matching Presto.
TEST_F(AggregationParserTest, modifiersOnScalarFunction) {
  connector_->addTable("t", ROW({"a", "k"}, {ARRAY(BIGINT()), BIGINT()}));

  // DISTINCT is ignored: flatten(DISTINCT array_agg(a)) is
  // flatten(array_agg(a)).
  testSelect(
      "SELECT flatten(DISTINCT array_agg(a)) FROM t GROUP BY k",
      matchScan("t").aggregate({"k"}, {"array_agg(a)"}).project().output());

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT flatten(array_agg(a)) FILTER (WHERE k > 0) FROM t GROUP BY k"),
      "Filter is only valid for aggregation functions");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT flatten(array_agg(a) ORDER BY max(k)) FROM t GROUP BY k"),
      "ORDER BY is only valid for aggregation functions");
}

TEST_F(AggregationParserTest, nestedAggregateRejected) {
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT sum(count(n_nationkey)) FROM nation"),
      "Cannot nest aggregations inside aggregation: sum");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT sum(count(n_nationkey)) FROM nation GROUP BY n_regionkey"),
      "Cannot nest aggregations inside aggregation: sum");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT * REPLACE (sum(count(n_nationkey)) AS n_nationkey) "
          "FROM nation GROUP BY n_nationkey, n_name, n_regionkey, n_comment"),
      "Cannot nest aggregations inside aggregation: sum");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT sum(abs(n_nationkey) + max(n_regionkey)) FROM nation"),
      "Cannot nest aggregations inside aggregation: sum");
}

// A scalar subquery whose body aggregates over only outer columns is
// lifted into the outer query.
TEST_F(AggregationParserTest, pureOuterAggregateLift) {
  // No-FROM body, fully unqualified outer reference.
  testSelect(
      "SELECT (SELECT max(n_nationkey)) FROM nation",
      matchScan()
          .aggregate({}, {"max(n_nationkey) FILTER (WHERE any_exists())"})
          .output());

  // Outer reference qualified with the outer alias, body has its own
  // FROM with non-overlapping column names.
  testSelect(
      "SELECT (SELECT count(t.n_nationkey) "
      "FROM (VALUES (1)) AS u(x) WHERE u.x > 0) "
      "FROM nation t",
      matchScan()
          .aggregate({}, {"count(n_nationkey) FILTER (WHERE any_exists())"})
          .output());

  // Outer-scope aggregate inside arithmetic resolves to the outer
  // scope.
  testSelect(
      "SELECT (SELECT max(t.n_nationkey) + 1 "
      "FROM (VALUES (1)) AS u(x)) "
      "FROM nation t",
      matchScan()
          .aggregate({}, {"max(n_nationkey) FILTER (WHERE any_exists())"})
          .project()
          .output());

  // Multiple outer-scope aggregates in one subquery expression all
  // resolve to the outer scope.
  testSelect(
      "SELECT (SELECT max(t.n_nationkey) - min(t.n_nationkey) "
      "FROM (VALUES (1)) AS u(x)) "
      "FROM nation t",
      matchScan()
          .aggregate(
              {},
              {"max(n_nationkey) FILTER (WHERE any_exists())",
               "min(n_nationkey) FILTER (WHERE any_exists())"})
          .project()
          .output());

  // Body WHERE composes with the lift: the EXISTS gate carries it.
  testSelect(
      "SELECT (SELECT max(t.n_nationkey) + 1 "
      "FROM (VALUES (1)) AS u(x) WHERE u.x > 0) "
      "FROM nation t",
      matchScan()
          .aggregate({}, {"max(n_nationkey) FILTER (WHERE any_exists())"})
          .project()
          .output());

  // A lifted aggregate in ORDER BY makes the block a global aggregation, so a
  // column it selects must be grouped.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT t.n_name FROM nation t ORDER BY (SELECT max(t.n_nationkey))"),
      "Column must be an aggregate expression or appear in GROUP BY clause: t.n_name");
}

// Aggregate references an inner-scope column, so lift does not fire
// and the outer block stays a Project.
TEST_F(AggregationParserTest, innerScopeAggregateNotLifted) {
  // Qualified with the inner alias.
  testSelect(
      "SELECT (SELECT max(inner_n.n_nationkey) FROM nation inner_n) "
      "FROM nation outer_n",
      matchScan().project().output());

  // Unqualified column present in both inner and outer FROM lists;
  // innermost-wins binds to the inner scope.
  testSelect(
      "SELECT (SELECT count(n_nationkey) FROM nation WHERE n_nationkey > 0) "
      "FROM nation",
      matchScan().project().output());

  // A dereference of an inner ROW column is not a qualified outer reference.
  connector_->addTable("struct_table", ROW("r", ROW("x", BIGINT())));
  testSelect(
      "SELECT (SELECT max(r.x) FROM struct_table) FROM nation",
      matchScan().project().output());

  // A correlation to a column unavailable after global aggregation is not
  // allowed, even when the subquery also contains an inner aggregate.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT count(*), "
          "(SELECT max(r.x) + t.n_nationkey FROM struct_table) "
          "FROM nation t"),
      "Cannot resolve column: t.n_nationkey");
}

// Outer-scope aggregate in shapes the lift does not handle is
// rejected at the parser layer: mixing inner- and outer-scope
// aggregates in one expression (ambiguous per spec), and two-level
// outer-scope binding (aggregate would bind to a grandparent scope).
TEST_F(AggregationParserTest, unsupportedOuterScopeAggregateRejected) {
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT (SELECT max(t.n_nationkey) + count(u.x) "
          "FROM (VALUES (1)) AS u(x)) "
          "FROM nation t"),
      "Outer-scope aggregate could not be lifted.");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT (SELECT (SELECT max(t.n_nationkey)) FROM region) "
          "FROM nation t"),
      "Outer-scope aggregate could not be lifted.");
}

// An aggregate in a WHERE predicate is rejected: an aggregate cannot appear in
// a filter.
TEST_F(AggregationParserTest, outerScopeAggregateInFilterRejected) {
  VELOX_ASSERT_THROW(
      parseSql(
          "SELECT * FROM nation WHERE n_nationkey = (SELECT max(n_nationkey))"),
      "Aggregate function is not allowed here");
}

TEST_F(AggregationParserTest, aggregateCoercions) {
  auto matcher = matchScan().aggregate().output();

  testSelect("SELECT corr(n_nationkey, 1.2) FROM nation", matcher);

  // A NULL filter is coerced to boolean.
  testSelect("SELECT count(*) FILTER (WHERE NULL) FROM nation", matcher);

  // An aggregate under a CASE whose only condition is NULL still makes the
  // query an aggregation.
  testSelect(
      "SELECT CASE WHEN NULL THEN count(*) END FROM nation",
      matchScan().aggregate().project().output());
}

TEST_F(AggregationParserTest, simpleGroupBy) {
  {
    auto matcher = matchScan().aggregate().output();

    testSelect("SELECT n_name, count(1) FROM nation GROUP BY 1", matcher);
    testSelect("SELECT n_name, count(1) FROM nation GROUP BY n_name", matcher);
  }

  {
    auto matcher = matchScan().aggregate().project().output();
    testSelect(
        "SELECT count(1) FROM nation GROUP BY n_name, n_regionkey", matcher);
  }

  // GROUP BY resolves against FROM columns, not SELECT aliases.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT n_name AS x FROM nation GROUP BY x"),
      "Cannot resolve column: x");

  // Field access on an aggregate result: 'max(x).y' projects the field 'y'
  // of the per-group max ROW.
  {
    connector_->addTable("t", ROW({"k", "x"}, {BIGINT(), ROW("y", BIGINT())}));
    testSelect(
        "SELECT MAX(x).y FROM t GROUP BY k",
        matchScan().aggregate().project().output());
  }

  // GROUP BY ordinal out of range.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT 1 GROUP BY 1, 2"),
      "GROUP BY position is not in the select list: 2");
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT 1 GROUP BY 0"),
      "GROUP BY position is not in the select list: 0");

  // Aggregate alias may shadow a GROUP BY key name.
  testSelect(
      "SELECT MAX(n_nationkey) AS n_nationkey FROM nation GROUP BY n_nationkey",
      matchScan()
          .aggregate({"n_nationkey"}, {"max(n_nationkey) AS m"})
          .project({"m AS n_nationkey"})
          .output());
}

// A negative value is a constant expression to group by, not a position.
TEST_F(AggregationParserTest, groupByNegativeConstant) {
  testSelect(
      "SELECT n_nationkey, COUNT(*) FROM nation GROUP BY n_nationkey, -1",
      matchScan()
          .aggregate({"n_nationkey", "-1"}, {"count(*) AS count"})
          .project()
          .output());
}

// GROUP BY ordinals with SELECT * and other expanding items.
TEST_F(AggregationParserTest, groupByOrdinalWithSelectStar) {
  testSelect(
      "SELECT * FROM nation GROUP BY 4, 3, 2, 1",
      matchScan()
          .aggregate({"n_comment", "n_regionkey", "n_name", "n_nationkey"}, {})
          .project()
          .output());

  testSelect(
      "SELECT n.* FROM nation n GROUP BY 4, 3, 2, 1",
      matchScan()
          .aggregate({"n_comment", "n_regionkey", "n_name", "n_nationkey"}, {})
          .project()
          .output());

  // Mixed: SELECT expr, *. Ordinals 2..5 map to expanded * columns.
  // The expression at ordinal 1 is not in GROUP BY and is projected on top.
  testSelect(
      "SELECT n_name || '_suffix', * FROM nation GROUP BY 2, 3, 4, 5",
      matchScan()
          .aggregate({"n_nationkey", "n_name", "n_regionkey", "n_comment"}, {})
          .project(
              {"concat(n_name, '_suffix')",
               "n_nationkey",
               "n_name",
               "n_regionkey",
               "n_comment"})
          .output());

  // SELECT COLUMNS(...) with ordinals — matches a subset of columns.
  testSelect(
      "SELECT COLUMNS('n_.*key') FROM nation GROUP BY 1, 2",
      matchScan().aggregate({"n_nationkey", "n_regionkey"}, {}).output());

  // GROUP BY ordinal out of range for expanded SELECT *.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT * FROM nation GROUP BY 1, 2, 3, 4, 5"),
      "GROUP BY position is not in the select list: 5");

  // GROUP BY ordinal out of range for SELECT COLUMNS(...).
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT COLUMNS('n_.*key') FROM nation GROUP BY 1, 2, 3"),
      "GROUP BY position is not in the select list: 3");

  // SELECT * EXCLUDE with ordinals. EXCLUDE removes n_name, leaving 3 columns:
  // n_nationkey(1), n_regionkey(2), n_comment(3).
  testSelect(
      "SELECT * EXCLUDE (n_name) FROM nation GROUP BY 1, 2, 3",
      matchScan()
          .aggregate({"n_nationkey", "n_regionkey", "n_comment"}, {})
          .output());

  // SELECT * REPLACE with ordinals. REPLACE substitutes n_name with
  // concat(n_name, '_x'). Ordinal 2 maps to the replaced expression.
  testSelect(
      "SELECT * REPLACE (n_name || '_x' AS n_name) FROM nation GROUP BY 1, 2, 3, 4",
      matchScan()
          .aggregate(
              {"n_nationkey",
               "concat(n_name, '_x')",
               "n_regionkey",
               "n_comment"},
              {})
          .output());
}

// A GROUP BY position names its SELECT item: the grouping key and every reader
// of the item read one value.
TEST_F(AggregationParserTest, groupByLateralAlias) {
  auto withNation = [](std::vector<std::string> columns) {
    std::vector<std::string> all{
        "n_nationkey", "n_name", "n_regionkey", "n_comment", "\"$row_id\""};
    all.insert(all.end(), columns.begin(), columns.end());
    return all;
  };

  // Both grouping keys read r, so r is computed below the aggregation.
  testSelect(
      "SELECT random() AS r, r + 1 AS s FROM nation GROUP BY 1, 2",
      matchScan()
          .project(withNation({"rand() as r"}))
          .aggregate({"r", "r + 1.0 as s"}, {})
          .output({"r", "s"}));

  // The grouping key and the aggregate's FILTER read j.
  testSelect(
      "SELECT n_regionkey + 1 AS j, count(*) FILTER (WHERE j > 2) AS c "
      "FROM nation GROUP BY 1",
      matchScan()
          .project(withNation({"n_regionkey + 1 as j"}))
          .aggregate({"j"}, {"count(*) FILTER (WHERE j > 2) as c"})
          .output({"j", "c"}));

  // j is read only by the grouping key k, so j itself is not grouped.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT n_regionkey + 1 AS j, j * 2 AS k FROM nation GROUP BY 2"),
      "Column must be an aggregate expression or appear in GROUP BY clause: n_regionkey");

  // A grouping key cannot read an aggregate, directly or through an alias.
  for (const auto* sql :
       {"SELECT sum(n_regionkey) AS s FROM nation GROUP BY 1",
        "SELECT sum(n_regionkey) AS s, s + 1 AS t FROM nation GROUP BY 2"}) {
    SCOPED_TRACE(sql);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(sql),
        "GROUP BY clause cannot contain aggregations or window functions");
  }

  // An aggregate cannot read another aggregate through an alias.
  VELOX_ASSERT_THROW(
      parseSql("SELECT sum(n_regionkey) AS s, max(s) FROM nation"),
      "Cannot nest an aggregate or a window function inside aggregation: max");
}
TEST_F(AggregationParserTest, groupingSets) {
  testSelect(
      "SELECT n_regionkey, count(1) FROM nation "
      "GROUP BY GROUPING SETS (n_regionkey, ())",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1) AS c"}, {{0}, {}})
          .project({"n_regionkey", "c"})
          .output());

  testSelect(
      "SELECT n_regionkey, n_name, count(1) FROM nation "
      "GROUP BY GROUPING SETS ((n_regionkey, n_name), (n_regionkey), ())",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"}, {"count(1) AS c"}, {{0, 1}, {0}, {}})
          .project({"n_regionkey", "n_name", "c"})
          .output());

  // Empty grouping set collapses to global aggregation.
  testSelect(
      "SELECT count(1) FROM nation "
      "GROUP BY GROUPING SETS (())",
      matchScan().aggregate({}, {"count(1)"}).output());

  // Test ordinals in GROUPING SETS: GROUPING SETS ((1, 2), (1))
  testSelect(
      "SELECT n_regionkey, n_name, count(1) FROM nation "
      "GROUP BY GROUPING SETS ((1, 2), (1))",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"}, {"count(1) AS c"}, {{0, 1}, {0}})
          .project({"n_regionkey", "n_name", "c"})
          .output());
}

TEST_F(AggregationParserTest, groupingFunction) {
  // The grouping-set id column is named "$grouping_set_id"; double-quote it so
  // DuckDB parses it as an identifier rather than a bind parameter.
  auto grouping = [](std::initializer_list<int64_t> bitmasks) {
    return fmt::format(
        "element_at([{}], \"$grouping_set_id\" + 1)", fmt::join(bitmasks, ","));
  };

  const parse::ParseOptions kIntegerLiterals{.parseIntegerAsBigint = false};

  // GROUPING() with two grouping sets.
  testSelect(
      "SELECT GROUPING(n_regionkey), count(1) FROM nation "
      "GROUP BY GROUPING SETS ((n_regionkey), ())",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1)"}, {{0}, {}})
          .project({grouping({0, 1}), "count"}, kIntegerLiterals)
          .output());

  // GROUPING() inside a window PARTITION BY is rewritten like GROUPING() in
  // the SELECT list.
  testSelect(
      "SELECT sum(sum(n_nationkey)) OVER (PARTITION BY GROUPING(n_regionkey)) "
      "FROM nation GROUP BY GROUPING SETS ((n_regionkey), ())",
      matchScan()
          .aggregate({"n_regionkey"}, {"sum(n_nationkey)"}, {{0}, {}})
          .project(
              {fmt::format(
                  "sum(sum) OVER (PARTITION BY {})", grouping({0, 1}))},
              kIntegerLiterals)
          .output());

  // GROUPING() inside a window ORDER BY is rewritten as well.
  testSelect(
      "SELECT sum(sum(n_nationkey)) OVER (ORDER BY GROUPING(n_regionkey)) "
      "FROM nation GROUP BY GROUPING SETS ((n_regionkey), ())",
      matchScan()
          .aggregate({"n_regionkey"}, {"sum(n_nationkey)"}, {{0}, {}})
          .project(
              {fmt::format("sum(sum) OVER (ORDER BY {})", grouping({0, 1}))},
              kIntegerLiterals)
          .output());

  // GROUPING() in ORDER BY can name a grouping key by its output alias, for a
  // key written as an expression or as a position.
  {
    // 'key' matches the grouping key; 'r' matches the SELECT item reading it.
    auto matcher = [&](const std::string& key, const std::string& r) {
      return matchScan()
          .aggregate({key}, {"count(1)"}, {{0}, {}})
          .project(
              {r, "count", fmt::format("{} as key", grouping({0, 1}))},
              kIntegerLiterals)
          .sort({"key"})
          .project({"r", "count"})
          .output({"r", "count"});
    };
    testSelect(
        "SELECT n_regionkey AS r, count(1) FROM nation "
        "GROUP BY GROUPING SETS ((n_regionkey), ()) ORDER BY GROUPING(r)",
        matcher("n_regionkey", "n_regionkey as r"));
    testSelect(
        "SELECT n_regionkey AS r, count(1) FROM nation "
        "GROUP BY GROUPING SETS ((1), ()) ORDER BY GROUPING(r)",
        matcher("n_regionkey as r", "r"));
  }

  // GROUPING() with two columns, three grouping sets.
  testSelect(
      "SELECT GROUPING(n_regionkey, n_name), count(1) FROM nation "
      "GROUP BY GROUPING SETS ((n_regionkey, n_name), (n_regionkey), ())",
      matchScan()
          .aggregate({"n_regionkey", "n_name"}, {"count(1)"}, {{0, 1}, {0}, {}})
          .project({grouping({0, 1, 3}), "count"}, kIntegerLiterals)
          .output());

  // GROUPING() in SELECT with other columns (ROLLUP).
  testSelect(
      "SELECT n_regionkey, n_name, GROUPING(n_regionkey, n_name), count(1) "
      "FROM nation GROUP BY ROLLUP(n_regionkey, n_name)",
      matchScan()
          .aggregate({"n_regionkey", "n_name"}, {"count(1)"}, {{0, 1}, {0}, {}})
          .project(
              {"n_regionkey", "n_name", grouping({0, 1, 3}), "count"},
              kIntegerLiterals)
          .output());

  // Two separate GROUPING() calls (CUBE).
  testSelect(
      "SELECT n_regionkey, n_name, GROUPING(n_regionkey), GROUPING(n_name), "
      "count(1) FROM nation GROUP BY CUBE(n_regionkey, n_name)",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"}, {"count(1)"}, {{0, 1}, {0}, {1}, {}})
          .project(
              {"n_regionkey",
               "n_name",
               grouping({0, 0, 1, 1}),
               grouping({0, 1, 0, 1}),
               "count"},
              kIntegerLiterals)
          .output());

  // GROUPING() with plain GROUP BY resolves to constant 0 (single set).
  testSelect(
      "SELECT n_regionkey, GROUPING(n_regionkey), count(1) "
      "FROM nation GROUP BY n_regionkey",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1)"})
          .project({"n_regionkey", "0", "count"})
          // A single grouping set yields INTEGER, like the multi-set form.
          .output(ROW(
              {{"n_regionkey", BIGINT()},
               {"expr", INTEGER()},
               {"count", BIGINT()}})));

  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT n_regionkey, GROUPING(n_name), count(1) "
          "FROM nation GROUP BY ROLLUP(n_regionkey)"),
      "Not a grouping column: n_name");

  // Duplicate columns are allowed.
  testSelect(
      "SELECT n_regionkey, GROUPING(n_regionkey, n_regionkey), count(1) "
      "FROM nation GROUP BY ROLLUP(n_regionkey)",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1)"}, {{0}, {}})
          .project({"n_regionkey", grouping({0, 3}), "count"}, kIntegerLiterals)
          .output());

  // Two columns with the same leaf name across a join stay distinct grouping
  // keys, one per grouping set.
  testSelect(
      "SELECT GROUPING(t.n_regionkey, u.n_regionkey), count(1) "
      "FROM nation t, nation u WHERE t.n_nationkey = u.n_nationkey "
      "GROUP BY GROUPING SETS ((t.n_regionkey), (u.n_regionkey))",
      matchScan("nation")
          .join(matchScan("nation").build())
          .filter()
          .aggregate({"n_regionkey", "n_regionkey_2"}, {"count(1)"}, {{0}, {1}})
          .project({grouping({1, 2}), "count"}, kIntegerLiterals)
          .output());

  // A qualified GROUPING() argument that is not a grouping key still fails.
  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT GROUPING(t.n_name), count(1) "
          "FROM nation t, nation u WHERE t.n_nationkey = u.n_nationkey "
          "GROUP BY GROUPING SETS ((t.n_regionkey), (u.n_regionkey))"),
      "Not a grouping column: n_name");

  // A struct-field deep qualifier resolves as a GROUPING() argument.
  connector_->addTable("s", ROW({"k", "x"}, {BIGINT(), ROW("y", BIGINT())}));
  testSelect(
      "SELECT GROUPING(s.x.y), count(1) FROM s "
      "GROUP BY GROUPING SETS ((s.x.y), ())",
      matchScan("s")
          .aggregate({"x.y"}, {"count(1)"}, {{0}, {}})
          .project({grouping({0, 1}), "count"}, kIntegerLiterals)
          .output());

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT n_regionkey, count(1) "
          "FROM nation "
          "WHERE GROUPING(n_regionkey) = 0 "
          "GROUP BY ROLLUP(n_regionkey)"),
      "not allowed in this context");

  // Multiple GROUPING() calls in WHERE.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT n_regionkey, n_name, count(1) "
          "FROM nation "
          "WHERE GROUPING(n_regionkey) = 0 OR GROUPING(n_name) = 1 "
          "GROUP BY ROLLUP(n_regionkey, n_name)"),
      "not allowed in this context");

  // Zero-arg GROUPING().
  VELOX_ASSERT_THROW(
      parseSelect(
          "SELECT n_regionkey, GROUPING(), count(1) "
          "FROM nation GROUP BY ROLLUP(n_regionkey)"),
      "GROUPING() requires at least one column argument");

  // GROUPING() inside aggregate arguments is rejected.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT sum(GROUPING(n_regionkey)) "
          "FROM nation GROUP BY ROLLUP(n_regionkey)"),
      "GROUPING() is not allowed in this context");

  // Qualified column reference.
  testSelect(
      "SELECT GROUPING(nation.n_regionkey), count(1) FROM nation "
      "GROUP BY GROUPING SETS ((n_regionkey), ())",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1)"}, {{0}, {}})
          .project({grouping({0, 1}), "count"}, kIntegerLiterals)
          .output());

  // GROUPING() in FILTER clause of aggregate.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT sum(n_regionkey) FILTER (WHERE GROUPING(n_regionkey) = 0), "
          "count(1) FROM nation GROUP BY ROLLUP(n_regionkey)"),
      "not allowed in this context");

  // GROUPING() in ORDER BY of aggregate.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT array_agg(n_name ORDER BY GROUPING(n_regionkey)), "
          "count(1) FROM nation GROUP BY ROLLUP(n_regionkey)"),
      "not allowed in this context");

  // GROUPING() without GROUP BY.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect("SELECT GROUPING(n_regionkey) FROM nation"),
      "not allowed in this context");

  // GROUPING() in standalone ORDER BY without GROUP BY.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT n_regionkey FROM nation ORDER BY GROUPING(n_regionkey)"),
      "not allowed in this context");

  // GROUPING() in JOIN ON.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSelect(
          "SELECT n_regionkey FROM nation n1 "
          "JOIN nation n2 ON GROUPING(n1.n_regionkey) = 0"),
      "not allowed in this context");

  // Past 31 columns the bitmask no longer fits in int32, so it becomes BIGINT.
  // Past 63 it does not fit at all.
  {
    const auto names = addWideTable();

    const auto query = [&](int32_t numColumns) {
      const auto columns = fmt::to_string(
          fmt::join(names.begin(), names.begin() + numColumns, ", "));
      return fmt::format(
          "SELECT GROUPING({0}), count(1) FROM wide "
          "GROUP BY GROUPING SETS (({0}), ())",
          columns);
    };

    std::vector<std::string> keys(names.begin(), names.begin() + 32);
    std::vector<int32_t> allKeys(keys.size());
    std::iota(allKeys.begin(), allKeys.end(), 0);

    // Expected literals parse as BIGINT, which is what the plan holds here.
    testSelect(
        query(32),
        matchScan("wide")
            .aggregate(keys, {"count(1)"}, {allKeys, {}})
            .project({grouping({0, (1LL << 32) - 1}), "count"})
            .output());

    VELOX_ASSERT_THROW(
        parseSelect(query(64)), "Too many GROUPING() column arguments");
  }
}

TEST_F(AggregationParserTest, rollup) {
  testSelect(
      "SELECT n_regionkey, n_name, count(1) FROM nation "
      "GROUP BY ROLLUP(n_regionkey, n_name)",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"}, {"count(1) AS c"}, {{0, 1}, {0}, {}})
          .project({"n_regionkey", "n_name", "c"})
          .output());

  testSelect(
      "SELECT n_regionkey, count(1) FROM nation "
      "GROUP BY ROLLUP(n_regionkey)",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1) AS c"}, {{0}, {}})
          .project({"n_regionkey", "c"})
          .output());
}

// The grouping-set id column is dropped before the query block's result, so
// DISTINCT or a set operation over it sees only the SELECT list's columns.
TEST_F(AggregationParserTest, groupingSetIdDropped) {
  testSelect(
      "SELECT DISTINCT n_regionkey, count(1) FROM nation "
      "GROUP BY GROUPING SETS ((n_regionkey), (n_regionkey))",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1) AS c"}, {{0}, {0}})
          .project({"n_regionkey", "c"})
          .distinct()
          .output());

  testSelect(
      "SELECT n_regionkey, count(1) FROM nation "
      "GROUP BY ROLLUP(n_regionkey) "
      "UNION ALL "
      "SELECT r_regionkey, count(1) FROM region "
      "GROUP BY r_regionkey",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1) AS c"}, {{0}, {}})
          .project({"n_regionkey", "c"})
          .unionAll(
              matchScan().aggregate({"r_regionkey"}, {"count(1)"}).build())
          .output());
}

TEST_F(AggregationParserTest, cube) {
  testSelect(
      "SELECT n_regionkey, n_name, count(1) FROM nation "
      "GROUP BY CUBE(n_regionkey, n_name)",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"},
              {"count(1) AS c"},
              {{0, 1}, {0}, {1}, {}})
          .project({"n_regionkey", "n_name", "c"})
          .output());

  testSelect(
      "SELECT n_regionkey, count(1) FROM nation "
      "GROUP BY CUBE(n_regionkey)",
      matchScan()
          .aggregate({"n_regionkey"}, {"count(1) AS c"}, {{0}, {}})
          .project({"n_regionkey", "c"})
          .output());
}

TEST_F(AggregationParserTest, mixedGroupByWithRollup) {
  testSelect(
      "SELECT n_regionkey, n_name, count(1) FROM nation "
      "GROUP BY n_regionkey, ROLLUP(n_name)",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"}, {"count(1) AS c"}, {{0, 1}, {0}})
          .project({"n_regionkey", "n_name", "c"})
          .output());
}

TEST_F(AggregationParserTest, groupingSetsOrdinalCaching) {
  testSelect(
      "SELECT n_regionkey, n_name, count(1) FROM nation "
      "GROUP BY GROUPING SETS ((1), (1, 2), (2))",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"}, {"count(1) AS c"}, {{0}, {0, 1}, {1}})
          .project({"n_regionkey", "n_name", "c"})
          .output());

  testSelect(
      "SELECT n_regionkey, n_name, count(1) FROM nation "
      "GROUP BY ROLLUP(1, 2)",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"}, {"count(1) AS c"}, {{0, 1}, {0}, {}})
          .project({"n_regionkey", "n_name", "c"})
          .output());

  testSelect(
      "SELECT n_regionkey, n_name, count(1) FROM nation "
      "GROUP BY CUBE(1, 2)",
      matchScan()
          .aggregate(
              {"n_regionkey", "n_name"},
              {"count(1) AS c"},
              {{0, 1}, {0}, {1}, {}})
          .project({"n_regionkey", "n_name", "c"})
          .output());
}

TEST_F(AggregationParserTest, groupingSetsSubqueryOrdinal) {
  lp::AggregateNodePtr agg;
  auto matcher =
      matchScan()
          .aggregate([&](const auto& node) {
            agg = std::dynamic_pointer_cast<const lp::AggregateNode>(node);
          })
          .aliases({"s", std::nullopt, "c"})
          .project({"s", "n_name", "c"})
          .output();

  testSelect(
      "SELECT (SELECT 1), n_name, count(1) FROM nation "
      "GROUP BY GROUPING SETS ((1), (1, 2))",
      matcher);
  ASSERT_TRUE(agg != nullptr);
  EXPECT_THAT(
      agg->groupingSets(),
      testing::ElementsAre(
          testing::ElementsAre(0), testing::ElementsAre(0, 1)));
}

// A GROUP BY expands to at most 65,535 grouping sets. The count is the product
// over its elements: 1 for plain keys, n + 1 for ROLLUP, 2^n for CUBE and the
// number of sets for GROUPING SETS.
TEST_F(AggregationParserTest, groupingSetLimit) {
  const auto names = addWideTable();

  const auto columns = [&](int32_t begin, int32_t end) {
    return fmt::to_string(
        fmt::join(names.begin() + begin, names.begin() + end, ", "));
  };
  const auto query = [](std::string_view groupBy) {
    return fmt::format("SELECT count(1) FROM wide GROUP BY {}", groupBy);
  };

  lp::AggregateNodePtr agg;
  auto matcher =
      matchScan("wide")
          .aggregate([&](const auto& node) {
            agg = std::dynamic_pointer_cast<const lp::AggregateNode>(node);
          })
          .project({"count"})
          .output();

  const std::vector<std::pair<std::string, uint64_t>> withinLimit = {
      {fmt::format("CUBE({})", columns(0, 15)), 32'768},
      {fmt::format("c15, CUBE({})", columns(0, 15)), 32'768},
      {fmt::format(
           "GROUPING SETS ((c0), (c1), (c2)), CUBE({})", columns(0, 14)),
       49'152},
      {fmt::format(
           "ROLLUP(c0, c1), ROLLUP({}), CUBE({})",
           columns(2, 6),
           columns(6, 18)),
       61'440},
  };
  for (const auto& [groupBy, numGroupingSets] : withinLimit) {
    SCOPED_TRACE(groupBy);
    agg = nullptr;
    testSelect(query(groupBy), matcher);
    ASSERT_TRUE(agg != nullptr);
    EXPECT_THAT(agg->groupingSets(), testing::SizeIs(numGroupingSets));
  }

  const std::vector<std::pair<std::string, uint64_t>> overLimit = {
      {fmt::format("CUBE({})", columns(0, 16)), 65'536},
      {fmt::format("ROLLUP(c0, c1, c2), CUBE({})", columns(3, 17)), 65'536},
      {fmt::format(
           "GROUPING SETS ((c0), (c1), (c2), (c3)), CUBE({})", columns(0, 14)),
       65'536},
      // Duplicates count before GROUP BY DISTINCT removes them.
      {fmt::format("DISTINCT CUBE({}), CUBE(c0)", columns(0, 15)), 65'536},
  };
  for (const auto& [groupBy, numGroupingSets] : overLimit) {
    SCOPED_TRACE(groupBy);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(query(groupBy)),
        fmt::format(
            "GROUP BY exceeds the maximum number of grouping sets: {} vs 65535",
            numGroupingSets));
  }

  // A CUBE over 64 or more columns, or a product of 2^64 or more.
  for (const auto& groupBy :
       {fmt::format("CUBE({})", columns(0, 64)),
        fmt::format("CUBE({}), CUBE({})", columns(0, 40), columns(40, 64))}) {
    SCOPED_TRACE(groupBy);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(query(groupBy)),
        "GROUP BY exceeds the maximum number of grouping sets: at least 2^64 "
        "vs 65535");
  }
}

TEST_F(AggregationParserTest, groupByDistinct) {
  // GROUP BY DISTINCT collapses all-identical sets to regular GROUP BY.
  // (a, b), (b, a), (a, b) are identical (order-insensitive) → single set.
  {
    auto matcher = matchScan()
                       .aggregate({"n_regionkey", "n_name"}, {"count(1)"}, {})
                       .output();
    testSelect(
        "SELECT n_regionkey, n_name, count(1) FROM nation "
        "GROUP BY DISTINCT GROUPING SETS "
        "((n_regionkey, n_name), (n_name, n_regionkey), (n_regionkey, n_name))",
        matcher);
  }

  // GROUP BY DISTINCT with two genuinely different sets preserves them.
  {
    auto matcher =
        matchScan()
            .aggregate({"n_regionkey", "n_name"}, {"count(1) AS c"}, {{0}, {1}})
            .project({"n_regionkey", "n_name", "c"})
            .output();
    testSelect(
        "SELECT n_regionkey, n_name, count(1) FROM nation "
        "GROUP BY DISTINCT GROUPING SETS "
        "((n_regionkey), (n_name), (n_regionkey))",
        matcher);
  }

  // Key dedup within sets + DISTINCT across sets collapse to regular GROUP BY.
  {
    auto matcher = matchScan()
                       .aggregate({"n_name", "n_regionkey"}, {"count(1)"}, {})
                       .output();
    testSelect(
        "SELECT n_name, n_regionkey, count(1) FROM nation "
        "GROUP BY DISTINCT GROUPING SETS "
        "((n_name, n_regionkey, n_name), (n_regionkey, n_name, n_regionkey))",
        matcher);
  }

  // Empty grouping set with DISTINCT collapses to global aggregation.
  testSelect(
      "SELECT count(1) FROM nation "
      "GROUP BY DISTINCT GROUPING SETS (())",
      matchScan().aggregate({}, {"count(1)"}).output());
}

TEST_F(AggregationParserTest, groupingSetsDedup) {
  // All identical grouping sets are preserved without DISTINCT.
  // The optimizer may collapse them as an optimization.
  {
    auto matcher = matchScan()
                       .aggregate(
                           {"n_regionkey", "n_name"},
                           {"count(1) AS c"},
                           {{0, 1}, {1, 0}, {0, 1}})
                       .project({"n_regionkey", "n_name", "c"})
                       .output();
    testSelect(
        "SELECT n_regionkey, n_name, count(1) FROM nation "
        "GROUP BY GROUPING SETS "
        "((n_regionkey, n_name), (n_name, n_regionkey), (n_regionkey, n_name))",
        matcher);
  }

  // Multiple distinct sets with duplicates — preserved per SQL standard.
  {
    auto matcher =
        matchScan()
            .aggregate(
                {"n_regionkey", "n_name"}, {"count(1) AS c"}, {{0}, {1}, {0}})
            .project({"n_regionkey", "n_name", "c"})
            .output();
    testSelect(
        "SELECT n_regionkey, n_name, count(1) FROM nation "
        "GROUP BY GROUPING SETS ((n_regionkey), (n_name), (n_regionkey))",
        matcher);
  }

  // Duplicate keys within a single grouping set are deduplicated.
  // (n_regionkey, n_regionkey) → (n_regionkey), single set → regular GROUP BY.
  {
    auto matcher =
        matchScan().aggregate({"n_regionkey"}, {"count(1)"}, {}).output();
    testSelect(
        "SELECT n_regionkey, count(1) FROM nation "
        "GROUP BY GROUPING SETS ((n_regionkey, n_regionkey))",
        matcher);
  }
}

// Function names are case-insensitive, so how a call is spelled does not
// change the expression it denotes.
TEST_F(AggregationParserTest, functionNameCase) {
  // A SELECT expression matches a grouping key spelled differently.
  testSelect(
      "SELECT SUBSTR(n_name, 1, 2), count(1) "
      "FROM nation GROUP BY substr(n_name, 1, 2)",
      matchScan().aggregate().output());

  // Two spellings of one aggregate are computed once.
  testSelect(
      "SELECT SUM(DISTINCT n_nationkey), sum(DISTINCT n_nationkey) "
      "FROM nation GROUP BY n_regionkey",
      matchScan()
          .aggregate({"n_regionkey"}, {"sum(distinct n_nationkey)"})
          .project()
          .output());
}

TEST_F(AggregationParserTest, distinct) {
  {
    auto matcher = matchScan().project().distinct().output();
    testSelect("SELECT DISTINCT n_regionkey FROM nation", matcher);
    testSelect(
        "SELECT DISTINCT n_regionkey, length(n_name) FROM nation", matcher);
  }

  {
    auto matcher = matchScan().aggregate().project().distinct().output();
    testSelect(
        "SELECT DISTINCT count(1) FROM nation GROUP BY n_regionkey", matcher);
  }

  {
    auto matcher = matchScan().project().distinct().output();
    testSelect("SELECT DISTINCT * FROM nation", matcher);
  }
}

TEST_F(AggregationParserTest, groupingKeyExpr) {
  {
    auto matcher = matchScan().aggregate().project().output();

    testSelect(
        "SELECT n_name, count(1), length(n_name) FROM nation GROUP BY 1",
        matcher);
  }

  {
    auto matcher = matchScan().aggregate().output();
    testSelect(
        "SELECT substr(n_name, 1, 2), count(1) FROM nation GROUP BY 1",
        matcher);

    testSelect(
        "SELECT r_regionkey IN (SELECT n_regionkey FROM nation), count(1) "
        "FROM region GROUP BY 1",
        matcher);
  }

  {
    auto matcher = matchScan().aggregate().project().output();
    testSelect(
        "SELECT count(1) FROM nation GROUP BY substr(n_name, 1, 2)", matcher);
  }
}

// A scalar subquery appearing in both the SELECT list and the GROUP BY clause
// must plan successfully when the SELECT expression matches the grouping key.
TEST_F(AggregationParserTest, scalarSubqueryRepeatedInSelectAndGroupBy) {
  connector_->addTable("t", ROW("a", INTEGER()));
  connector_->addTable("u", ROW("b", INTEGER()));

  auto matcher = matchScan().aggregate().output();
  testSelect(
      "SELECT COALESCE(t.a, (SELECT b FROM u)) "
      "FROM t "
      "GROUP BY COALESCE(t.a, (SELECT b FROM u))",
      matcher);
}

TEST_F(AggregationParserTest, correlatedSubqueryWithGroupBy) {
  connector_->addTable("t", ROW("x", INTEGER()));
  connector_->addTable("u", ROW("x", INTEGER()));
  SCOPE_EXIT {
    connector_->dropTablesIfExists({"t", "u"});
  };

  // Both tables call the column 'x', so the join generates a name for u's.
  // Capturing it as 'ux' lets the grouping key be asserted without naming it.
  const auto scanJoinAggregate = [] {
    return matchScan("t")
        .join(matchScan("u").build(), {"tx", "t_row_id", "ux", "u_row_id"})
        .aggregate({"ux"}, {});
  };

  // A correlation to a grouping key resolves in SELECT, HAVING and ORDER BY.
  testSelect(
      "SELECT (SELECT 1 WHERE u.x = 1) FROM t, u GROUP BY u.x",
      scanJoinAggregate().project().output());
  testSelect(
      "SELECT u.x FROM t, u GROUP BY u.x HAVING (SELECT u.x) = 1",
      scanJoinAggregate().filter().output());
  testSelect(
      "SELECT u.x FROM t, u GROUP BY u.x ORDER BY (SELECT u.x)",
      scanJoinAggregate().project().sort().project().output());

  // Both columns are grouping keys, so the bare name is ambiguous while each
  // alias still names one column. The correlation resolves through the alias.
  testSelect(
      "SELECT (SELECT 1 WHERE u.x = 1) FROM t, u GROUP BY t.x, u.x",
      matchScan("t")
          .join(matchScan("u").build(), {"tx", "t_row_id", "ux", "u_row_id"})
          .aggregate({"tx", "ux"}, {})
          .project()
          .output());

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT x FROM t, u GROUP BY t.x, u.x"),
      "Column is ambiguous: x");

  // A correlation to a column that is neither a grouping key nor an aggregate
  // is not allowed.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT (SELECT 1 WHERE t.x = 1) FROM t, u GROUP BY u.x"),
      "Cannot resolve column: t.x");
}

TEST_F(AggregationParserTest, subqueryEvaluatedByAggregation) {
  connector_->addTable("t", ROW("x", INTEGER()));
  connector_->addTable("u", ROW("x", INTEGER()));
  SCOPE_EXIT {
    connector_->dropTablesIfExists({"t", "u"});
  };

  // An aggregate's argument is evaluated by the aggregation, over its input,
  // so a correlation there reaches the join's columns.
  testSelect(
      "SELECT sum((SELECT u.x)) FROM t, u GROUP BY u.x",
      matchScan("t")
          .join(matchScan("u").build())
          .aggregate()
          .project()
          .output());

  // So is a grouping key, including one reached by ordinal.
  testSelect(
      "SELECT (SELECT 1 WHERE u.x = 1) FROM t, u GROUP BY 1",
      matchScan("t").join(matchScan("u").build()).aggregate().output());

  // A subquery that is only part of a grouping key is not itself a grouping
  // key, so SELECT cannot read it.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT (SELECT u.x) FROM t, u GROUP BY (SELECT u.x) + 1"),
      "Cannot resolve column: u.x");
}

TEST_F(AggregationParserTest, subqueryGroupingKeyOutputName) {
  connector_->addTable("t", ROW("x", INTEGER()));
  connector_->addTable("u", ROW("y", INTEGER()));
  SCOPE_EXIT {
    connector_->dropTablesIfExists({"t", "u"});
  };

  // A subquery grouping key is named after the column it selects, both when
  // the subquery is planned for the key and when the same one is read again
  // above the aggregation.
  testSelect(
      "SELECT (SELECT count(*) AS c FROM u) FROM t GROUP BY 1",
      matchScan("t").aggregate().output({"c"}));
  // Both occurrences are one key, fanned back out to two columns, and the
  // generated names they take are not asserted here.
  testSelect(
      "SELECT (SELECT count(*) AS c FROM u), (SELECT count(*) AS c FROM u) "
      "FROM t GROUP BY 1, 2",
      matchScan("t").aggregate().project().output({"c", "c"}));
}

TEST_F(AggregationParserTest, having) {
  auto matcher = matchScan().aggregate().filter().project().output();

  // HAVING with aggregate expression over a non-selected column.
  testSelect(
      "SELECT n_name FROM nation GROUP BY 1 HAVING sum(length(n_comment)) > 10",
      matcher);

  // HAVING referencing a grouping key.
  testSelect(
      "SELECT n_regionkey, count(*) FROM nation GROUP BY 1 HAVING n_regionkey > 2",
      matchScan().aggregate().filter().output());

  // HAVING referencing both a grouping key and an aggregate.
  testSelect(
      "SELECT n_regionkey, count(*) FROM nation GROUP BY 1 HAVING n_regionkey > count(*)",
      matchScan().aggregate().filter().output());

  // HAVING with count(*) not in SELECT.
  testSelect(
      "SELECT n_name FROM nation GROUP BY 1 HAVING count(*) > 5", matcher);

  // HAVING cannot reference SELECT aliases.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT sum(n_regionkey) AS s FROM nation HAVING s > 10"),
      "Cannot resolve column: s");

  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT n_regionkey AS k, count(*) FROM nation GROUP BY 1 HAVING k > 2"),
      "Cannot resolve column: k");

  // HAVING cannot reference non-grouped columns.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT n_regionkey FROM nation GROUP BY 1 HAVING n_comment = 'x'"),
      "Column must be an aggregate expression or appear in GROUP BY clause: n_comment");

  // HAVING with alias-on-aggregate shadowing a FROM column must not silently
  // resolve to the aggregate. 'n_regionkey' in HAVING refers to the FROM
  // column, which is not a grouping key ('n_regionkey + 1' is).
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT n_regionkey + 1, count(*) AS n_regionkey FROM nation "
          "GROUP BY 1 HAVING n_regionkey > 10"),
      "Column must be an aggregate expression or appear in GROUP BY clause: n_regionkey");

  // HAVING with alias-on-grouping-key shadowing a FROM column must not
  // silently resolve to the grouping key. 'n_nationkey' in HAVING refers to
  // the FROM column, which is not a grouping key ('n_regionkey' is).
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql(
          "SELECT n_regionkey AS n_nationkey, count(*) FROM nation "
          "GROUP BY 1 HAVING n_nationkey > 10"),
      "Column must be an aggregate expression or appear in GROUP BY clause: n_nationkey");
}

// In an aggregated query, a column that is neither a grouping key nor inside
// an aggregate is an error, even when an aggregate, a grouping key or a
// generated aggregate name carries its name.
TEST_F(AggregationParserTest, nonGroupedColumn) {
  // Each query reads n_name, a column that is neither grouped nor aggregated,
  // directly or inside a correlated subquery.
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"SELECT n_regionkey, n_name, count(*) FROM nation GROUP BY 1",
       "Column must be an aggregate expression or appear in GROUP BY clause: "
       "n_name"},
      // Aggregate alias.
      {"SELECT sum(n_regionkey) AS n_name, n_name FROM nation",
       "Column must be an aggregate expression or appear in GROUP BY clause: "
       "n_name"},
      {"SELECT n_regionkey, sum(n_nationkey) AS n_name, n_name FROM nation "
       "GROUP BY 1",
       "Column must be an aggregate expression or appear in GROUP BY clause: "
       "n_name"},
      // Grouping key alias.
      {"SELECT n_regionkey AS n_name, n_name FROM nation GROUP BY 1",
       "Column must be an aggregate expression or appear in GROUP BY clause: "
       "n_name"},
      {"SELECT n_regionkey, count(*) FROM nation GROUP BY 1 ORDER BY n_name",
       "Column must be an aggregate expression or appear in GROUP BY clause: "
       "n_name"},
      {"SELECT sum(n_regionkey) AS n_name, (SELECT n_name) FROM nation",
       "Cannot resolve column: n_name"},
      {"SELECT n_regionkey AS n_name, (SELECT n_name) FROM nation GROUP BY 1",
       "Cannot resolve column: n_name"},
      // Inside a lambda body.
      {"SELECT sum(n_regionkey) AS n_name, "
       "transform(array[1], x -> concat(n_name, 'x')) FROM nation",
       "Column must be an aggregate expression or appear in GROUP BY clause: "
       "n_name"},
  };
  for (const auto& [sql, error] : cases) {
    SCOPED_TRACE(sql);
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(parseSql(sql), error);
  }

  // Generated aggregate name.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT count(*), count FROM (VALUES (1, 2)) AS t(a, count)"),
      "Column must be an aggregate expression or appear in GROUP BY clause: "
      "count");
}

// An aggregate in HAVING forms a global aggregation on its own.
TEST_F(AggregationParserTest, havingWithoutGroupBy) {
  testSelect(
      "SELECT 1 FROM nation HAVING sum(n_regionkey) > 100",
      matchScan()
          .aggregate({}, {"sum(n_regionkey)"})
          .filter("sum > 100")
          .project({"1"})
          .output());

  // The aggregate carries a FILTER clause.
  testSelect(
      "SELECT 1 FROM nation HAVING count(*) FILTER (WHERE n_regionkey = 1) > 0",
      matchScan()
          .aggregate({}, {"count() FILTER (WHERE n_regionkey = 1)"})
          .filter("count > 0")
          .project({"1"})
          .output());

  // HAVING makes the query an aggregation, so a bare column is not selectable.
  AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
      parseSql("SELECT n_name FROM nation HAVING sum(n_regionkey) > 10"),
      "Column must be an aggregate expression or appear in GROUP BY clause: n_name");
}

// HAVING with no aggregate anywhere filters rows like WHERE.
TEST_F(AggregationParserTest, havingWithoutGroupByOrAggregate) {
  testSelect(
      "SELECT n_name FROM nation HAVING n_regionkey > 2",
      matchScan().filter("n_regionkey > 2").project({"n_name"}).output());

  // The predicate applies before DISTINCT.
  testSelect(
      "SELECT DISTINCT n_name FROM nation HAVING n_regionkey > 2",
      matchScan()
          .filter("n_regionkey > 2")
          .project({"n_name"})
          .distinct()
          .output());
}

// An aggregate in ORDER BY forms a global aggregation on its own.
TEST_F(AggregationParserTest, orderByAggregateWithoutGroupBy) {
  testSelect(
      "SELECT 1 AS x FROM nation ORDER BY sum(n_regionkey)",
      matchScan()
          .aggregate({}, {"sum(n_regionkey)"})
          .project({"1", "sum"})
          .sort({"sum"})
          .project({"x"})
          .output());
}

TEST_F(AggregationParserTest, scalarOverAgg) {
  auto matcher = matchScan().aggregate().project().output();

  testSelect(
      "SELECT sum(n_regionkey) + count(1), avg(length(n_name)) * 0.3 "
      "FROM nation",
      matcher);

  testSelect(
      "SELECT n_regionkey, sum(n_nationkey) + count(1), avg(length(n_name)) * 0.3 "
      "FROM nation "
      "GROUP BY 1",
      matcher);
}

TEST_F(AggregationParserTest, aggregateOptions) {
  lp::AggregateNodePtr agg;
  auto matcher =
      matchScan()
          .aggregate([&](const auto& node) {
            agg = std::dynamic_pointer_cast<const lp::AggregateNode>(node);
          })
          .output();

  testSelect("SELECT array_agg(distinct n_regionkey) FROM nation", matcher);
  ASSERT_TRUE(agg != nullptr);
  ASSERT_EQ(1, agg->aggregates().size());
  ASSERT_TRUE(agg->aggregateAt(0)->isDistinct());
  ASSERT_TRUE(agg->aggregateAt(0)->filter() == nullptr);
  ASSERT_EQ(0, agg->aggregateAt(0)->ordering().size());

  testSelect(
      "SELECT array_agg(n_nationkey ORDER BY n_regionkey) FROM nation",
      matcher);
  ASSERT_TRUE(agg != nullptr);
  ASSERT_EQ(1, agg->aggregates().size());
  ASSERT_FALSE(agg->aggregateAt(0)->isDistinct());
  ASSERT_TRUE(agg->aggregateAt(0)->filter() == nullptr);
  ASSERT_EQ(1, agg->aggregateAt(0)->ordering().size());

  testSelect(
      "SELECT array_agg(n_nationkey) FILTER (WHERE n_regionkey = 1) FROM nation",
      matcher);
  ASSERT_TRUE(agg != nullptr);
  ASSERT_EQ(1, agg->aggregates().size());
  ASSERT_FALSE(agg->aggregateAt(0)->isDistinct());
  ASSERT_FALSE(agg->aggregateAt(0)->filter() == nullptr);
  ASSERT_EQ(0, agg->aggregateAt(0)->ordering().size());

  testSelect(
      "SELECT array_agg(distinct n_regionkey) FILTER (WHERE n_name like 'A%') FROM nation",
      matcher);
  ASSERT_TRUE(agg != nullptr);
  ASSERT_EQ(1, agg->aggregates().size());
  ASSERT_TRUE(agg->aggregateAt(0)->isDistinct());
  ASSERT_FALSE(agg->aggregateAt(0)->filter() == nullptr);
  ASSERT_EQ(0, agg->aggregateAt(0)->ordering().size());

  testSelect(
      "SELECT array_agg(n_regionkey ORDER BY n_name) FILTER (WHERE n_name like 'A%') FROM nation",
      matcher);
  ASSERT_TRUE(agg != nullptr);
  ASSERT_EQ(1, agg->aggregates().size());
  ASSERT_FALSE(agg->aggregateAt(0)->isDistinct());
  ASSERT_FALSE(agg->aggregateAt(0)->filter() == nullptr);
  ASSERT_EQ(1, agg->aggregateAt(0)->ordering().size());
}

// Verifies that aggregation calls with same expression but different options
// are treated as different aggregates.
TEST_F(AggregationParserTest, aggregateDeduplication) {
  // Same expression with different DISTINCT options produces two aggregates.
  testSelect(
      "SELECT n_name, sum(n_regionkey) + 1, sum(DISTINCT n_regionkey) * 2 "
      "FROM nation GROUP BY n_name",
      matchScan()
          .aggregate(
              {"n_name"},
              {"sum(n_regionkey) as s1", "sum(DISTINCT n_regionkey) as s2"})
          .project({
              "n_name",
              "s1 + 1",
              "s2 * 2",
          })
          .output());

  // Same expression with different FILTER clauses produces two aggregates.
  testSelect(
      "SELECT n_name, "
      "sum(n_regionkey) FILTER (WHERE n_nationkey > 5) + 1, "
      "sum(n_regionkey) FILTER (WHERE n_nationkey < 10) * 2 "
      "FROM nation GROUP BY n_name",
      matchScan()
          .aggregate(
              {"n_name"},
              {
                  "sum(n_regionkey) FILTER (WHERE n_nationkey > 5) as s1",
                  "sum(n_regionkey) FILTER (WHERE n_nationkey < 10) as s2",
              })
          .project({
              "n_name",
              "s1 + 1",
              "s2 * 2",
          })
          .output());

  // Same expression with different ORDER BY directions produces two
  // aggregates. No ProjectNode in this plan.
  testSelect(
      "SELECT n_name, "
      "array_agg(n_comment ORDER BY n_nationkey ASC) as agg1, "
      "array_agg(n_comment ORDER BY n_nationkey DESC) as agg2 "
      "FROM nation GROUP BY n_name",
      matchScan()
          .aggregate(
              {"n_name"},
              {"array_agg(n_comment ORDER BY n_nationkey ASC NULLS LAST)",
               "array_agg(n_comment ORDER BY n_nationkey DESC NULLS LAST)"})
          .output());

  // Same expression with same options should be deduplicated to one
  // aggregate. Project references the same column twice.
  testSelect(
      "SELECT n_name, "
      "sum(DISTINCT n_regionkey) FILTER (WHERE n_nationkey > 5) + 1, "
      "sum(DISTINCT n_regionkey) FILTER (WHERE n_nationkey > 5) * 2 "
      "FROM nation GROUP BY n_name",
      matchScan()
          .aggregate(
              {"n_name"},
              {"sum(DISTINCT n_regionkey) FILTER (WHERE n_nationkey > 5)"})
          .project({
              "n_name",
              "sum + 1",
              "sum * 2",
          })
          .output());
}

TEST_F(AggregationParserTest, groupByWithWindowFunction) {
  connector_->addTable("t", ROW({"a", "b"}, BIGINT()));
  connector_->addTable("u", ROW({"a", "c"}, BIGINT()));
  SCOPE_EXIT {
    connector_->dropTablesIfExists({"t", "u"});
  };

  // Window function in SELECT with GROUP BY.
  testSelect(
      "SELECT b, sum(a), row_number() OVER (ORDER BY b) FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"sum(a)"})
          .project({
              "b",
              "sum",
              "row_number() OVER (ORDER BY b ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
          })
          .output());

  // Window function with PARTITION BY and GROUP BY.
  testSelect(
      "SELECT b, sum(a), row_number() OVER (PARTITION BY b ORDER BY b) FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"sum(a)"})
          .project({
              "b",
              "sum",
              "row_number() OVER (PARTITION BY b ORDER BY b ASC NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
          })
          .output());

  // Window function in ORDER BY with GROUP BY.
  testSelect(
      "SELECT a, sum(b) FROM t GROUP BY a ORDER BY row_number() OVER (ORDER BY a)",
      matchScan("t")
          .aggregate({"a"}, {"sum(b)"})
          .project()
          .sort()
          .project()
          .output());

  // Aggregate reference inside window ORDER BY spec.
  testSelect(
      "SELECT b, sum(a), row_number() OVER (ORDER BY sum(a)) FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"sum(a) as total"})
          .project({"b", "total", "row_number() OVER (ORDER BY total)"})
          .output());

  // Same as above but with PARTITION BY.
  testSelect(
      "SELECT b, sum(a), row_number() OVER (PARTITION BY b ORDER BY sum(a)) FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"sum(a) as total"})
          .project(
              {"b",
               "total",
               "row_number() OVER (PARTITION BY b ORDER BY total)"})
          .output());

  // Aggregate in window ORDER BY that is NOT in the SELECT list.
  testSelect(
      "SELECT b, row_number() OVER (ORDER BY count(*) DESC) AS rank FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"count()"})
          .project({"b", "row_number() OVER (ORDER BY count DESC)"})
          .output({"b", "rank"}));

  // Same as above but with PARTITION BY.
  testSelect(
      "SELECT b, row_number() OVER (PARTITION BY b ORDER BY count(*) DESC) AS rank FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"count()"})
          .project(
              {"b", "row_number() OVER (PARTITION BY b ORDER BY count DESC)"})
          .output({"b", "rank"}));

  // Aggregate inside window function argument, not in SELECT list.
  testSelect(
      "SELECT b, sum(count(a)) OVER () AS total FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"count(a)"})
          .project({"b", "sum(count) OVER ()"})
          .output({"b", "total"}));

  // Window function nested inside arithmetic expression.
  testSelect(
      "SELECT b, sum(a) * 1.0 / sum(sum(a)) OVER () FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"sum(a)"})
          .project({"b", "sum", "sum(sum) OVER ()"})
          .project({"b", "sum::double * 1.0 / expr::double"})
          .output());

  // Window nested inside an arithmetic expression in ORDER BY over a GROUP BY,
  // where the expression is not in the SELECT list.
  testSelect(
      "SELECT a, sum(b) FROM t GROUP BY a "
      "ORDER BY sum(b) * 1.0 / sum(sum(b)) OVER () DESC",
      matchScan("t")
          .aggregate({"a"}, {"sum(b) as total"})
          .project({"a", "total", "sum(total) OVER () as win"})
          .project({"a", "total", "total::double * 1.0 / win::double"})
          .sort()
          .project({"a", "total"})
          .output());

  // The same nested window appears in both the SELECT list and the ORDER BY
  // expression. It is projected as a single window column shared by both.
  testSelect(
      "SELECT a, sum(b) * 1.0 / sum(sum(b)) OVER () AS share FROM t GROUP BY a "
      "ORDER BY sum(b) * 1.0 / sum(sum(b)) OVER () DESC",
      matchScan("t")
          .aggregate({"a"}, {"sum(b) as total"})
          .project({"a", "total", "sum(total) OVER () as win"})
          .project({"a", "total::double * 1.0 / win::double as share"})
          .sort()
          .output({"a", "share"}));

  // Same as above but with PARTITION BY in the nested window function.
  testSelect(
      "SELECT b, sum(a) * 1.0 / sum(sum(a)) OVER (PARTITION BY b) FROM t GROUP BY b",
      matchScan("t")
          .aggregate({"b"}, {"sum(a)"})
          .project({"b", "sum", "sum(sum) OVER (PARTITION BY b)"})
          .project({"b", "sum::double * 1.0 / expr::double"})
          .output());

  // Same as above but with qualified column references.
  testSelect(
      "SELECT t.b, sum(t.a) * 1.0 / sum(sum(t.a)) OVER () FROM t GROUP BY t.b",
      matchScan("t")
          .aggregate({"b"}, {"sum(a)"})
          .project({"b", "sum", "sum(sum) OVER ()"})
          .project({"b", "sum::double * 1.0 / expr::double"})
          .output());

  // Window function call with the same signature as a plain aggregate.
  testSelect(
      "SELECT sum(a) OVER (ORDER BY b), sum(a) FROM t GROUP BY a, b",
      matchScan("t")
          .aggregate({"a", "b"}, {"sum(a)"})
          .project({
              "sum(a) OVER (ORDER BY b)",
              "sum",
          })
          .output());

  // Window function with PARTITION BY referencing a qualified group-by key
  // that is ambiguous (exists in multiple joined tables).
  testSelect(
      "SELECT t.a, u.c, rank() OVER (PARTITION BY t.a) AS rnk "
      "FROM t JOIN u ON t.a = u.a "
      "GROUP BY 1, 2",
      matchScan("t")
          .join(matchScan("u").build())
          .aggregate({"a", "c"}, {})
          .project({"a", "c", "rank() OVER (PARTITION BY a)"})
          .output({"a", "c", "rnk"}));
}

// Qualified column references (e.g. v.x) in SELECT must resolve correctly
// after GROUP BY, even when the name allocator assigns suffixed physical names
// (which happens when the same column name is used in a prior subquery).
TEST_F(AggregationParserTest, qualifiedColumnInGroupBy) {
  // Qualified ref in SELECT matches simple grouping key.
  testSelect(
      "SELECT v.x FROM (VALUES (1, 10)) v(x, y) GROUP BY x",
      matchValues().project().aggregate({"x"}, {}).output({"x"}));

  // Qualified ref as a sub-expression of a projection.
  testSelect(
      "SELECT v.x + 1 FROM (VALUES (1, 10)) v(x, y) GROUP BY x "
      "UNION ALL SELECT 1",
      matchValues()
          .project()
          .aggregate({"x"}, {})
          .project()
          .unionAll(matchValues().project().build())
          .output());

  // Qualified ref in both GROUP BY and SELECT expressions.
  testSelect(
      "SELECT v.x + 1 FROM (VALUES (1, 10)) v(x, y) GROUP BY v.x + 1 "
      "UNION ALL SELECT 1",
      matchValues()
          .project()
          .aggregate()
          .unionAll(matchValues().project().build())
          .output());

  // Cross join with prior subquery exhausting the name 'x'. The second
  // subquery gets suffixed physical names from the shared name allocator.
  // Qualified refs are normalized before aggregate rewriting.
  testSelect(
      "SELECT * FROM "
      "  (SELECT 1 as x) a, "
      "  (SELECT v.x FROM (VALUES (1, 10)) v(x, y) GROUP BY x) b",
      matchValues()
          .project()
          .join(matchValues().project().aggregate().build())
          .output({"x", "x"}));

  // Qualified ref inside expression with GROUP BY on the expression.
  testSelect(
      "SELECT * FROM "
      "  (SELECT 1 as expr) a, "
      "  (SELECT v.x + 1 FROM (VALUES (1, 10)) v(x, y) GROUP BY x + 1) b",
      matchValues()
          .project()
          .join(matchValues().project().aggregate().build())
          .output());

  // Qualified ref in GROUP BY, unqualified in SELECT. Normalization must apply
  // to grouping keys too, not just projections.
  testSelect(
      "SELECT * FROM "
      "  (SELECT 1 as x) a, "
      "  (SELECT x FROM (VALUES (1, 10)) v(x, y) GROUP BY v.x) b",
      matchValues()
          .project()
          .join(matchValues().project().aggregate().build())
          .output({"x", "x"}));

  // Qualified ref in HAVING clause.
  testSelect(
      "SELECT * FROM "
      "  (SELECT 1 as x) a, "
      "  (SELECT v.x FROM (VALUES (1, 10)) v(x, y) "
      "   GROUP BY x HAVING v.x > 0) b",
      matchValues()
          .project()
          .join(matchValues().project().aggregate().filter().build())
          .output({"x", "x"}));

  // Qualified ref in aggregate argument.
  testSelect(
      "SELECT * FROM "
      "  (SELECT 1 as x) a, "
      "  (SELECT sum(v.x) FROM (VALUES (1, 10)) v(x, y) GROUP BY y) b",
      matchValues()
          .project()
          .join(matchValues().project().aggregate().project().build())
          .output());

  // Qualified ref in ORDER BY.
  testSelect(
      "SELECT * FROM "
      "  (SELECT 1 as x) a, "
      "  (SELECT v.x FROM (VALUES (1, 10)) v(x, y) "
      "   GROUP BY x ORDER BY v.x) b",
      matchValues()
          .project()
          .join(matchValues().project().aggregate().sort().build())
          .output({"x", "x"}));

  // Ambiguous column name: both t and u have column 'n_name'. Qualified refs
  // must NOT be normalized when the unqualified name is ambiguous.
  testSelect(
      "SELECT t.n_name, sum(u.n_regionkey) FROM nation t JOIN nation u "
      "ON t.n_nationkey = u.n_nationkey GROUP BY t.n_name",
      matchScan().join(matchScan().build()).aggregate().output());

  // Qualified ref inside DISTINCT aggregate in SELECT. Normalization must
  // update aggregateOptionsMap_ so that rewritePostAggregateExprs can match
  // the aggregate expression with its DISTINCT option.
  testSelect(
      "SELECT count(DISTINCT b.s_acctbal), a.n_name "
      "FROM nation a JOIN supplier b ON a.n_nationkey = b.s_nationkey "
      "GROUP BY a.n_name",
      matchScan("nation")
          .join(matchScan("supplier").build())
          .aggregate({"n_name"}, {"count(DISTINCT s_acctbal)"})
          .project()
          .output());

  // Qualified ref inside DISTINCT aggregate in ORDER BY. The ORDER BY
  // expression comes from a separate toExpr call, producing a different
  // ExprPtr than the one in aggregates_.
  testSelect(
      "SELECT count(DISTINCT b.s_acctbal), a.n_name "
      "FROM nation a JOIN supplier b ON a.n_nationkey = b.s_nationkey "
      "GROUP BY a.n_name "
      "ORDER BY count(DISTINCT b.s_acctbal)",
      matchScan("nation")
          .join(matchScan("supplier").build())
          .aggregate({"n_name"}, {"count(DISTINCT s_acctbal) as cnt"})
          .project()
          .sort({"cnt"})
          .output());

  // Qualified ref inside DISTINCT aggregate in HAVING.
  testSelect(
      "SELECT a.n_name "
      "FROM nation a JOIN supplier b ON a.n_nationkey = b.s_nationkey "
      "GROUP BY a.n_name "
      "HAVING count(DISTINCT b.s_acctbal) > 5",
      matchScan("nation")
          .join(matchScan("supplier").build())
          .aggregate({"n_name"}, {"count(DISTINCT s_acctbal) as cnt"})
          .filter("cnt > 5")
          .project()
          .output());
}

// Tests that early canonicalization of table-qualified column references
// produces consistent expression trees across GROUP BY, SELECT, HAVING, and
// aggregate arguments, so that mixed qualified/unqualified references to the
// same column match structurally.
TEST_F(AggregationParserTest, columnCanonicalization) {
  // Qualified SELECT, unqualified HAVING.
  testSelect(
      "SELECT nation.n_regionkey, count(*) FROM nation "
      "GROUP BY 1 HAVING n_regionkey > 2",
      matchScan().aggregate({"n_regionkey"}, {"count()"}).filter().output());

  // Unqualified SELECT, qualified HAVING.
  testSelect(
      "SELECT n_regionkey, count(*) FROM nation "
      "GROUP BY 1 HAVING nation.n_regionkey > 2",
      matchScan().aggregate({"n_regionkey"}, {"count()"}).filter().output());

  // Qualified SELECT with table alias, unqualified HAVING.
  testSelect(
      "SELECT n.n_regionkey, count(*) FROM nation n "
      "GROUP BY 1 HAVING n_regionkey > 2",
      matchScan().aggregate({"n_regionkey"}, {"count()"}).filter().output());

  // Aggregate with qualified argument in SELECT, unqualified in HAVING.
  testSelect(
      "SELECT n_regionkey, sum(nation.n_nationkey) FROM nation "
      "GROUP BY 1 HAVING sum(n_nationkey) > 10",
      matchScan()
          .aggregate({"n_regionkey"}, {"sum(n_nationkey)"})
          .filter()
          .output());

  // Struct field dereference must not be confused with a table-qualified
  // column. s.x is a struct field, x is a top-level column — they differ.
  {
    connector_->addTable(
        "st",
        ROW({"x", "s"}, {INTEGER(), ROW({"x", "y"}, {VARCHAR(), DOUBLE()})}));
    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(
            "SELECT s.x, count(*) FROM st "
            "GROUP BY 1 HAVING x > 0"),
        "Column must be an aggregate expression or appear in GROUP BY clause: x");
  }

  // JOIN with GROUP BY: ambiguous columns must stay qualified.
  // t(a, b) and u(a, c) share column 'a'.
  {
    connector_->addTable("t", ROW({"a", "b"}, BIGINT()));
    connector_->addTable("u", ROW({"a", "c"}, BIGINT()));
    SCOPE_EXIT {
      connector_->dropTablesIfExists({"t", "u"});
    };

    testSelect(
        "SELECT t.a, count(*) FROM t JOIN u ON t.b = u.c "
        "GROUP BY t.a HAVING t.a > 0",
        matchScan().join(matchScan().build()).aggregate().filter().output());

    AXIOM_EXPECT_PRESTO_SEMANTIC_ERROR(
        parseSql(
            "SELECT t.a, count(*) FROM t JOIN u ON t.b = u.c "
            "GROUP BY t.a HAVING a > 0"),
        "Column is ambiguous: a");
  }

  // Chained LEFT JOINs with same-named columns. After two merges the
  // unqualified name 'ds' points to c's column, not a's. Canonicalization
  // must not strip the qualifier from a.ds because hasSameColumn returns
  // false (qualified a.ds != unqualified ds which is c's).
  // The grouping key must be 'ds' (a's column), not 'ds_2' (c's column).
  testSelect(
      "SELECT a.ds "
      "FROM (VALUES ('d1'), ('d2')) a(ds) "
      "LEFT JOIN (VALUES ('d3')) b(ds) ON (a.ds = b.ds) "
      "LEFT JOIN (SELECT 'x' as ds WHERE false) c ON (a.ds = c.ds) "
      "GROUP BY 1",
      matchValues()
          .project()
          .join(matchValues().project().build())
          .join(matchValues().filter().project().build())
          .aggregate({"ds"}, {})
          .output({"ds"}));
}

} // namespace
} // namespace axiom::sql::presto::test
