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
#include <folly/json.h>
#include <gtest/gtest.h>

#include "axiom/cli/tests/PrestoSqlQueryRunnerTestBase.h"

using namespace facebook::velox;

namespace axiom::sql {
namespace {

class ExplainIoTest : public PrestoSqlQueryRunnerTestBase {
 protected:
  // Parses and re-serializes 'json' with sorted keys for deterministic
  // comparison.
  static std::string normalizeJson(const std::string& json) {
    folly::json::serialization_opts opts;
    opts.pretty_formatting = true;
    opts.sort_keys = true;
    return folly::json::serialize(folly::parseJson(json), opts);
  }

  // Returns the normalized JSON that running 'query' produces.
  std::string getJson(const std::string& query) {
    auto result = run(query);
    VELOX_CHECK(result.message.has_value());
    return normalizeJson(result.message.value());
  }
};

TEST_F(ExplainIoTest, inputAndOutputTables) {
  testConnector_->addTpchTables();

  // SELECT with no table scans.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT 1"),
      normalizeJson(R"({"inputTableColumnInfos": []})"));

  // SELECT with table scan.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM nation"),
      normalizeJson(R"({
        "inputTableColumnInfos": [{
          "table": {
            "catalog": "test",
            "schemaTable": {"schema": "default", "table": "nation"}
          },
          "columnConstraints": []
        }]
      })"));

  // CTAS with output table.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "CREATE TABLE t AS SELECT * FROM nation"),
      normalizeJson(R"({
        "inputTableColumnInfos": [{
          "table": {
            "catalog": "test",
            "schemaTable": {"schema": "default", "table": "nation"}
          },
          "columnConstraints": []
        }],
        "outputTable": {
          "catalog": "test",
          "schemaTable": {"schema": "default", "table": "t"}
        }
      })"));

  // INSERT with output table.
  testConnector_->addTable("t", ROW({"key", "name"}, {BIGINT(), VARCHAR()}));
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "INSERT INTO t(key, name) "
          "SELECT r_regionkey, r_name FROM region"),
      normalizeJson(R"({
        "inputTableColumnInfos": [{
          "table": {
            "catalog": "test",
            "schemaTable": {"schema": "default", "table": "region"}
          },
          "columnConstraints": []
        }],
        "outputTable": {
          "catalog": "test",
          "schemaTable": {"schema": "default", "table": "t"}
        }
      })"));

  // JOIN: multiple input tables sorted by name.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM nation, region "
          "   WHERE n_regionkey = r_regionkey"),
      normalizeJson(R"({
        "inputTableColumnInfos": [
          {
            "table": {
              "catalog": "test",
              "schemaTable": {"schema": "default", "table": "nation"}
            },
            "columnConstraints": []
          },
          {
            "table": {
              "catalog": "test",
              "schemaTable": {"schema": "default", "table": "region"}
            },
            "columnConstraints": []
          }
        ]
      })"));
}

TEST_F(ExplainIoTest, columnConstraints) {
  run("CREATE TABLE t (x BIGINT, n BIGINT, b BOOLEAN, ds VARCHAR, region VARCHAR) "
      "WITH (explain_io = ARRAY['n', 'b', 'ds', 'region'])");
  SCOPE_EXIT {
    run("DROP TABLE t");
  };

  auto makeConstraint = [&](const std::string& columnName,
                            const std::string& typeSignature,
                            const std::string& domainJson) {
    return normalizeJson(
        fmt::format(
            R"({{"columnName": "{}", "typeSignature": "{}", "domain": {}}})",
            columnName,
            typeSignature,
            domainJson));
  };

  auto makeTable = [&](const std::string& constraintsJson) {
    return normalizeJson(
        fmt::format(
            R"({{
          "inputTableColumnInfos": [{{
            "table": {{
              "catalog": "test",
              "schemaTable": {{"schema": "default", "table": "t"}}
            }},
            "columnConstraints": [{}]
          }}]
        }})",
            constraintsJson));
  };

  // Equality constraint.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds = '2026-03-17'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              }
            ]
          })")));

  // The filtered column need not be selected.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT x FROM t "
          "   WHERE ds = '2026-03-17'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              }
            ]
          })")));

  // Equality on a boolean explain_io column yields a single-value domain.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE b = true"),
      makeTable(makeConstraint(
          "b",
          "BOOLEAN",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": true, "bound": "EXACTLY"},
                "high": {"value": true, "bound": "EXACTLY"}
              }
            ]
          })")));

  // Equality against FALSE yields the false single-value domain (the value is
  // carried literally, not treated as an absent bound).
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE b = false"),
      makeTable(makeConstraint(
          "b",
          "BOOLEAN",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": false, "bound": "EXACTLY"},
                "high": {"value": false, "bound": "EXACTLY"}
              }
            ]
          })")));

  // IS NULL OR equality on a boolean column: nullsAllowed is true.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE b IS NULL OR b = true"),
      makeTable(makeConstraint(
          "b",
          "BOOLEAN",
          R"({
            "nullsAllowed": true,
            "ranges": [
              {
                "low": {"value": true, "bound": "EXACTLY"},
                "high": {"value": true, "bound": "EXACTLY"}
              }
            ]
          })")));

  // IN constraint.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds IN ('2026-03-17', '2026-03-18')"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              },
              {
                "low": {"value": "2026-03-18", "bound": "EXACTLY"},
                "high": {"value": "2026-03-18", "bound": "EXACTLY"}
              }
            ]
          })")));

  // Range constraint.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds >= '2026-03-01' AND ds <= '2026-03-31'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-01", "bound": "EXACTLY"},
                "high": {"value": "2026-03-31", "bound": "EXACTLY"}
              }
            ]
          })")));

  // BETWEEN maps to a closed range, inclusive on both ends.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds BETWEEN '2026-03-01' AND '2026-03-31'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-01", "bound": "EXACTLY"},
                "high": {"value": "2026-03-31", "bound": "EXACTLY"}
              }
            ]
          })")));

  // BETWEEN on an integer column produces the same closed range.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE n BETWEEN 1 AND 10"),
      makeTable(makeConstraint(
          "n",
          "BIGINT",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": 1, "bound": "EXACTLY"},
                "high": {"value": 10, "bound": "EXACTLY"}
              }
            ]
          })")));

  // LIKE with a literal prefix maps to a half-open range [prefix, prefix++),
  // where the upper bound increments the last byte of the prefix.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds LIKE '2026-05%'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-05", "bound": "EXACTLY"},
                "high": {"value": "2026-06", "bound": "BELOW"}
              }
            ]
          })")));

  // The '_' single-character wildcard also terminates the prefix.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds LIKE '2026-05_'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-05", "bound": "EXACTLY"},
                "high": {"value": "2026-06", "bound": "BELOW"}
              }
            ]
          })")));

  // LIKE with no wildcards degenerates to equality.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds LIKE '2026-05-01'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-05-01", "bound": "EXACTLY"},
                "high": {"value": "2026-05-01", "bound": "EXACTLY"}
              }
            ]
          })")));

  auto noConstraints = normalizeJson(R"({
    "inputTableColumnInfos": [{
      "table": {
        "catalog": "test",
        "schemaTable": {"schema": "default", "table": "t"}
      },
      "columnConstraints": []
    }]
  })");

  // No constraint on explain_io column (filter on non-explain_io column only).
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE x = 1"),
      noConstraints);

  // Unconvertible filter on explain_io column drops the column entirely.
  // NOT is not supported, so ds <> 'foo' (which becomes NOT(eq(ds, 'foo')))
  // causes the column to be dropped.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds <> 'foo'"),
      noConstraints);

  // IS DISTINCT FROM NULL allows every non-NULL value.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds IS DISTINCT FROM NULL"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [{}]
          })")));

  // IS NOT DISTINCT FROM NULL allows only NULL.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds IS NOT DISTINCT FROM NULL"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": true,
            "ranges": []
          })")));

  // IS DISTINCT FROM a non-NULL literal includes NULL and excludes the
  // literal.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds IS DISTINCT FROM '2026-03-17'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": true,
            "ranges": [
              {
                "high": {"value": "2026-03-17", "bound": "BELOW"}
              },
              {
                "low": {"value": "2026-03-17", "bound": "ABOVE"}
              }
            ]
          })")));

  // IS NOT DISTINCT FROM a non-NULL literal allows only the literal.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds IS NOT DISTINCT FROM '2026-03-17'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              }
            ]
          })")));

  // NOT BETWEEN produces two exclusive ranges.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds NOT BETWEEN '2026-03-01' AND '2026-03-31'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "high": {"value": "2026-03-01", "bound": "BELOW"}
              },
              {
                "low": {"value": "2026-03-31", "bound": "ABOVE"}
              }
            ]
          })")));

  // BETWEEN with low > high is an empty range, so the whole table is excluded.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds BETWEEN '2026-03-31' AND '2026-03-01'"),
      normalizeJson(R"({"inputTableColumnInfos": []})"));

  // LIKE with a leading wildcard has no usable prefix, so it is dropped.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds LIKE '%05'"),
      noConstraints);

  // LIKE with an ESCAPE clause is not converted (escape semantics are not
  // interpreted), so the column is dropped.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds LIKE '2026-05%' ESCAPE '#'"),
      noConstraints);

  // Mix of convertible and unconvertible filters: unconvertible conjunct is
  // skipped (broader is safe), convertible conjunct is shown.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds >= '2026-03-01' AND ds <> 'foo'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-01", "bound": "EXACTLY"}
              }
            ]
          })")));

  // IS NULL OR equality: nullsAllowed is true.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds IS NULL OR ds = '2026-03-17'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": true,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              }
            ]
          })")));

  // OR with unconvertible disjunct: the entire OR expression cannot be
  // converted (dropping a disjunct would narrow the result, which is unsafe).
  // The unconvertible OR is skipped as a conjunct (broader is safe).
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds = '2026-03-17' OR length(ds) > 3"),
      noConstraints);

  // A disjunction constraining two columns in every branch collapses onto one
  // of them (ds), unioning its per-branch values; region is not emitted and the
  // footprint is not a ds x region product.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE (ds = '2026-03-17' AND region = 'us') "
          "      OR (ds = '2026-03-18' AND region = 'eu')"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              },
              {
                "low": {"value": "2026-03-18", "bound": "EXACTLY"},
                "high": {"value": "2026-03-18", "bound": "EXACTLY"}
              }
            ]
          })")));

  // A branch that does not constrain ds makes ds ineligible; region is
  // constrained in both branches, so the disjunction collapses onto region.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE (ds = '2026-03-17' AND region = 'us') OR region = 'eu'"),
      makeTable(makeConstraint(
          "region",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "eu", "bound": "EXACTLY"},
                "high": {"value": "eu", "bound": "EXACTLY"}
              },
              {
                "low": {"value": "us", "bound": "EXACTLY"},
                "high": {"value": "us", "bound": "EXACTLY"}
              }
            ]
          })")));

  // A disjunction of ranges collapses to the union of the branches' ranges.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE (ds >= '2026-03-01' AND region = 'x') "
          "      OR (ds >= '2026-03-10' AND region = 'y')"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {"low": {"value": "2026-03-01", "bound": "EXACTLY"}}
            ]
          })")));

  // No column is constrained in every branch, so nothing collapses.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE (ds = '2026-03-17' AND region = 'us') OR n = 1"),
      noConstraints);

  // Two independent cross-column disjunctions collapse onto two different
  // columns: the first onto ds, the second onto n.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ((ds = '2026-03-17' AND region = 'us') "
          "       OR (ds = '2026-03-18' AND region = 'eu')) "
          "     AND ((n = 1 AND b = true) OR (n = 2 AND b = false))"),
      normalizeJson(R"({
        "inputTableColumnInfos": [{
          "table": {
            "catalog": "test",
            "schemaTable": {"schema": "default", "table": "t"}
          },
          "columnConstraints": [
            {
              "columnName": "ds",
              "typeSignature": "VARCHAR",
              "domain": {
                "nullsAllowed": false,
                "ranges": [
                  {
                    "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                    "high": {"value": "2026-03-17", "bound": "EXACTLY"}
                  },
                  {
                    "low": {"value": "2026-03-18", "bound": "EXACTLY"},
                    "high": {"value": "2026-03-18", "bound": "EXACTLY"}
                  }
                ]
              }
            },
            {
              "columnName": "n",
              "typeSignature": "BIGINT",
              "domain": {
                "nullsAllowed": false,
                "ranges": [
                  {
                    "low": {"value": 1, "bound": "EXACTLY"},
                    "high": {"value": 1, "bound": "EXACTLY"}
                  },
                  {
                    "low": {"value": 2, "bound": "EXACTLY"},
                    "high": {"value": 2, "bound": "EXACTLY"}
                  }
                ]
              }
            }
          ]
        }]
      })"));

  // Constraints on both explain_io columns.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds = '2026-03-17' AND region = 'us'"),
      normalizeJson(R"({
        "inputTableColumnInfos": [{
          "table": {
            "catalog": "test",
            "schemaTable": {"schema": "default", "table": "t"}
          },
          "columnConstraints": [
            {
              "columnName": "ds",
              "typeSignature": "VARCHAR",
              "domain": {
                "nullsAllowed": false,
                "ranges": [{
                  "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                  "high": {"value": "2026-03-17", "bound": "EXACTLY"}
                }]
              }
            },
            {
              "columnName": "region",
              "typeSignature": "VARCHAR",
              "domain": {
                "nullsAllowed": false,
                "ranges": [{
                  "low": {"value": "us", "bound": "EXACTLY"},
                  "high": {"value": "us", "bound": "EXACTLY"}
                }]
              }
            }
          ]
        }]
      })"));

  // Greater-than (exclusive low bound).
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t WHERE ds > '2026-03-01'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-01", "bound": "ABOVE"}
              }
            ]
          })")));

  // Subquery: constraints are extracted from the inner table scan.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM (SELECT * FROM t WHERE ds = '2026-03-17') sub"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              }
            ]
          })")));

  // UNION ALL: same table scanned twice, merged into one entry with
  // united constraints.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t WHERE ds = '2026-03-17' "
          "UNION ALL "
          "SELECT * FROM t WHERE ds = '2026-03-18'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              },
              {
                "low": {"value": "2026-03-18", "bound": "EXACTLY"},
                "high": {"value": "2026-03-18", "bound": "EXACTLY"}
              }
            ]
          })")));

  // UNION (distinct): domains from both branches are united.
  // (2026-03-17, +inf) ∪ (2026-03-18, +inf) = (2026-03-17, +inf).
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t WHERE ds > '2026-03-17' "
          "UNION "
          "SELECT * FROM t WHERE ds > '2026-03-18'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "ABOVE"}
              }
            ]
          })")));

  // ds <= x OR ds >= x covers every non-NULL value.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT * FROM t "
          "   WHERE ds <= '2026-03-17' OR ds >= '2026-03-17'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [{}]
          })")));

  // Same table scanned twice with filters on different columns: neither column
  // is constrained in both scans, so the whole table may be read.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT a.x FROM t a, t b "
          "   WHERE a.ds = '2026-03-17' AND b.region = 'us'"),
      noConstraints);

  // Same table scanned twice: ds is constrained in both (values unioned), but
  // region only in one, so region is dropped (the other scan reads all
  // regions).
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT a.x FROM t a, t b "
          "   WHERE a.ds = '2026-03-17' "
          "     AND b.ds = '2026-03-18' AND b.region = 'us'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-17", "bound": "EXACTLY"},
                "high": {"value": "2026-03-17", "bound": "EXACTLY"}
              },
              {
                "low": {"value": "2026-03-18", "bound": "EXACTLY"},
                "high": {"value": "2026-03-18", "bound": "EXACTLY"}
              }
            ]
          })")));

  // Same table scanned twice with overlapping ds ranges: the union coalesces
  // them into a single range spanning both.
  ASSERT_EQ(
      getJson(
          "EXPLAIN (TYPE IO) "
          "SELECT a.x FROM t a, t b "
          "   WHERE a.ds BETWEEN '2026-03-01' AND '2026-03-20' "
          "     AND b.ds BETWEEN '2026-03-10' AND '2026-03-31'"),
      makeTable(makeConstraint(
          "ds",
          "VARCHAR",
          R"({
            "nullsAllowed": false,
            "ranges": [
              {
                "low": {"value": "2026-03-01", "bound": "EXACTLY"},
                "high": {"value": "2026-03-31", "bound": "EXACTLY"}
              }
            ]
          })")));
}

// A filter over a chain of 30 projections, each reading the previous value `v`
// twice, reads two columns, so it collapses onto one of them. Stage n is
// `n > 0 AND (n > n' OR x > n')` for n' from 1 to n, which constrains column n
// to `n > 0`, up to the largest BIGINT. Planning must take time linear in the
// number of expressions.
TEST_F(ExplainIoTest, orChain) {
  run("CREATE TABLE t (x BIGINT, n BIGINT) WITH (explain_io = ARRAY['n'])");
  SCOPE_EXIT {
    run("DROP TABLE t");
  };

  std::string sql =
      "EXPLAIN (TYPE IO) WITH s0 AS (SELECT n, x, n > 0 AS v FROM t)";
  for (int i = 1; i <= 30; ++i) {
    sql += fmt::format(
        ", s{0} AS (SELECT n, x, (v AND n > {0}) OR (v AND x > {0}) AS v "
        "FROM s{1})",
        i,
        i - 1);
  }
  sql += " SELECT n FROM s30 WHERE v";

  ASSERT_EQ(getJson(sql), normalizeJson(R"({
        "inputTableColumnInfos": [{
          "table": {
            "catalog": "test",
            "schemaTable": {"schema": "default", "table": "t"}
          },
          "columnConstraints": [{
            "columnName": "n",
            "typeSignature": "BIGINT",
            "domain": {
              "nullsAllowed": false,
              "ranges": [{
                "low": {"value": 0, "bound": "ABOVE"},
                "high": {"value": 9223372036854775807, "bound": "EXACTLY"}
              }]
            }
          }]
        }]
      })"));
}

} // namespace
} // namespace axiom::sql
