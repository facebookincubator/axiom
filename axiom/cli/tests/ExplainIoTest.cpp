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

#include "axiom/cli/tests/SqlQueryRunnerTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"

using namespace facebook::velox;

namespace axiom::sql {
namespace {

// Runs the EXPLAIN (TYPE IO) cases under both optimizer v1 and v2 (the bool
// parameter), which must produce identical IO JSON.
class ExplainIoTest : public SqlQueryRunnerTestBase,
                      public ::testing::WithParamInterface<bool> {
 protected:
  void SetUp() override {
    useV2_ = GetParam();
    SqlQueryRunnerTestBase::SetUp();
  }
};

TEST_P(ExplainIoTest, inputAndOutputTables) {
  testConnector_->addTpchTables();

  // Parses and re-serializes JSON with sorted keys for deterministic
  // comparison.
  auto normalizeJson = [](const std::string& jsonStr) {
    folly::json::serialization_opts opts;
    opts.pretty_formatting = true;
    opts.sort_keys = true;
    return folly::json::serialize(folly::parseJson(jsonStr), opts);
  };

  auto getJson = [&](const std::string& query) {
    auto result = run(query);
    VELOX_CHECK(result.message.has_value());
    return normalizeJson(result.message.value());
  };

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

// Estimates are planned by optimizer v2 only. The test connector estimates
// nothing, so each table's estimate is incomplete and has no counts.
TEST_P(ExplainIoTest, estimates) {
  testConnector_->addTpchTables();

  auto explain = [&](std::string_view sql) {
    auto result = run(sql);
    VELOX_CHECK(result.message.has_value());
    return folly::parseJson(result.message.value());
  };

  const auto query = "SELECT * FROM nation, region";
  EXPECT_FALSE(explain(fmt::format("EXPLAIN (TYPE IO) {}", query))
                   .count("totalEstimate"));
  EXPECT_FALSE(
      explain(
          fmt::format("EXPLAIN (TYPE IO WITH (estimates = 'false')) {}", query))
          .count("totalEstimate"));

  const auto sql =
      fmt::format("EXPLAIN (TYPE IO WITH (estimates = 'true')) {}", query);
  if (!useV2_) {
    VELOX_ASSERT_USER_THROW(
        run(sql), "EXPLAIN (TYPE IO) estimates require optimizer v2");
    return;
  }

  const auto incomplete = folly::parseJson(R"({"complete": false})");
  auto json = explain(sql);
  ASSERT_EQ(json["inputTableColumnInfos"].size(), 2);
  for (const auto& tableInfo : json["inputTableColumnInfos"]) {
    EXPECT_EQ(tableInfo["estimate"], incomplete);
  }
  EXPECT_EQ(json["totalEstimate"], incomplete);

  // A query without tables reads nothing, which is known exactly.
  EXPECT_EQ(
      explain("EXPLAIN (TYPE IO WITH (estimates = 'true')) SELECT 1")
          ["totalEstimate"],
      folly::parseJson(R"({
        "outputRowCount": 0,
        "inputRowCount": 0,
        "inputSizeInBytes": 0,
        "totalSizeInBytes": 0,
        "numSplits": 0,
        "complete": true
      })"));
}

// A connector error leaves the table's estimate incomplete and is reported
// with it, rather than failing the EXPLAIN.
TEST_P(ExplainIoTest, estimateError) {
  testConnector_->addTable("t", ROW({"a"}, {BIGINT()}))
      ->setEstimateStatsError("Metastore is unavailable");

  const auto sql =
      "EXPLAIN (TYPE IO WITH (estimates = 'true')) SELECT * FROM t";
  if (!useV2_) {
    VELOX_ASSERT_USER_THROW(
        run(sql), "EXPLAIN (TYPE IO) estimates require optimizer v2");
    return;
  }

  auto result = run(sql);
  ASSERT_TRUE(result.message.has_value());
  const auto json = folly::parseJson(result.message.value());
  EXPECT_EQ(json["inputTableColumnInfos"][0]["estimate"], folly::parseJson(R"({
        "complete": false,
        "errors": ["Metastore is unavailable"]
      })"));
  EXPECT_EQ(json["totalEstimate"], folly::parseJson(R"({"complete": false})"));
}

// A table whose scan summary fails has unknown partitions, so the total leaves
// out the partitions of the other tables too.
TEST_P(ExplainIoTest, summarizeError) {
  testConnector_->addTable("t", ROW({"a"}, {BIGINT()}))
      ->setScanSummary({
          .numPartitions = 2,
          .partitionNames = {"ds=1", "ds=2"},
          .totalSizeInBytes = 100,
      });
  testConnector_->addTable("u", ROW({"b"}, {BIGINT()}))
      ->setSummarizeScanError("Metastore is unavailable");

  const auto sql =
      "EXPLAIN (TYPE IO WITH (estimates = 'true')) SELECT * FROM t, u";
  if (!useV2_) {
    VELOX_ASSERT_USER_THROW(
        run(sql), "EXPLAIN (TYPE IO) estimates require optimizer v2");
    return;
  }

  auto result = run(sql);
  ASSERT_TRUE(result.message.has_value());
  const auto json = folly::parseJson(result.message.value());
  ASSERT_EQ(json["inputTableColumnInfos"].size(), 2);
  EXPECT_EQ(json["inputTableColumnInfos"][0]["estimate"], folly::parseJson(R"({
        "totalSizeInBytes": 100,
        "numPartitions": 2,
        "partitionNames": ["ds=1", "ds=2"],
        "partitionNamesTruncated": false,
        "complete": false
      })"));
  EXPECT_EQ(json["inputTableColumnInfos"][1]["estimate"], folly::parseJson(R"({
        "complete": false,
        "errors": ["Metastore is unavailable"]
      })"));
  EXPECT_EQ(json["totalEstimate"], folly::parseJson(R"({"complete": false})"));
}

TEST_P(ExplainIoTest, invalidSettings) {
  testConnector_->addTpchTables();

  VELOX_ASSERT_USER_THROW(
      run("EXPLAIN (TYPE IO WITH (estimate = 'true')) SELECT * FROM nation"),
      "Unrecognized EXPLAIN setting. Accepted settings: estimates");
  VELOX_ASSERT_USER_THROW(
      run("EXPLAIN (TYPE IO WITH (estimates = 'yes')) SELECT * FROM nation"),
      "Invalid estimates value. Expected: true or false");
  VELOX_ASSERT_USER_THROW(
      run("EXPLAIN (TYPE IO WITH (estimates = 'TRUE')) SELECT * FROM nation"),
      "Invalid estimates value. Expected: true or false");
}

TEST_P(ExplainIoTest, columnConstraints) {
  run("CREATE TABLE t (x BIGINT, n BIGINT, b BOOLEAN, ds VARCHAR, region VARCHAR) "
      "WITH (explain_io = ARRAY['n', 'b', 'ds', 'region'])");
  SCOPE_EXIT {
    run("DROP TABLE t");
  };

  auto normalizeJson = [](const std::string& jsonStr) {
    folly::json::serialization_opts opts;
    opts.pretty_formatting = true;
    opts.sort_keys = true;
    return folly::json::serialize(folly::parseJson(jsonStr), opts);
  };

  auto getJson = [&](const std::string& query) {
    auto result = run(query);
    VELOX_CHECK(result.message.has_value());
    return normalizeJson(result.message.value());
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

INSTANTIATE_TEST_SUITE_P(
    SqlQueryRunner,
    ExplainIoTest,
    ::testing::Values(false, true),
    [](const ::testing::TestParamInfo<bool>& info) {
      return info.param ? "v2" : "v1";
    });

// Estimates over a local Hive connector, which estimates from the row counts it
// writes with each partition.
class ExplainIoEstimatesTest : public SqlQueryRunnerTestBase {
 protected:
  void SetUp() override {
    dataPath_ = exec::test::TempDirectoryPath::create();
    runner_ = makeLocalHiveRunner(dataPath_->getPath());

    // 10 rows in each of the partitions ds=0, ds=1 and ds=2.
    run("CREATE TABLE t WITH (partitioned_by = ARRAY['ds']) AS "
        "SELECT x, CAST(x % 3 AS VARCHAR) AS ds "
        "FROM UNNEST(sequence(1, 30)) AS u(x)");
  }

  folly::dynamic explain(std::string_view query) {
    auto result = run(
        fmt::format("EXPLAIN (TYPE IO WITH (estimates = 'true')) {}", query));
    VELOX_CHECK(result.message.has_value());
    return folly::parseJson(result.message.value());
  }

  std::shared_ptr<exec::test::TempDirectoryPath> dataPath_;
};

// Each table's estimate covers the partitions its filter selects; the total
// adds up the tables.
TEST_F(ExplainIoEstimatesTest, partitions) {
  // BIGINT 'x' is the only data column: 8 bytes a row.
  const auto json = explain("SELECT * FROM t WHERE ds IN ('1', '2')");
  ASSERT_EQ(json["inputTableColumnInfos"].size(), 1);
  EXPECT_EQ(json["inputTableColumnInfos"][0]["estimate"], folly::parseJson(R"({
        "outputRowCount": 20,
        "inputRowCount": 20,
        "inputSizeInBytes": 160,
        "totalSizeInBytes": 160,
        "numSplits": 3,
        "numPartitions": 2,
        "partitionNames": ["ds=1", "ds=2"],
        "partitionNamesTruncated": false,
        "complete": true
      })"));
  EXPECT_EQ(json["totalEstimate"], folly::parseJson(R"({
        "outputRowCount": 20,
        "inputRowCount": 20,
        "inputSizeInBytes": 160,
        "totalSizeInBytes": 160,
        "numSplits": 3,
        "numPartitions": 2,
        "complete": true
      })"));

  // A filter on a data column reduces the rows produced, not those read.
  EXPECT_EQ(
      explain("SELECT * FROM t WHERE x > 25")["totalEstimate"],
      folly::parseJson(R"({
        "outputRowCount": 5,
        "inputRowCount": 30,
        "inputSizeInBytes": 240,
        "totalSizeInBytes": 240,
        "numSplits": 3,
        "numPartitions": 3,
        "complete": true
      })"));
}

// A scan that selects no partition reads nothing, which is known exactly, even
// when a row's size is not.
TEST_F(ExplainIoEstimatesTest, knownEmpty) {
  run("CREATE TABLE s WITH (partitioned_by = ARRAY['ds']) AS "
      "SELECT CAST(x AS VARCHAR) AS name, CAST(x % 3 AS VARCHAR) AS ds "
      "FROM UNNEST(sequence(1, 30)) AS u(x)");
  EXPECT_EQ(
      explain("SELECT * FROM s WHERE ds = '9'")["inputTableColumnInfos"][0]
                                               ["estimate"],
      folly::parseJson(R"({
        "outputRowCount": 0,
        "inputRowCount": 0,
        "inputSizeInBytes": 0,
        "totalSizeInBytes": 0,
        "numSplits": 0,
        "numPartitions": 0,
        "partitionNames": [],
        "partitionNamesTruncated": false,
        "complete": true
      })"));

  // A partitioned table with no partitions selects none.
  run("CREATE TABLE empty (x BIGINT, ds VARCHAR) "
      "WITH (partitioned_by = ARRAY['ds'])");
  const auto estimate =
      explain("SELECT * FROM empty")["inputTableColumnInfos"][0]["estimate"];
  EXPECT_EQ(estimate["numPartitions"], 0);
  EXPECT_EQ(estimate["partitionNames"], folly::dynamic::array());
}

// Rows and bytes add up over the scans of a table, since each scan reads them;
// a partition both scans select counts once.
TEST_F(ExplainIoEstimatesTest, sameTableTwice) {
  const auto json =
      explain("SELECT * FROM t a, t b WHERE a.ds = '1' AND b.ds IN ('1', '2')");
  ASSERT_EQ(json["inputTableColumnInfos"].size(), 1);
  EXPECT_EQ(json["inputTableColumnInfos"][0]["estimate"], folly::parseJson(R"({
        "outputRowCount": 30,
        "inputRowCount": 30,
        "inputSizeInBytes": 240,
        "totalSizeInBytes": 240,
        "numSplits": 6,
        "numPartitions": 2,
        "partitionNames": ["ds=1", "ds=2"],
        "partitionNamesTruncated": false,
        "complete": true
      })"));
}

// TABLESAMPLE SYSTEM reads a share of the splits, so the rows read and
// produced shrink with it; the partitions it reads from do not.
TEST_F(ExplainIoEstimatesTest, tableSample) {
  EXPECT_EQ(
      explain("SELECT * FROM t TABLESAMPLE SYSTEM (50) WHERE ds = '1'")
          ["totalEstimate"],
      folly::parseJson(R"({
        "outputRowCount": 5,
        "inputRowCount": 5,
        "inputSizeInBytes": 40,
        "totalSizeInBytes": 80,
        "numSplits": 2,
        "numPartitions": 1,
        "complete": true
      })"));
}

// Without column sizes, the size of a VARCHAR column is unknown, so the bytes
// read and the total size are left out and the estimate is incomplete.
TEST_F(ExplainIoEstimatesTest, partialStats) {
  run("CREATE TABLE s WITH (partitioned_by = ARRAY['ds']) AS "
      "SELECT CAST(x AS VARCHAR) AS name, CAST(x % 3 AS VARCHAR) AS ds "
      "FROM UNNEST(sequence(1, 30)) AS u(x)");

  EXPECT_EQ(
      explain("SELECT * FROM s WHERE ds = '1'")["inputTableColumnInfos"][0]
                                               ["estimate"],
      folly::parseJson(R"({
        "outputRowCount": 10,
        "inputRowCount": 10,
        "numSplits": 3,
        "numPartitions": 1,
        "partitionNames": ["ds=1"],
        "partitionNamesTruncated": false,
        "complete": false
      })"));
}

// The partition names listed per table are capped; the count is not.
TEST_F(ExplainIoEstimatesTest, partitionNameCap) {
  // A write creates at most 128 partitions.
  run("CREATE TABLE many (x BIGINT, p BIGINT) "
      "WITH (partitioned_by = ARRAY['p'])");
  for (auto start = 1; start <= 1'001; start += 100) {
    run(fmt::format(
        "INSERT INTO many SELECT x, x FROM UNNEST(sequence({}, {})) AS u(x)",
        start,
        std::min(start + 99, 1'001)));
  }

  // Returns the estimate of the only table without its partition names, after
  // checking that there are 1,000 of them.
  const auto estimateWithoutNames = [](folly::dynamic json) {
    auto estimate = json["inputTableColumnInfos"][0]["estimate"];
    EXPECT_EQ(estimate["partitionNames"].size(), 1'000);
    estimate.erase("partitionNames");
    return estimate;
  };

  EXPECT_EQ(
      estimateWithoutNames(explain("SELECT * FROM many")), folly::parseJson(R"({
        "outputRowCount": 1001,
        "inputRowCount": 1001,
        "inputSizeInBytes": 8008,
        "totalSizeInBytes": 8008,
        "numSplits": 1001,
        "numPartitions": 1001,
        "partitionNamesTruncated": true,
        "complete": true
      })"));

  // With the names of a scan cut off, the partitions two scans share are
  // unknown, and so is their distinct count.
  const auto json = explain("SELECT * FROM many a, many b WHERE b.p <= 10");
  EXPECT_EQ(estimateWithoutNames(json), folly::parseJson(R"({
        "outputRowCount": 1011,
        "inputRowCount": 1011,
        "inputSizeInBytes": 8088,
        "totalSizeInBytes": 8088,
        "numSplits": 2002,
        "partitionNamesTruncated": true,
        "complete": false
      })"));
  EXPECT_EQ(json["totalEstimate"], folly::parseJson(R"({
        "outputRowCount": 1011,
        "inputRowCount": 1011,
        "inputSizeInBytes": 8088,
        "totalSizeInBytes": 8088,
        "numSplits": 2002,
        "complete": false
      })"));
}

} // namespace
} // namespace axiom::sql
