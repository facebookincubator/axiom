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
#pragma once

#include <optional>
#include <string>

#include "axiom/logical_plan/ExprApi.h"
#include "axiom/logical_plan/PlanBuilder.h"

namespace facebook::axiom::logical_plan {

/// Builds PlanBuilder input from SQL written in the DuckDB SQL dialect: a
/// PlanBuilder::Context whose methods accept expression strings, and single
/// expressions for the ExprApi-based methods. Literals, operators and CAST
/// follow DuckDB; function names are kept as written. For example:
///
///   auto context = DuckSql::context();
///   PlanBuilder(context)
///       .values(ROW({"a", "b"}, BIGINT()), rows)
///       .filter("a > 100")
///       .aggregate({Col("b")}, {DuckSql::parse("sum(a)")})
///       .build();
class DuckSql {
 public:
  /// Returns a PlanBuilder::Context whose SQL parser reads DuckDB SQL. The
  /// parser passes the values of an IN list as separate arguments.
  static PlanBuilder::Context context(
      const std::optional<std::string>& defaultConnectorId = std::nullopt,
      const std::optional<std::string>& defaultSchema = std::nullopt);

  /// Parses 'sql' into an untyped expression. Keeps the values of an IN list
  /// as one array argument.
  static ExprApi parse(const std::string& sql);
};

} // namespace facebook::axiom::logical_plan
