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

#include "axiom/logical_plan/DuckSql.h"

#include "velox/parse/ExpressionsParser.h"

namespace facebook::axiom::logical_plan {

// static
PlanBuilder::Context DuckSql::context(
    const std::optional<std::string>& defaultConnectorId,
    const std::optional<std::string>& defaultSchema) {
  PlanBuilder::Context context{defaultConnectorId, defaultSchema};
  context.sqlParser = std::make_shared<velox::parse::DuckSqlExpressionsParser>(
      velox::parse::ParseOptions{.parseInListAsArray = false});
  return context;
}

// static
ExprApi DuckSql::parse(const std::string& sql) {
  return ExprApi{velox::parse::DuckSqlExpressionsParser().parseExpr(sql)};
}

} // namespace facebook::axiom::logical_plan
