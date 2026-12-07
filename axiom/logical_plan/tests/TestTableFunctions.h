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

#include "axiom/logical_plan/TableFunction.h"

namespace facebook::axiom::logical_plan::test {

/// Table functions for tests. Each exercises a part of the table function
/// API:
///
///  - above_then_all(input row(k bigint), threshold bigint = 0)
///      -> row(k bigint): the rows of 'input' whose k exceeds 'threshold',
///    plus all rows of 'input', in no particular order. Reads its table twice.
///  - row_sum(input row(bigint, bigint)) -> row(total bigint): the sum of
///    each row's two columns, taken by position.
///  - repeat(input row(k T), count integer) and
///    repeat(input row(k T, count integer)) -> row(k array(T)): each k
///    repeated 'count' times, the count a constant or a column of 'input'.
///  - sequence(stop bigint) and sequence(start bigint, stop bigint,
///    step bigint = 1) -> row(sequential_number bigint): the numbers from
///    'start', or 1, to 'stop', 'step' apart.
///  - reachable(edges row(src bigint, dst bigint), source bigint)
///      -> row(vertex bigint): the vertices reachable from 'source' along
///    'edges', including 'source'. Expands into a recursive loop, which ends
///    only if no cycle is reachable from 'source'.
///  - connected_components: see axiom::sql::ConnectedComponents.
class TestTableFunctions {
 public:
  /// Registers the functions in 'registry', with expansions that call
  /// Presto's scalar functions, such as gt.
  static void registerPrestoFunctions(TableFunctionRegistry& registry);

  /// Registers the functions in 'registry', with expansions that call Spark's
  /// scalar functions, such as greaterthan.
  static void registerSparkFunctions(TableFunctionRegistry& registry);

  /// Returns a new registry with the functions registerPrestoFunctions()
  /// registers.
  static std::shared_ptr<TableFunctionRegistry> makePrestoRegistry();

  /// Returns a new registry with the functions registerSparkFunctions()
  /// registers.
  static std::shared_ptr<TableFunctionRegistry> makeSparkRegistry();

  /// Registers a function of 'signatures' and 'expand', owned by "test", under
  /// 'name'. Fails if 'name' is taken.
  static void registerFunction(
      TableFunctionRegistry& registry,
      std::string_view name,
      std::vector<TableFunctionSignature::Builder> signatures,
      TableFunction::Expander expand);

  /// Registers a function of one signature.
  static void registerFunction(
      TableFunctionRegistry& registry,
      std::string_view name,
      TableFunctionSignature::Builder signature,
      TableFunction::Expander expand);
};

} // namespace facebook::axiom::logical_plan::test
