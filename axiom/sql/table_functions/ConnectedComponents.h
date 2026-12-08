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

#include <string_view>

#include "axiom/logical_plan/TableFunction.h"

namespace axiom::sql {

/// Registers a table function that labels each vertex of a graph with the
/// smallest vertex of its weakly connected component:
///
///   name(edges row(src bigint, dst bigint), hints map(varchar, varchar))
///     -> row(vertex bigint, label bigint)
///
/// Each endpoint of 'edges' is a vertex; an edge links its endpoints in either
/// direction. An edge with a null endpoint is ignored. The function expands
/// into a fixed-point loop whose state is keyed on the vertex. Each iteration
/// gives each vertex the smaller of the smallest label its neighbors send and
/// the label of its label (pointer jumping). The loop stops when no label
/// changes, and fails after 100 iterations.
///
/// Hints:
/// - force_ship_keys: 'true' makes the jump join ship its keys (see
///   JoinNode::kShipLeftKeys). 'false', the default, lets the optimizer choose
///   how the join moves rows, key shipping included.
///
/// The expansion calls scalar functions, whose names differ between dialects:
/// registerPresto() uses Presto's, registerSpark() Spark's.
///
/// Example:
///
///   TableFunctionRegistry registry;
///   ConnectedComponents::registerPresto(
///       registry, ConnectedComponents::kName);
///
///   SELECT * FROM TABLE(connected_components(TABLE(edges)))
///
///   SELECT * FROM TABLE(connected_components(
///     TABLE(edges), hints => MAP(ARRAY['force_ship_keys'], ARRAY['true'])))
class ConnectedComponents {
 public:
  /// The name to register the function under, unless the caller needs another.
  static constexpr std::string_view kName{"connected_components"};

  /// Registers the function under 'name', calling Presto's scalar functions.
  /// Returns false if 'name' is taken.
  static bool registerPresto(
      facebook::axiom::logical_plan::TableFunctionRegistry& registry,
      std::string_view name);

  /// Registers the function under 'name', calling Spark's scalar functions.
  /// Returns false if 'name' is taken.
  static bool registerSpark(
      facebook::axiom::logical_plan::TableFunctionRegistry& registry,
      std::string_view name);
};

} // namespace axiom::sql
