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

#include <string>

#include <folly/container/F14Map.h>

#include "axiom/common/Enums.h"

namespace facebook::axiom {

/// What an EXPLAIN prints, and in what format. In Presto SQL, the options of
/// EXPLAIN (TYPE OPTIMIZED WITH (last_pass = 'x'), FORMAT TEXT), or of EXPLAIN
/// ANALYZE VERBOSE.
struct ExplainOptions {
  enum class Type {
    /// Logical plan. Input to the optimizer.
    kLogical,

    /// The v1 optimizer's query graph.
    kGraph,

    /// Optimized physical plan.
    kOptimized,

    /// Executable Velox plan.
    kExecutable,

    /// IO plan: input/output tables and partition column constraints.
    kIo,

    /// Parse and analyze only, reporting whether the query is valid. Produces
    /// no plan.
    kValidate,
  };

  AXIOM_DECLARE_EMBEDDED_ENUM_NAME(Type);

  enum class Format {
    /// Text for people to read.
    kText,

    /// A Graphviz DOT graph.
    kGraphviz,

    /// JSON for programs to read.
    kJson,
  };

  AXIOM_DECLARE_EMBEDDED_ENUM_NAME(Format);

  /// Settings by name, as Presto SQL writes them in
  /// TYPE <type> WITH (name = 'value'). The engine running the EXPLAIN decides
  /// what a name means and which types accept it.
  using Settings = folly::F14FastMap<std::string, std::string>;

  /// What to print.
  Type type{Type::kExecutable};

  /// How to print it.
  Format format{Format::kText};

  /// Settings particular to the type, such as last_pass for kOptimized.
  Settings settings;

  /// Runs the query and prints its plan with the runtime statistics of each
  /// operator. The type, format and settings do not apply to it.
  bool analyze{false};

  /// With 'analyze', also prints the counters particular to each operator.
  bool verbose{false};
};

} // namespace facebook::axiom

AXIOM_EMBEDDED_ENUM_FORMATTER(facebook::axiom::ExplainOptions, Type);
AXIOM_EMBEDDED_ENUM_FORMATTER(facebook::axiom::ExplainOptions, Format);
