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

#include "axiom/common/ExplainOptions.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/optimizer/Optimize.h"
#include "axiom/optimizer/PlanAndStats.h"

namespace facebook::axiom::application {

/// Renders what an EXPLAIN prints for a query the optimizer plans, from the
/// plans the application makes for it:
///
///   Explain::check(options);
///   switch (options.type) {
///     case ExplainOptions::Type::kLogical:
///       return Explain::logical(*logicalPlan, options.format);
///     case ExplainOptions::Type::kExecutable:
///       return Explain::executable(
///           optimizer.optimize(planOptions), options.format,
///           options.settings);
///     ...
///   }
class Explain {
 public:
  /// Checks that the format and settings of 'options' fit its type, that
  /// EXPLAIN ANALYZE is TYPE EXECUTABLE in FORMAT TEXT with no settings, and
  /// that VERBOSE comes with ANALYZE. TYPE GRAPH is not covered. The format of
  /// TYPE IO and TYPE VALIDATE is not checked: IO prints JSON, and VALIDATE
  /// prints whether the query is valid.
  ///
  /// @throws VeloxUserError naming the option that does not fit.
  static void check(const ExplainOptions& options);

  /// Returns TYPE LOGICAL: 'plan' as text or Graphviz.
  static std::string logical(
      const logical_plan::LogicalPlanNode& plan,
      ExplainOptions::Format format);

  /// Returns TYPE OPTIMIZED: the plan 'optimizer' has after the pass the
  /// setting last_pass names, matched ignoring case, or after all of them,
  /// with the estimate of each node once the leaf statistics are read.
  static std::string optimized(
      optimizer::Optimizer& optimizer,
      const optimizer::MultiFragmentPlan::Options& planOptions,
      const ExplainOptions::Settings& settings);

  /// Returns TYPE EXECUTABLE: the Velox plan of each fragment of 'plan'. With
  /// the setting detail = 'summary', the fragments and how they connect, as
  /// text or JSON, with the optimizer's estimates unless the setting
  /// estimates = 'false'.
  static std::string executable(
      const optimizer::PlanAndStats& plan,
      ExplainOptions::Format format,
      const ExplainOptions::Settings& settings);

  /// Returns TYPE IO, as JSON: the tables the plan of 'optimizer' reads, with
  /// the constraints its filters put on their columns, and the table 'plan'
  /// creates or inserts into.
  static std::string io(
      optimizer::Optimizer& optimizer,
      const logical_plan::LogicalPlanNode& plan);
};

} // namespace facebook::axiom::application
