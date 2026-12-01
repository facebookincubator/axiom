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

#include "axiom/application/Explain.h"

#include <algorithm>
#include <cctype>
#include <optional>
#include <sstream>

#include <folly/json.h>

#include "axiom/common/CatalogSchemaTableName.h"
#include "axiom/graphviz/LogicalPlanDotPrinter.h"
#include "axiom/logical_plan/PlanPrinter.h"
#include "axiom/optimizer/MultiFragmentPlanPrinter.h"
#include "axiom/optimizer/NodePrinter.h"

namespace facebook::axiom::application {
namespace {

using Type = ExplainOptions::Type;
using Format = ExplainOptions::Format;

// The detail and estimates settings of TYPE EXECUTABLE. detail = 'summary'
// asks for the fragments and how they connect; estimates, which applies only
// to that, says whether they carry the optimizer's estimates.
struct ExecutableSettings {
  bool summary{false};
  bool estimates{true};
};

ExecutableSettings toExecutableSettings(
    const ExplainOptions::Settings& settings) {
  static constexpr std::string_view kDetail = "detail";
  static constexpr std::string_view kSummary = "summary";
  static constexpr std::string_view kEstimates = "estimates";

  for (const auto& setting : settings) {
    VELOX_USER_CHECK(
        setting.first == kDetail || setting.first == kEstimates,
        "Unrecognized EXPLAIN setting: {}. Accepted settings: {}, {}",
        setting.first,
        kDetail,
        kEstimates);
  }

  ExecutableSettings result;
  if (auto it = settings.find(std::string{kDetail}); it != settings.end()) {
    VELOX_USER_CHECK_EQ(
        it->second,
        kSummary,
        "Invalid {} value: {}. Expected: {}",
        kDetail,
        it->second,
        kSummary);
    result.summary = true;
  }
  if (auto it = settings.find(std::string{kEstimates}); it != settings.end()) {
    VELOX_USER_CHECK(
        result.summary,
        "EXPLAIN setting {} requires {} = '{}'",
        kEstimates,
        kDetail,
        kSummary);
    VELOX_USER_CHECK(
        it->second == "true" || it->second == "false",
        "Invalid {} value: {}. Expected: true or false",
        kEstimates,
        it->second);
    result.estimates = it->second == "true";
  }
  return result;
}

// Returns the pass the setting last_pass names, matched ignoring case, or
// std::nullopt when 'settings' has none.
std::optional<optimizer::Optimizer::Pass> toLastPass(
    const ExplainOptions::Settings& settings) {
  static constexpr std::string_view kLastPass = "last_pass";

  for (const auto& setting : settings) {
    VELOX_USER_CHECK_EQ(
        setting.first,
        kLastPass,
        "Unrecognized EXPLAIN setting: {}. Accepted settings: {}",
        setting.first,
        kLastPass);
  }

  auto it = settings.find(std::string{kLastPass});
  if (it == settings.end()) {
    return std::nullopt;
  }

  std::string name = it->second;
  std::transform(name.begin(), name.end(), name.begin(), [](unsigned char ch) {
    return std::toupper(ch);
  });

  const auto pass = optimizer::Optimizer::tryToPass(name);
  VELOX_USER_CHECK(
      pass.has_value(),
      "Invalid {} value: {}. Expected one of (case insensitive): {}",
      kLastPass,
      it->second,
      optimizer::Optimizer::allPassNames());
  return pass;
}

// Returns the table 'plan' creates or inserts into, or std::nullopt for any
// other plan, including a delete.
std::optional<CatalogSchemaTableName> toOutputTable(
    const logical_plan::LogicalPlanNode& plan) {
  if (!plan.is(logical_plan::NodeKind::kTableWrite)) {
    return std::nullopt;
  }
  const auto* write = plan.as<logical_plan::TableWriteNode>();
  if (write->writeKind() != logical_plan::WriteKind::kCreate &&
      write->writeKind() != logical_plan::WriteKind::kInsert) {
    return std::nullopt;
  }
  return CatalogSchemaTableName{write->connectorId(), write->tableName()};
}

} // namespace

// static
void Explain::check(const ExplainOptions& options) {
  VELOX_USER_CHECK(
      !options.analyze ||
          (options.type == Type::kExecutable &&
           options.format == Format::kText && options.settings.empty()),
      "EXPLAIN ANALYZE must be TYPE EXECUTABLE in FORMAT TEXT, with no settings");
  VELOX_USER_CHECK(
      !options.verbose || options.analyze,
      "EXPLAIN VERBOSE must be used with ANALYZE");

  const auto settings = options.type == Type::kExecutable
      ? toExecutableSettings(options.settings)
      : ExecutableSettings{};
  if (options.type == Type::kOptimized) {
    toLastPass(options.settings);
  }

  if (options.type != Type::kIo && options.type != Type::kValidate) {
    VELOX_USER_CHECK(
        options.format != Format::kJson || settings.summary,
        "Unsupported EXPLAIN format: JSON. JSON is supported for "
        "TYPE EXECUTABLE WITH (detail = 'summary') only.");

    VELOX_USER_CHECK(
        options.format != Format::kGraphviz || options.type == Type::kLogical,
        "EXPLAIN FORMAT GRAPHVIZ is not supported for TYPE {}",
        options.type);
  }

  VELOX_USER_CHECK(
      options.settings.empty() || options.type == Type::kOptimized ||
          options.type == Type::kExecutable,
      "EXPLAIN settings are not supported for TYPE {}",
      options.type);
}

// static
std::string Explain::logical(
    const logical_plan::LogicalPlanNode& plan,
    ExplainOptions::Format format) {
  if (format == Format::kGraphviz) {
    std::ostringstream out;
    graphviz::LogicalPlanDotPrinter::print(plan, out);
    return out.str();
  }
  return logical_plan::PlanPrinter::toText(plan);
}

// static
std::string Explain::optimized(
    optimizer::Optimizer& optimizer,
    const optimizer::MultiFragmentPlan::Options& planOptions,
    const ExplainOptions::Settings& settings) {
  const auto plan = optimizer.debugPlanTo(planOptions, toLastPass(settings));
  return optimizer::NodePrinter::toText(
      plan.root, {.estimates = plan.estimates});
}

// static
std::string Explain::executable(
    const optimizer::PlanAndStats& plan,
    ExplainOptions::Format format,
    const ExplainOptions::Settings& settings) {
  const auto executableSettings = toExecutableSettings(settings);
  if (!executableSettings.summary) {
    return plan.toString();
  }
  using Printer = optimizer::MultiFragmentPlanPrinter;
  if (format == Format::kJson) {
    return folly::toPrettyJson(
        executableSettings.estimates
            ? Printer::toSummaryJson(*plan.plan, plan.prediction)
            : Printer::toSummaryJson(*plan.plan));
  }
  return executableSettings.estimates
      ? Printer::toSummaryText(*plan.plan, plan.prediction)
      : Printer::toSummaryText(*plan.plan);
}

// static
std::string Explain::io(
    optimizer::Optimizer& optimizer,
    const logical_plan::LogicalPlanNode& plan) {
  return optimizer.explainIo(toOutputTable(plan));
}

} // namespace facebook::axiom::application
