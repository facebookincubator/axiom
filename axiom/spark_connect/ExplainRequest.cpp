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

#include "axiom/spark_connect/ExplainRequest.h"

#include <fmt/format.h>
#include "axiom/spark_connect/explain.pb.h" // @manual=fbcode//axiom/spark_connect:explain_proto-cpp
#include "velox/common/base/Exceptions.h"

namespace axiom::spark_connect {

using facebook::axiom::ExplainOptions;

ExplainRequest ExplainRequest::fromSparkExplain(
    const spark::connect::AnalyzePlanRequest::Explain& explain) {
  using SparkExplain = spark::connect::AnalyzePlanRequest::Explain;
  static constexpr std::string_view kLogical = "== Axiom Logical Plan ==\n";
  static constexpr std::string_view kOptimized = "== Axiom Optimized Plan ==\n";
  static constexpr std::string_view kSummary = "== Velox Plan Summary ==\n";
  static constexpr std::string_view kPhysical =
      "== Velox Physical Plan (MultiFragmentPlan) ==\n";

  const Section physical{
      kPhysical, ExplainOptions{.type = ExplainOptions::Type::kExecutable}};
  std::vector<Section> sections;
  switch (explain.explain_mode()) {
    case SparkExplain::EXPLAIN_MODE_UNSPECIFIED:
    case SparkExplain::EXPLAIN_MODE_SIMPLE:
      sections = {physical};
      break;
    case SparkExplain::EXPLAIN_MODE_EXTENDED:
      sections = {
          {kLogical, ExplainOptions{.type = ExplainOptions::Type::kLogical}},
          physical};
      break;
    case SparkExplain::EXPLAIN_MODE_FORMATTED:
      sections = {
          {kSummary,
           ExplainOptions{
               .type = ExplainOptions::Type::kExecutable,
               .settings = {{"detail", "summary"}, {"estimates", "false"}}}},
          physical};
      break;
    case SparkExplain::EXPLAIN_MODE_COST:
      sections = {
          {kOptimized,
           ExplainOptions{.type = ExplainOptions::Type::kOptimized}}};
      break;
    case SparkExplain::EXPLAIN_MODE_CODEGEN:
      VELOX_USER_FAIL(
          "df.explain mode codegen is not supported: Velox does not generate code");
    default:
      VELOX_NYI(
          "Explain mode is not supported: {}",
          static_cast<int>(explain.explain_mode()));
  }
  return {explain.plan(), std::move(sections)};
}

ExplainRequest ExplainRequest::fromAxiomExplain(
    const google::protobuf::Any& extension) {
  AxiomExplain axiomExplain;
  const bool unpacked = extension.UnpackTo(&axiomExplain);
  VELOX_USER_CHECK(
      unpacked, "Command extension is not supported: {}", extension.type_url());
  spark::connect::Plan plan;
  const bool parsed = plan.ParseFromString(axiomExplain.plan());
  VELOX_USER_CHECK(
      parsed, "AxiomExplain plan must be a serialized spark.connect.Plan");

  const auto type = axiomExplain.type().empty()
      ? std::optional{ExplainOptions{}.type}
      : ExplainOptions::tryToType(axiomExplain.type());
  VELOX_USER_CHECK(
      type.has_value(),
      "Unknown EXPLAIN type: {}. Expected one of: {}",
      axiomExplain.type(),
      ExplainOptions::allTypeNames());
  const auto format = axiomExplain.format().empty()
      ? std::optional{ExplainOptions{}.format}
      : ExplainOptions::tryToFormat(axiomExplain.format());
  VELOX_USER_CHECK(
      format.has_value(),
      "Unknown EXPLAIN format: {}. Expected one of: {}",
      axiomExplain.format(),
      ExplainOptions::allFormatNames());
  ExplainOptions::Settings settings;
  for (const auto& [name, value] : axiomExplain.settings()) {
    settings.emplace(name, value);
  }
  return {
      std::move(plan),
      {{/*header=*/{},
        ExplainOptions{
            .type = *type,
            .format = *format,
            .settings = std::move(settings),
            .analyze = axiomExplain.analyze(),
            .verbose = axiomExplain.verbose(),
        }}}};
}

std::string ExplainRequest::text(
    const std::vector<std::string>& printed) const {
  VELOX_CHECK_EQ(printed.size(), sections_.size());
  std::string result;
  for (size_t i = 0; i < sections_.size(); ++i) {
    if (i > 0) {
      result += "\n\n";
    }
    result += fmt::format("{}{}", sections_[i].header, printed[i]);
  }
  return result;
}

} // namespace axiom::spark_connect
