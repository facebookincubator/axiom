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
#include <string_view>
#include <vector>

#include <google/protobuf/any.pb.h>
#include "axiom/common/ExplainOptions.h"
#include "axiom/spark_connect/third-party/protos/base.pb.h" // @manual=fbcode//axiom/spark_connect/third-party/protos:spark_connect_proto-cpp

namespace axiom::spark_connect {

/// What a Spark Connect client asks to EXPLAIN: a query and the Axiom EXPLAIN
/// options to print it with, so every server that answers prints the same
/// text.
///
/// A client asks in one of two ways:
/// - df.explain(mode), an AnalyzePlan request. It prints one or more
///   sections, each a header and what Axiom's EXPLAIN prints for one set of
///   options. For example, extended prints the logical plan, then the
///   executable plan.
/// - axiom.pyspark.explain, a command whose extension is an AxiomExplain. It
///   prints one section, without a header, for the options it carries.
///
/// A server translates plan(), prints each of sections() for that query, and
/// returns text() of what it printed. A failure in any section fails the
/// request.
///
/// Invariants:
/// - sections() is not empty.
/// - Only AxiomExplain's single section has an empty header.
class ExplainRequest {
 public:
  /// One section of the text: 'header', then what Axiom's EXPLAIN prints for
  /// 'options'.
  struct Section {
    /// Names the section, ending with a newline. Points at static storage.
    std::string_view header;
    facebook::axiom::ExplainOptions options;
  };

  /// Returns the request of df.explain in the mode 'explain' asks for. Fails
  /// for codegen, which has no Velox equivalent.
  static ExplainRequest fromSparkExplain(
      const spark::connect::AnalyzePlanRequest::Explain& explain);

  /// Returns the request of 'extension', an AxiomExplain. An unset type or
  /// format takes its default. Fails if 'extension' is not an AxiomExplain,
  /// if its plan does not parse, or if it names an unknown type or format.
  /// Does not check that the options go together: see
  /// application::Explain::check.
  static ExplainRequest fromAxiomExplain(
      const google::protobuf::Any& extension);

  /// The query to explain.
  const spark::connect::Plan& plan() const {
    return plan_;
  }

  const std::vector<Section>& sections() const {
    return sections_;
  }

  /// Returns each section's header followed by its entry of 'printed', what
  /// Axiom's EXPLAIN printed for its options, separated by blank lines.
  /// 'printed' has one entry per section, in order.
  std::string text(const std::vector<std::string>& printed) const;

 private:
  ExplainRequest(spark::connect::Plan plan, std::vector<Section> sections)
      : plan_{std::move(plan)}, sections_{std::move(sections)} {}

  spark::connect::Plan plan_;
  std::vector<Section> sections_;
};

} // namespace axiom::spark_connect
