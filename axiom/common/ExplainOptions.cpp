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

#include "axiom/common/ExplainOptions.h"

namespace facebook::axiom {
namespace {

const auto& typeNames() {
  static const folly::F14FastMap<ExplainOptions::Type, std::string_view>
      kNames = {
          {ExplainOptions::Type::kLogical, "LOGICAL"},
          {ExplainOptions::Type::kGraph, "GRAPH"},
          {ExplainOptions::Type::kOptimized, "OPTIMIZED"},
          {ExplainOptions::Type::kExecutable, "EXECUTABLE"},
          {ExplainOptions::Type::kIo, "IO"},
          {ExplainOptions::Type::kValidate, "VALIDATE"},
      };
  return kNames;
}

const auto& formatNames() {
  static const folly::F14FastMap<ExplainOptions::Format, std::string_view>
      kNames = {
          {ExplainOptions::Format::kText, "TEXT"},
          {ExplainOptions::Format::kGraphviz, "GRAPHVIZ"},
          {ExplainOptions::Format::kJson, "JSON"},
      };
  return kNames;
}

} // namespace

AXIOM_DEFINE_EMBEDDED_ENUM_NAME(ExplainOptions, Type, typeNames);
AXIOM_DEFINE_EMBEDDED_ENUM_NAME(ExplainOptions, Format, formatNames);

} // namespace facebook::axiom
