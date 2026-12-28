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

#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>

#include "axiom/optimizer/FunctionRegistry.h"
#include "velox/common/vectorindex/LocalVectorIndex.h"

namespace facebook::velox::config {
class ConfigProvider;
} // namespace facebook::velox::config

namespace facebook::axiom::functions::prestosql {

/// Presto functions for Axiom: optimizer semantics, Velox registration, and the
/// query config that registration requires.
///
/// Example:
///   auto registry = PrestoFunctions::makeRegistry();
class PrestoFunctions {
 public:
  /// Registers Presto function semantics in 'registry', each function name
  /// prefixed with 'prefix'. 'prefix' must match the prefix passed to
  /// registerVeloxFunctions(), so the names the optimizer recognizes are the
  /// names Velox executes. Special forms are registered without the prefix.
  static void registerAll(
      optimizer::FunctionRegistry& registry,
      std::string_view prefix = "");

  /// Shortcut for creating a registry and calling registerAll() on it with no
  /// prefix.
  static std::shared_ptr<optimizer::FunctionRegistry> makeRegistry();

  /// Returns the formats of the vector indexes Presto functions build: "faiss",
  /// the format of vector_index_build, vector_index_pack and
  /// vector_index_train. A query that
  /// searches such indexes has them on its QueryCtx (see
  /// velox::common::vectorindex::LocalVectorIndexFormat::kRegistryKey).
  static std::shared_ptr<velox::common::vectorindex::LocalVectorIndexFormats>
  makeVectorIndexFormats();

  /// Registers Velox's Presto scalar, aggregate and window functions with
  /// 'prefix'. Scalars use ignoreTimeZoneLabel=true, which requires the
  /// properties in veloxQueryConfig(); makeConfigProvider() fixes them.
  /// Aggregates use companion functions and Presto-only signatures.
  static void registerVeloxFunctions(std::string_view prefix = "");

  /// Returns the query config that registerVeloxFunctions() requires, with
  /// qualified keys such as "presto.ignore_time_zone_label".
  static const std::unordered_map<std::string, std::string>& veloxQueryConfig();

  /// Returns the provider of Presto function session properties, with the
  /// properties in veloxQueryConfig() fixed and 'defaults' replacing the
  /// code defaults of others. Applications register it under
  /// velox::functions::prestosql::PrestoQueryConfig::kPrefix. Throws if
  /// 'defaults' names a fixed property.
  static std::shared_ptr<velox::config::ConfigProvider> makeConfigProvider(
      std::unordered_map<std::string, std::string> defaults);
};

} // namespace facebook::axiom::functions::prestosql
