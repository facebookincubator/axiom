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
#include <vector>

#include "axiom/common/ConfigRegistry.h"
#include "axiom/common/SessionConfig.h"
#include "axiom/connectors/ConnectorMetadataRegistry.h"
#include "axiom/connectors/ConnectorSession.h"
#include "velox/common/config/Config.h"
#include "velox/connectors/ConnectorRegistry.h"

namespace facebook::axiom::application {

/// Connects an application's session properties to the components that take
/// them. An application registers the providers it uses in a ConfigRegistry,
/// under prefixes of its choosing; addConnectorProviders registers the
/// connectors'. At query time the other functions read a session back as each
/// component's configuration, given those prefixes and connector ids.
///
///   SessionConfig session{registry};
///   session.set("execution.spill_enabled", "true");
///   velox::core::QueryConfig config{
///       SessionProperties::queryConfig(session, "execution", "presto")};
class SessionProperties {
 public:
  /// Adds the session properties of each connector in 'connectors' to
  /// 'registry' under the connector's id, such as "hive.<property>". A
  /// connector's properties come from two places, its Velox connector and its
  /// metadata in 'metadata', and the two must not use the same name. A
  /// connector without session properties is skipped, and so is metadata
  /// without a connector in 'connectors'.
  static void addConnectorProviders(
      ConfigRegistry& registry,
      const velox::connector::ConnectorRegistry::Registry& connectors,
      const connector::ConnectorMetadataRegistry::Registry& metadata);

  /// Returns the session properties that go into Velox's QueryConfig: those of
  /// Velox's query execution and of the function package, with defaults for
  /// any not set. A Velox property drops its prefix; a function property keeps
  /// it, so 'functionPrefix' must be the package's QueryConfig namespace
  /// without its trailing dot. For example, with "execution" and "presto":
  ///
  ///   execution.session_timezone     -> session_timezone
  ///   presto.array_agg_ignore_nulls  -> presto.array_agg_ignore_nulls
  static std::unordered_map<std::string, std::string> queryConfig(
      const SessionConfig& session,
      std::string_view executionPrefix,
      std::string_view functionPrefix);

  /// Returns the properties of each of 'connectorIds' that has any, for a
  /// ConnectorContext.
  static connector::ConnectorProperties connectorProperties(
      const SessionConfig& session,
      const std::vector<std::string>& connectorIds);

  /// Returns the properties of each of 'connectorIds' that has any, as the
  /// per-connector configs of a Velox QueryCtx.
  static std::
      unordered_map<std::string, std::shared_ptr<velox::config::ConfigBase>>
      connectorConfigs(
          const SessionConfig& session,
          const std::vector<std::string>& connectorIds);

  /// Returns 'connectorProperties' as the per-connector configs of a Velox
  /// QueryCtx.
  static std::unordered_map<
      std::string,
      std::shared_ptr<velox::config::ConfigBase>>
  connectorConfigs(const connector::ConnectorProperties& connectorProperties);
};

} // namespace facebook::axiom::application
