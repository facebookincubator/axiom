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

#include "axiom/application/SessionProperties.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "axiom/connectors/tests/TestConnector.h"
#include "velox/connectors/tpch/TpchConnector.h"
#include "velox/core/QueryConfig.h"
#include "velox/core/QueryConfigProvider.h"
#include "velox/functions/prestosql/PrestoConfigProvider.h"
#include "velox/functions/prestosql/PrestoQueryConfig.h"

namespace facebook::axiom::application {
namespace {

using velox::core::QueryConfig;
using velox::functions::prestosql::PrestoQueryConfig;

std::shared_ptr<const ConfigRegistry> makeRegistry() {
  auto registry = std::make_shared<ConfigRegistry>();
  registry->add(
      "execution", std::make_shared<velox::core::QueryConfigProvider>());
  registry->add(
      PrestoQueryConfig::kPrefix,
      std::make_shared<velox::functions::prestosql::PrestoConfigProvider>());
  registry->add("c", std::make_shared<velox::core::QueryConfigProvider>());
  return registry;
}

TEST(SessionPropertiesTest, addConnectorProviders) {
  // 'both' has its Velox connector's properties and its metadata's; 'velox'
  // has no metadata in the metadata registry, so only the Velox connector's;
  // 'none' has neither.
  auto connectors = velox::connector::ConnectorRegistry::create();
  auto metadata = connector::ConnectorMetadataRegistry::create();
  auto both = std::make_shared<connector::TestConnector>("both");
  connectors->insert("both", both);
  metadata->insert("both", both->metadata());
  connectors->insert(
      "velox", std::make_shared<connector::TestConnector>("velox"));
  connectors->insert(
      "none",
      std::make_shared<velox::connector::tpch::TpchConnector>(
          "none",
          std::make_shared<velox::config::ConfigBase>(
              std::unordered_map<std::string, std::string>{}),
          /*executor=*/nullptr));

  ConfigRegistry registry;
  SessionProperties::addConnectorProviders(registry, *connectors, *metadata);

  using connector::TestConfigProvider;
  using connector::TestMetadataConfigProvider;
  EXPECT_TRUE(registry.contains(
      fmt::format("both.{}", TestConfigProvider::kValidateTableVersions)));
  EXPECT_TRUE(registry.contains(
      fmt::format("both.{}", TestMetadataConfigProvider::kMetadataProperty)));
  EXPECT_TRUE(registry.contains(
      fmt::format("velox.{}", TestConfigProvider::kValidateTableVersions)));
  EXPECT_FALSE(registry.contains(
      fmt::format("velox.{}", TestMetadataConfigProvider::kMetadataProperty)));
  EXPECT_FALSE(registry.hasPrefix("none"));
}

TEST(SessionPropertiesTest, queryConfig) {
  SessionConfig session{makeRegistry()};
  session.set("execution", QueryConfig::kSessionTimezone, "Asia/Tokyo");
  session.set(
      PrestoQueryConfig::kPrefix,
      PrestoQueryConfig::kArrayAggIgnoreNulls,
      "true");

  const auto config = SessionProperties::queryConfig(
      session, "execution", PrestoQueryConfig::kPrefix);
  EXPECT_EQ(config.at(QueryConfig::kSessionTimezone), "Asia/Tokyo");
  EXPECT_EQ(
      config.at(
          PrestoQueryConfig::qualify(PrestoQueryConfig::kArrayAggIgnoreNulls)),
      "true");
  EXPECT_EQ(QueryConfig{config}.sessionTimezone(), "Asia/Tokyo");
}

TEST(SessionPropertiesTest, connectors) {
  SessionConfig session{makeRegistry()};
  session.set("c", QueryConfig::kSessionTimezone, "Asia/Tokyo");

  const auto properties =
      SessionProperties::connectorProperties(session, {"c", "missing"});
  EXPECT_THAT(properties, testing::SizeIs(1));
  EXPECT_EQ(properties.at("c").at(QueryConfig::kSessionTimezone), "Asia/Tokyo");

  const auto configs =
      SessionProperties::connectorConfigs(session, {"c", "missing"});
  EXPECT_THAT(configs, testing::SizeIs(1));
  EXPECT_EQ(
      configs.at("c")->get<std::string>(QueryConfig::kSessionTimezone),
      "Asia/Tokyo");
}

} // namespace
} // namespace facebook::axiom::application
