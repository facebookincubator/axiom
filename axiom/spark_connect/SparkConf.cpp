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

#include "axiom/spark_connect/SparkConf.h"
#include "axiom/spark_connect/SparkConfDefaults.h"

#include <algorithm>

#include <fmt/format.h>
#include <folly/String.h>

#include "velox/common/base/Exceptions.h"
#include "velox/core/QueryConfig.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"

namespace axiom::spark_connect {
namespace {

// Returns Spark's default for config 'key', or nullopt for a config without
// one.
std::optional<std::string_view> sparkDefault(std::string_view key) {
  static const folly::F14FastMap<std::string_view, std::string_view> kDefaults{
      kSparkConfDefaults.begin(), kSparkConfDefaults.end()};
  if (auto it = kDefaults.find(key); it != kDefaults.end()) {
    return it->second;
  }
  return std::nullopt;
}

// Returns the config a default of the form "<value of KEY>" names, or nullopt
// for any other default.
std::optional<std::string> referencedConfig(std::string_view defaultValue) {
  constexpr std::string_view kPrefix{"<value of "};
  if (defaultValue.starts_with(kPrefix) && defaultValue.ends_with('>')) {
    return std::string(defaultValue.substr(
        kPrefix.size(), defaultValue.size() - kPrefix.size() - 1));
  }
  return std::nullopt;
}

// Adds 'key' to 'response', with 'value' if it has one.
void addPair(
    spark::connect::ConfigResponse& response,
    const std::string& key,
    const std::optional<std::string>& value) {
  auto* pair = response.add_pairs();
  pair->set_key(key);
  if (value.has_value()) {
    pair->set_value(*value);
  }
}

// Returns the unimplemented setting 'key' names, if any.
const SparkConf::UnimplementedSetting* findUnimplemented(std::string_view key) {
  for (const auto& setting : SparkConf::kUnimplementedSettings) {
    if (setting.key == key) {
      return &setting;
    }
  }
  return nullptr;
}

constexpr std::string_view kCatalogPrefix{"spark.sql.catalog."};

} // namespace

SparkConf::SparkConf(
    std::shared_ptr<const facebook::axiom::ConfigRegistry> registry,
    std::string_view optimizerPrefix,
    std::string_view executionPrefix,
    std::string_view sparkFunctionsPrefix,
    std::string_view applicationPrefix)
    : registry_(std::move(registry)),
      prefixes_{
          {"spark.axiom.optimizer.", fmt::format("{}.", optimizerPrefix)},
          {"spark.velox.", fmt::format("{}.", executionPrefix)},
          {fmt::format("spark.{}.", applicationPrefix),
           fmt::format("{}.", applicationPrefix)},
      },
      componentPrefixes_{
          std::string(optimizerPrefix),
          std::string(executionPrefix),
          std::string(sparkFunctionsPrefix),
          std::string(applicationPrefix),
      },
      ansiEnabledProperty_{fmt::format(
          "{}.{}",
          sparkFunctionsPrefix,
          facebook::velox::functions::sparksql::SparkQueryConfig::
              kAnsiEnabled)},
      timeZoneProperty_{fmt::format(
          "{}.{}",
          executionPrefix,
          facebook::velox::core::QueryConfig::kSessionTimezone)},
      session_{registry_} {
  session_.set(timeZoneProperty_, kSessionTimeZone.supportedValue);
}

std::optional<std::string> SparkConf::axiomName(std::string_view key) const {
  if (key == "spark.sql.ansi.enabled") {
    return ansiEnabledProperty_;
  }
  for (const auto& [sparkPrefix, axiomPrefix] : prefixes_) {
    if (key.starts_with(sparkPrefix) && key.size() > sparkPrefix.size()) {
      return axiomPrefix + std::string(key.substr(sparkPrefix.size()));
    }
  }
  // spark.sql.catalog.<catalog>.<property>, for a catalog that is a connector.
  // spark.sql.catalog.<catalog> alone names a Spark catalog's class.
  if (key.starts_with(kCatalogPrefix)) {
    const auto name = key.substr(kCatalogPrefix.size());
    const auto dot = name.find('.');
    if (dot == std::string_view::npos || dot + 1 == name.size()) {
      return std::nullopt;
    }
    const auto catalog = name.substr(0, dot);
    const bool isConnector = registry_->hasPrefix(catalog) &&
        std::find(
            componentPrefixes_.begin(), componentPrefixes_.end(), catalog) ==
            componentPrefixes_.end();
    if (isConnector) {
      return std::string(name);
    }
  }
  return std::nullopt;
}

bool SparkConf::ansiEnabled() const {
  // The session stores a boolean property in lowercase.
  return session_.effectiveValue(ansiEnabledProperty_) == "true";
}

std::optional<std::string> SparkConf::pythonInterpreter() const {
  if (auto it = settings_.find(std::string(kPythonInterpreter));
      it != settings_.end()) {
    return it->second;
  }
  return std::nullopt;
}

std::vector<std::string> SparkConf::archives() const {
  std::vector<std::string> archives;
  if (auto it = settings_.find(std::string(kArchives)); it != settings_.end()) {
    std::vector<std::string_view> parts;
    folly::split(',', it->second, parts);
    for (const std::string_view part : parts) {
      if (const folly::StringPiece archive = folly::trimWhitespace(part);
          !archive.empty()) {
        archives.emplace_back(archive);
      }
    }
  }
  return archives;
}

std::optional<std::string> SparkConf::value(const std::string& key) const {
  if (auto it = settings_.find(key); it != settings_.end()) {
    return it->second;
  }
  if (const auto* unimplemented = findUnimplemented(key)) {
    return std::string(unimplemented->supportedValue);
  }
  if (const auto name = axiomName(key); name && registry_->contains(*name)) {
    return session_.effectiveValue(*name);
  }
  if (const auto defaultValue = sparkDefault(key)) {
    if (const auto referenced = referencedConfig(*defaultValue)) {
      return value(*referenced);
    }
    return std::string(*defaultValue);
  }
  return std::nullopt;
}

void SparkConf::set(
    const std::string& key,
    const std::string& value,
    spark::connect::ConfigResponse& response) {
  const auto name = axiomName(key);
  const auto* unimplemented =
      name == timeZoneProperty_ ? &kSessionTimeZone : findUnimplemented(key);
  if (unimplemented != nullptr) {
    VELOX_USER_CHECK(
        value == unimplemented->supportedValue,
        "{}: {}",
        unimplemented->error,
        value);
  } else if (name.has_value()) {
    session_.set(*name, value);
  } else if (key != kPythonInterpreter && key != kArchives) {
    response.add_warnings(
        fmt::format("Config has no effect in Collagen: {}", key));
  }
  settings_[key] = value;
}

void SparkConf::unset(const std::string& key) {
  const auto name = axiomName(key);
  if (name.has_value() && name != timeZoneProperty_ &&
      registry_->contains(*name)) {
    session_.reset(*name);
  }
  settings_.erase(key);
}

void SparkConf::apply(
    const spark::connect::ConfigRequest::Operation& operation,
    spark::connect::ConfigResponse& response) {
  using Operation = spark::connect::ConfigRequest::Operation;
  switch (operation.op_type_case()) {
    case Operation::kSet:
      for (const auto& pair : operation.set().pairs()) {
        set(pair.key(), pair.value(), response);
      }
      break;
    case Operation::kGet:
      for (const auto& key : operation.get().keys()) {
        std::optional<std::string> keyValue = value(key);
        VELOX_USER_CHECK(keyValue.has_value(), "Config is not set: {}", key);
        addPair(response, key, keyValue);
      }
      break;
    case Operation::kGetWithDefault:
      for (const auto& pair : operation.get_with_default().pairs()) {
        std::optional<std::string> keyValue;
        if (auto it = settings_.find(pair.key()); it != settings_.end()) {
          keyValue = it->second;
        } else if (pair.has_value()) {
          keyValue = pair.value();
        }
        addPair(response, pair.key(), keyValue);
      }
      break;
    case Operation::kGetOption:
      for (const auto& key : operation.get_option().keys()) {
        addPair(response, key, value(key));
      }
      break;
    case Operation::kGetAll: {
      const auto& prefix = operation.get_all().prefix();
      std::vector<std::string> keys;
      for (const auto& [key, _] : settings_) {
        if (key.starts_with(prefix)) {
          keys.push_back(key);
        }
      }
      std::sort(keys.begin(), keys.end());
      for (const auto& key : keys) {
        addPair(response, key, settings_.at(key));
      }
      break;
    }
    case Operation::kUnset:
      for (const auto& key : operation.unset().keys()) {
        unset(key);
      }
      break;
    case Operation::kIsModifiable:
      // Spark reports whether a setting can be set while the session runs.
      for (const auto& key : operation.is_modifiable().keys()) {
        const auto name = axiomName(key);
        const bool modifiable = findUnimplemented(key) != nullptr ||
            (name.has_value() && registry_->contains(*name));
        addPair(response, key, modifiable ? "true" : "false");
      }
      break;
    case Operation::OP_TYPE_NOT_SET:
      VELOX_USER_FAIL("Config operation is not set");
  }
}

} // namespace axiom::spark_connect
