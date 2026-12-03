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

// Tests for ConfigRegistry and SessionConfig.
//
// Uses a TestConfigProvider that declares a few properties of
// different types to exercise:
// - Registry: add, resolve, all, duplicate prefix, unknown property
// - SessionConfig: set, get, reset, getAll, type validation, all()

#include "axiom/common/SessionConfig.h"
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "velox/common/base/Exceptions.h"
#include "velox/common/base/tests/GTestUtils.h"

using namespace facebook::axiom;
using namespace facebook::velox::config;

namespace {

class TestConfigProvider : public ConfigProvider {
 public:
  std::vector<ConfigProperty> properties() const override {
    return {
        {"flag_a", ConfigPropertyType::kBoolean, "true", "A boolean flag."},
        {"count", ConfigPropertyType::kInteger, "10", "An integer count."},
        {"ratio", ConfigPropertyType::kDouble, "0.5", "A double ratio."},
        {"label", ConfigPropertyType::kString, std::nullopt, "A string label."},
        {"fixed_flag",
         ConfigPropertyType::kBoolean,
         "true",
         "A fixed flag.",
         /*fixed=*/true},
    };
  }

  std::string normalize(std::string_view name, std::string_view value)
      const override {
    // Normalize label to lowercase (simulates enum-like normalization).
    if (name == "label") {
      auto lower = std::string(value);
      std::transform(lower.begin(), lower.end(), lower.begin(), ::tolower);
      return lower;
    }
    return std::string(value);
  }
};

class SessionConfigTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto registry = std::make_shared<ConfigRegistry>();
    registry->add("test", std::make_shared<TestConfigProvider>());
    registry_ = registry;
    config_ = std::make_unique<SessionConfig>(registry_);
  }

  // Finds an entry by property name in the all() result.
  SessionConfig::Entry findEntry(std::string_view name) const {
    auto entries = config_->all();
    auto it = std::find_if(entries.begin(), entries.end(), [&](const auto& e) {
      return e.property.name == name;
    });
    VELOX_CHECK(it != entries.end(), "Property not found: {}", name);
    return *it;
  }

  std::shared_ptr<const ConfigRegistry> registry_;
  std::unique_ptr<SessionConfig> config_;
};

TEST_F(SessionConfigTest, getDefault) {
  EXPECT_EQ(config_->effectiveValue("test.flag_a"), "true");
  EXPECT_EQ(config_->effectiveValue("test.count"), "10");
  EXPECT_EQ(config_->effectiveValue("test.ratio"), "0.5");
  EXPECT_EQ(config_->effectiveValue("test.label"), std::nullopt);
}

TEST_F(SessionConfigTest, setAndGet) {
  EXPECT_TRUE(config_->set("test.flag_a", "false"));
  EXPECT_EQ(config_->effectiveValue("test.flag_a"), "false");

  // Setting same value returns false.
  EXPECT_FALSE(config_->set("test.flag_a", "false"));
}

TEST_F(SessionConfigTest, resetToDefault) {
  config_->set("test.flag_a", "false");
  EXPECT_TRUE(config_->reset("test.flag_a"));
  EXPECT_EQ(config_->effectiveValue("test.flag_a"), "true");

  // Reset when not overridden returns false.
  EXPECT_FALSE(config_->reset("test.flag_a"));
}

TEST_F(SessionConfigTest, typeValidation) {
  VELOX_ASSERT_THROW(
      config_->set("test.flag_a", "banana"), "Expected boolean value");
  VELOX_ASSERT_THROW(
      config_->set("test.count", "abc"), "Expected integer value");
  VELOX_ASSERT_THROW(
      config_->set("test.ratio", "xyz"), "Expected double value");

  // String accepts anything.
  EXPECT_NO_THROW(config_->set("test.label", "anything"));
}

TEST_F(SessionConfigTest, unknownProperty) {
  VELOX_ASSERT_THROW(
      config_->effectiveValue("test.nonexistent"), "Unknown session property");
  VELOX_ASSERT_THROW(
      config_->effectiveValue("unknown.flag"),
      "Unknown session property prefix");
  VELOX_ASSERT_THROW(
      config_->effectiveValue("noDotPrefix"),
      "Session property must be prefix-qualified");

  // The registry answers the same lookups without throwing.
  EXPECT_TRUE(registry_->contains("test.count"));
  EXPECT_FALSE(registry_->contains("test.nonexistent"));
  EXPECT_FALSE(registry_->contains("unknown.flag"));
  EXPECT_FALSE(registry_->contains("noDotPrefix"));
  EXPECT_TRUE(registry_->hasPrefix("test"));
  EXPECT_FALSE(registry_->hasPrefix("unknown"));
}

TEST_F(SessionConfigTest, effective) {
  config_->set("test.flag_a", "false");
  auto props = config_->effectiveValues("test");

  EXPECT_EQ(props["flag_a"], "false"); // overridden
  EXPECT_EQ(props["count"], "10"); // default
  EXPECT_EQ(props["ratio"], "0.5"); // default
  // "label" has no default, not set — absent from map.
  EXPECT_EQ(props.find("label"), props.end());
}

TEST_F(SessionConfigTest, allEntries) {
  config_->set("test.count", "42");
  std::vector<std::string> names;
  for (const auto& entry : config_->all()) {
    names.push_back(entry.property.name);
  }
  // fixed_flag is fixed, so all() leaves it out.
  EXPECT_THAT(
      names,
      testing::UnorderedElementsAre("flag_a", "count", "ratio", "label"));

  auto entry = findEntry("count");
  EXPECT_EQ(entry.currentValue, "42");
  EXPECT_TRUE(entry.isOverridden);
}

TEST_F(SessionConfigTest, fixedProperty) {
  constexpr std::string_view kFixedError =
      "Fixed session property cannot be changed: test.fixed_flag";

  EXPECT_EQ(config_->effectiveValue("test.fixed_flag"), "true");
  EXPECT_EQ(config_->effectiveValues("test").at("fixed_flag"), "true");

  VELOX_ASSERT_USER_THROW(
      config_->set("test.fixed_flag", "false"), kFixedError);
  VELOX_ASSERT_USER_THROW(config_->reset("test.fixed_flag"), kFixedError);
  VELOX_ASSERT_USER_THROW(
      config_->validate("test.fixed_flag", "false"), kFixedError);
  VELOX_ASSERT_USER_THROW(config_->validate("test.fixed_flag"), kFixedError);

  // The failed set and reset leave the fixed value in place.
  EXPECT_EQ(config_->effectiveValue("test.fixed_flag"), "true");
  EXPECT_EQ(config_->effectiveValues("test").at("fixed_flag"), "true");
}

TEST_F(SessionConfigTest, normalize) {
  // Boolean normalization: normalizeType lowercases booleans.
  config_->set("test.flag_a", "FALSE");
  EXPECT_EQ(config_->effectiveValue("test.flag_a"), "false");

  // Setting to the default (after normalization) clears the override.
  config_->set("test.flag_a", "TRUE");
  EXPECT_EQ(config_->effectiveValue("test.flag_a"), "true");

  // Verify the override was actually cleared, not just storing "true".
  EXPECT_FALSE(findEntry("flag_a").isOverridden);

  // Provider normalization: label is lowercased by the provider.
  config_->set("test.label", "Hello");
  EXPECT_EQ(config_->effectiveValue("test.label"), "hello");
}

TEST_F(SessionConfigTest, validateValueValid) {
  // Valid values pass validation without throwing.
  EXPECT_NO_THROW(config_->validate("test.flag_a", "false"));
  EXPECT_NO_THROW(config_->validate("test.count", "42"));
  EXPECT_NO_THROW(config_->validate("test.ratio", "1.5"));
  EXPECT_NO_THROW(config_->validate("test.label", "anything"));

  // validate() must not mutate the session: nothing is overridden and
  // effective values stay at their defaults.
  EXPECT_EQ(config_->effectiveValue("test.flag_a"), "true");
  EXPECT_EQ(config_->effectiveValue("test.count"), "10");
  EXPECT_FALSE(findEntry("flag_a").isOverridden);
  EXPECT_FALSE(findEntry("count").isOverridden);
}

TEST_F(SessionConfigTest, validateValueTypeErrors) {
  // Same type validation as set(), but without mutating state.
  VELOX_ASSERT_THROW(
      config_->validate("test.flag_a", "banana"), "Expected boolean value");
  VELOX_ASSERT_THROW(
      config_->validate("test.count", "abc"), "Expected integer value");
  VELOX_ASSERT_THROW(
      config_->validate("test.ratio", "xyz"), "Expected double value");

  // A failed validation leaves the session unchanged.
  EXPECT_FALSE(findEntry("flag_a").isOverridden);
  EXPECT_FALSE(findEntry("count").isOverridden);
  EXPECT_FALSE(findEntry("ratio").isOverridden);
}

TEST_F(SessionConfigTest, validateValueUnknownProperty) {
  VELOX_ASSERT_THROW(
      config_->validate("test.nonexistent", "1"), "Unknown session property");
  VELOX_ASSERT_THROW(
      config_->validate("unknown.flag", "true"),
      "Unknown session property prefix");
  VELOX_ASSERT_THROW(
      config_->validate("noDotPrefix", "x"),
      "Session property must be prefix-qualified");
}

TEST_F(SessionConfigTest, validateName) {
  // Known properties validate without throwing and do not mutate state.
  EXPECT_NO_THROW(config_->validate("test.flag_a"));
  EXPECT_NO_THROW(config_->validate("test.label"));
  EXPECT_FALSE(findEntry("flag_a").isOverridden);

  // Unknown name/prefix/unqualified all throw, mirroring resolve().
  VELOX_ASSERT_THROW(
      config_->validate("test.nonexistent"), "Unknown session property");
  VELOX_ASSERT_THROW(
      config_->validate("unknown.flag"), "Unknown session property prefix");
  VELOX_ASSERT_THROW(
      config_->validate("noDotPrefix"),
      "Session property must be prefix-qualified");
}

TEST_F(SessionConfigTest, validateUsesProviderNormalization) {
  // Provider normalization runs during validation (label is lowercased
  // internally) but the result is discarded — the session is not modified.
  EXPECT_NO_THROW(config_->validate("test.label", "Hello"));
  EXPECT_EQ(config_->effectiveValue("test.label"), std::nullopt);
  EXPECT_FALSE(findEntry("label").isOverridden);
}

TEST_F(SessionConfigTest, validateDoesNotAffectSetAndReset) {
  // Interleaving validate() with set()/reset() does not change their behavior.
  config_->validate("test.count", "42");
  EXPECT_EQ(config_->effectiveValue("test.count"), "10"); // still default

  EXPECT_TRUE(config_->set("test.count", "42"));
  EXPECT_EQ(config_->effectiveValue("test.count"), "42");

  // Validation (valid or invalid) does not disturb an existing override.
  config_->validate("test.count", "7");
  VELOX_ASSERT_THROW(
      config_->validate("test.count", "abc"), "Expected integer value");
  EXPECT_EQ(config_->effectiveValue("test.count"), "42");
  EXPECT_TRUE(findEntry("count").isOverridden);

  EXPECT_TRUE(config_->reset("test.count"));
  EXPECT_EQ(config_->effectiveValue("test.count"), "10");
  EXPECT_FALSE(config_->reset("test.count"));
}

TEST_F(SessionConfigTest, duplicatePrefix) {
  auto registry = std::make_shared<ConfigRegistry>();
  registry->add("test", std::make_shared<TestConfigProvider>());
  VELOX_ASSERT_THROW(
      registry->add("test", std::make_shared<TestConfigProvider>()),
      "Config prefix already registered");
}

TEST_F(SessionConfigTest, combinedProviderOwnership) {
  std::weak_ptr<TestConfigProvider> weakProvider;
  std::shared_ptr<ConfigProvider> combinedProvider;
  {
    auto provider = std::make_shared<TestConfigProvider>();
    weakProvider = provider;
    combinedProvider =
        ConfigRegistry::combineProviders("test", {{"execution", provider}});
  }

  EXPECT_FALSE(weakProvider.expired());
  combinedProvider.reset();
  EXPECT_TRUE(weakProvider.expired());
}

TEST_F(SessionConfigTest, duplicateCombinedProperty) {
  auto provider = std::make_shared<TestConfigProvider>();
  VELOX_ASSERT_THROW(
      ConfigRegistry::combineProviders(
          "test",
          {
              {"execution", provider},
              {"metadata", provider},
          }),
      "Duplicate config property across providers: prefix=test, property=flag_a, providers=execution and metadata");
}

} // namespace
