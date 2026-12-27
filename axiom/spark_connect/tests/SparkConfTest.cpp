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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "axiom/application/SessionProperties.h"
#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/optimizer/OptimizerOptions.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/QueryConfigProvider.h"
#include "velox/functions/sparksql/SparkConfigProvider.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"

namespace axiom::spark_connect::test {
namespace {

using Operation = spark::connect::ConfigRequest::Operation;
using Pair = std::pair<std::string, std::optional<std::string>>;

class SparkConfTest : public ::testing::Test {
 protected:
  static std::shared_ptr<const facebook::axiom::ConfigRegistry> makeRegistry() {
    auto registry = std::make_shared<facebook::axiom::ConfigRegistry>();
    registry->add(
        "optimizer",
        std::make_shared<facebook::axiom::optimizer::OptimizerOptions>());
    registry->add(
        "execution",
        std::make_shared<facebook::velox::core::QueryConfigProvider>());
    registry->add(
        "spark",
        std::make_shared<
            facebook::velox::functions::sparksql::SparkConfigProvider>());
    registry->add(
        "test",
        std::make_shared<facebook::axiom::connector::TestConfigProvider>());
    registry->add(
        "app",
        std::make_shared<facebook::axiom::connector::TestConfigProvider>());
    return registry;
  }

  // Applies 'operation' and returns the pairs of the response.
  std::vector<Pair> apply(const Operation& operation) {
    spark::connect::ConfigResponse response;
    conf_.apply(operation, response);
    std::vector<Pair> pairs;
    for (const auto& pair : response.pairs()) {
      pairs.emplace_back(
          pair.key(),
          pair.has_value() ? std::optional(pair.value()) : std::nullopt);
    }
    return pairs;
  }

  // Sets 'key' to 'value' and returns the warnings of the response.
  std::vector<std::string> set(
      const std::string& key,
      const std::string& value) {
    Operation operation;
    auto* pair = operation.mutable_set()->add_pairs();
    pair->set_key(key);
    pair->set_value(value);
    spark::connect::ConfigResponse response;
    conf_.apply(operation, response);
    return {response.warnings().begin(), response.warnings().end()};
  }

  static Operation get(const std::vector<std::string>& keys) {
    Operation operation;
    for (const auto& key : keys) {
      operation.mutable_get()->add_keys(key);
    }
    return operation;
  }

  static Operation unset(const std::string& key) {
    Operation operation;
    operation.mutable_unset()->add_keys(key);
    return operation;
  }

  std::optional<std::string> sessionValue(std::string_view name) const {
    return conf_.session().effectiveValue(name);
  }

  SparkConf conf_{makeRegistry(), "optimizer", "execution", "spark", "app"};
};

TEST_F(SparkConfTest, operations) {
  EXPECT_THAT(set("a.x", "1"), testing::SizeIs(1));
  set("a.y", "2");
  set("b", "3");
  EXPECT_THAT(
      apply(get({"a.y", "b"})),
      testing::ElementsAre(Pair{"a.y", "2"}, Pair{"b", "3"}));
  VELOX_ASSERT_USER_THROW(apply(get({"c"})), "Config is not set: c");

  // A set value, a default, and a key with neither.
  Operation withDefault;
  auto* pair = withDefault.mutable_get_with_default()->add_pairs();
  pair->set_key("b");
  pair->set_value("default");
  pair = withDefault.mutable_get_with_default()->add_pairs();
  pair->set_key("c");
  pair->set_value("default");
  withDefault.mutable_get_with_default()->add_pairs()->set_key("d");
  EXPECT_THAT(
      apply(withDefault),
      testing::ElementsAre(
          Pair{"b", "3"}, Pair{"c", "default"}, Pair{"d", std::nullopt}));

  Operation option;
  option.mutable_get_option()->add_keys("b");
  option.mutable_get_option()->add_keys("c");
  EXPECT_THAT(
      apply(option),
      testing::ElementsAre(Pair{"b", "3"}, Pair{"c", std::nullopt}));

  Operation all;
  all.mutable_get_all()->set_prefix("a.");
  EXPECT_THAT(
      apply(all), testing::ElementsAre(Pair{"a.x", "1"}, Pair{"a.y", "2"}));
  all.mutable_get_all()->clear_prefix();
  EXPECT_THAT(
      apply(all),
      testing::ElementsAre(Pair{"a.x", "1"}, Pair{"a.y", "2"}, Pair{"b", "3"}));

  EXPECT_THAT(apply(unset("b")), testing::IsEmpty());
  VELOX_ASSERT_USER_THROW(apply(get({"b"})), "Config is not set: b");

  VELOX_ASSERT_USER_THROW(apply(Operation{}), "Config operation is not set");
}

// A Spark SQL config the session didn't set reads back as Spark's default.
TEST_F(SparkConfTest, sparkDefaults) {
  const std::string partitions{"spark.sql.shuffle.partitions"};
  EXPECT_THAT(
      apply(get({partitions})), testing::ElementsAre(Pair{partitions, "200"}));
  set(partitions, "8");
  EXPECT_THAT(
      apply(get({partitions})), testing::ElementsAre(Pair{partitions, "8"}));
  apply(unset(partitions));
  Operation option;
  option.mutable_get_option()->add_keys(partitions);
  EXPECT_THAT(apply(option), testing::ElementsAre(Pair{partitions, "200"}));

  // A default that names another config is that config's value.
  const std::string arrow{"spark.sql.execution.arrow.pyspark.enabled"};
  EXPECT_THAT(apply(get({arrow})), testing::ElementsAre(Pair{arrow, "false"}));
  set("spark.sql.execution.arrow.enabled", "true");
  EXPECT_THAT(apply(get({arrow})), testing::ElementsAre(Pair{arrow, "true"}));

  // A config without a default fails, as in Spark.
  VELOX_ASSERT_USER_THROW(
      apply(get({"spark.sql.extensions"})),
      "Config is not set: spark.sql.extensions");
}

TEST_F(SparkConfTest, ansiEnabled) {
  // Unset, ANSI rules are off. A set value is a boolean in any capitalization,
  // as in Spark.
  EXPECT_FALSE(conf_.ansiEnabled());
  for (const auto& [value, expected] :
       std::vector<std::pair<std::string, bool>>{
           {"true", true},
           {"TRUE", true},
           {"True", true},
           {"false", false},
           {"FALSE", false},
       }) {
    SCOPED_TRACE(value);
    set("spark.sql.ansi.enabled", value);
    EXPECT_EQ(conf_.ansiEnabled(), expected);
  }
}

TEST_F(SparkConfTest, sessionProperties) {
  // Each kind of Spark setting that names a session property sets it, without
  // a warning.
  EXPECT_THAT(
      set("spark.axiom.optimizer.syntactic_join_order", "true"),
      testing::IsEmpty());
  EXPECT_THAT(
      set("spark.velox.max_output_batch_rows", "100"), testing::IsEmpty());
  EXPECT_THAT(
      set("spark.sql.catalog.test.sample_seed", "7"), testing::IsEmpty());
  EXPECT_THAT(set("spark.app.sample_seed", "9"), testing::IsEmpty());
  EXPECT_THAT(set("spark.sql.ansi.enabled", "true"), testing::IsEmpty());
  EXPECT_EQ(sessionValue("optimizer.syntactic_join_order"), "true");
  EXPECT_EQ(sessionValue("execution.max_output_batch_rows"), "100");
  EXPECT_EQ(sessionValue("test.sample_seed"), "7");
  EXPECT_EQ(sessionValue("app.sample_seed"), "9");
  EXPECT_EQ(sessionValue("spark.ansi_enabled"), "true");

  // The ANSI setting reaches Velox's Spark functions.
  using facebook::velox::functions::sparksql::SparkQueryConfig;
  EXPECT_EQ(
      facebook::axiom::application::SessionProperties::queryConfig(
          conf_.session(), "execution", "spark")
          .at(SparkQueryConfig::qualify(SparkQueryConfig::kAnsiEnabled)),
      "true");

  // A session property's value reads back as set, and its default when unset.
  EXPECT_THAT(
      apply(get({"spark.sql.catalog.test.sample_seed"})),
      testing::ElementsAre(Pair{"spark.sql.catalog.test.sample_seed", "7"}));
  apply(unset("spark.sql.catalog.test.sample_seed"));
  EXPECT_EQ(sessionValue("test.sample_seed"), "42");
  EXPECT_THAT(
      apply(get({"spark.sql.catalog.test.sample_seed"})),
      testing::ElementsAre(Pair{"spark.sql.catalog.test.sample_seed", "42"}));

  // A property that does not exist, or a value of the wrong type, fails.
  VELOX_ASSERT_USER_THROW(
      set("spark.velox.no_such_property", "1"),
      "Unknown session property: execution.no_such_property");
  VELOX_ASSERT_USER_THROW(
      set("spark.velox.max_output_batch_rows", "many"),
      "Expected integer value for session property");

  // A catalog that is not a connector, or a catalog's class, names no
  // property.
  EXPECT_THAT(
      set("spark.sql.catalog.other.max_split_size", "1"),
      testing::ElementsAre(
          "Config has no effect in Collagen: "
          "spark.sql.catalog.other.max_split_size"));
  EXPECT_THAT(
      set("spark.sql.catalog.optimizer.syntactic_join_order", "false"),
      testing::ElementsAre(
          "Config has no effect in Collagen: "
          "spark.sql.catalog.optimizer.syntactic_join_order"));
  EXPECT_EQ(sessionValue("optimizer.syntactic_join_order"), "true");
  EXPECT_THAT(
      set("spark.sql.catalog.app.sample_seed", "1"),
      testing::ElementsAre(
          "Config has no effect in Collagen: "
          "spark.sql.catalog.app.sample_seed"));
  EXPECT_EQ(sessionValue("app.sample_seed"), "9");
  EXPECT_THAT(
      set("spark.sql.catalog.test", "org.example.Catalog"),
      testing::ElementsAre(
          "Config has no effect in Collagen: spark.sql.catalog.test"));

  // A session property, and a setting Collagen does not implement, can be set
  // while the session runs.
  Operation modifiable;
  for (const auto* key :
       {"a",
        "spark.sql.catalog.test.sample_seed",
        "spark.sql.catalog.test.no_such_property",
        "spark.sql.session.timeZone"}) {
    modifiable.mutable_is_modifiable()->add_keys(key);
  }
  EXPECT_THAT(
      apply(modifiable),
      testing::ElementsAre(
          Pair{"a", "false"},
          Pair{"spark.sql.catalog.test.sample_seed", "true"},
          Pair{"spark.sql.catalog.test.no_such_property", "false"},
          Pair{"spark.sql.session.timeZone", "true"}));
}

TEST_F(SparkConfTest, unimplementedSettings) {
  // The settings read back as what Collagen does, and the session time zone
  // is set to match.
  EXPECT_THAT(
      apply(get({"spark.sql.session.timeZone", "spark.sql.caseSensitive"})),
      testing::ElementsAre(
          Pair{"spark.sql.session.timeZone", "UTC"},
          Pair{"spark.sql.caseSensitive", "true"}));
  EXPECT_EQ(sessionValue("execution.session_timezone"), "UTC");

  // A setting Collagen does not implement fails unless its value matches what
  // Collagen does.
  EXPECT_THAT(set("spark.sql.session.timeZone", "UTC"), testing::IsEmpty());
  VELOX_ASSERT_USER_THROW(
      set("spark.sql.session.timeZone", "America/Los_Angeles"),
      "Session time zones other than UTC are not supported");
  EXPECT_THAT(set("spark.sql.caseSensitive", "true"), testing::IsEmpty());
  VELOX_ASSERT_USER_THROW(
      set("spark.sql.caseSensitive", "false"),
      "Resolving column names without regard to case is not supported");

  // The session time zone stays UTC whichever setting names it.
  VELOX_ASSERT_USER_THROW(
      set("spark.velox.session_timezone", "America/Los_Angeles"),
      "Session time zones other than UTC are not supported");
  EXPECT_THAT(set("spark.velox.session_timezone", "UTC"), testing::IsEmpty());
  apply(unset("spark.velox.session_timezone"));
  EXPECT_EQ(sessionValue("execution.session_timezone"), "UTC");

  // spark.pyspark.python names the interpreter of the session's Python UDFs.
  EXPECT_EQ(conf_.pythonInterpreter(), std::nullopt);
  EXPECT_THAT(
      set("spark.pyspark.python", "/usr/bin/python3"), testing::IsEmpty());
  EXPECT_EQ(conf_.pythonInterpreter(), "/usr/bin/python3");
  apply(unset("spark.pyspark.python"));
  EXPECT_EQ(conf_.pythonInterpreter(), std::nullopt);

  // spark.archives splits on commas, trims entries and skips empty ones,
  // without a warning.
  EXPECT_THAT(conf_.archives(), testing::IsEmpty());
  EXPECT_THAT(
      set("spark.archives", "file:///a.zip#a, file:///b.tar.gz,"),
      testing::IsEmpty());
  EXPECT_THAT(
      conf_.archives(),
      testing::ElementsAre("file:///a.zip#a", "file:///b.tar.gz"));
  apply(unset("spark.archives"));
  EXPECT_THAT(conf_.archives(), testing::IsEmpty());

  // Any other setting has no effect, and says so.
  EXPECT_THAT(
      set("spark.sql.shuffle.partitions", "8"),
      testing::ElementsAre(
          "Config has no effect in Collagen: spark.sql.shuffle.partitions"));
}

} // namespace
} // namespace axiom::spark_connect::test
