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

#include "axiom/functions/prestosql/PrestoFunctions.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/config/ConfigProperty.h"
#include "velox/common/config/ConfigProvider.h"
#include "velox/functions/prestosql/PrestoQueryConfig.h"

namespace facebook::axiom::functions::prestosql {
namespace {

using velox::config::ConfigProperty;
using velox::functions::prestosql::PrestoQueryConfig;

testing::Matcher<ConfigProperty>
isProperty(std::string_view name, std::string_view defaultValue, bool fixed) {
  return testing::AllOf(
      testing::Field(&ConfigProperty::name, name),
      testing::Field(
          &ConfigProperty::defaultValue,
          testing::Optional(std::string{defaultValue})),
      testing::Field(&ConfigProperty::fixed, fixed));
}

// The properties registerVeloxFunctions() requires are fixed. A default
// replaces the code default of another property, which stays overridable.
TEST(PrestoFunctionsTest, makeConfigProvider) {
  const auto properties =
      PrestoFunctions::makeConfigProvider(
          /*defaults=*/{{PrestoQueryConfig::kArrayAggIgnoreNulls, "true"}})
          ->properties();
  EXPECT_THAT(
      properties,
      testing::Contains(isProperty(
          PrestoQueryConfig::kIgnoreTimeZoneLabel, "true", /*fixed=*/true)));
  EXPECT_THAT(
      properties,
      testing::Contains(isProperty(
          PrestoQueryConfig::kArrayAggIgnoreNulls, "true", /*fixed=*/false)));
}

TEST(PrestoFunctionsTest, defaultOfFixedProperty) {
  VELOX_ASSERT_RUNTIME_THROW(
      PrestoFunctions::makeConfigProvider(
          /*defaults=*/{{PrestoQueryConfig::kIgnoreTimeZoneLabel, "false"}}),
      "Presto function property is fixed: ignore_time_zone_label");
}

} // namespace
} // namespace facebook::axiom::functions::prestosql
