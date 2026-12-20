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

#include "axiom/common/Zip.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::axiom {
namespace {

TEST(ZipTest, pairsElements) {
  const std::vector<int> numbers{1, 2, 3};
  const std::vector<std::string> names{"one", "two", "three"};

  std::vector<std::pair<int, std::string>> pairs;
  for (auto [number, name] : zip(numbers, names)) {
    pairs.emplace_back(number, name);
  }
  EXPECT_THAT(
      pairs,
      testing::ElementsAre(
          std::pair{1, "one"}, std::pair{2, "two"}, std::pair{3, "three"}));
}

TEST(ZipTest, writesThrough) {
  std::vector<int> values{1, 2};
  const std::vector<int> increments{10, 20};

  for (auto [value, increment] : zip(values, increments)) {
    value += increment;
  }
  EXPECT_THAT(values, testing::ElementsAre(11, 22));
}

TEST(ZipTest, differentLengths) {
  const std::vector<int> numbers{1, 2};
  const std::vector<int> other{1};
  VELOX_ASSERT_THROW(
      zip(numbers, other), "Ranges to zip must have equal lengths");
}

} // namespace
} // namespace facebook::axiom
