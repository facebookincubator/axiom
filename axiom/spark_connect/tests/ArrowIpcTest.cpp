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

#include <gtest/gtest.h>

#include "axiom/spark_connect/ArrowIpc.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook;

namespace axiom::spark_connect::test {
namespace {

class ArrowIpcTest : public ::testing::Test,
                     public velox::test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    velox::memory::MemoryManager::testingSetInstance(
        velox::memory::MemoryManager::Options{});
  }

  std::vector<velox::RowVectorPtr> roundTrip(
      const std::vector<velox::RowVectorPtr>& vectors) {
    uint64_t rowCount{0};
    const auto buffer = ArrowIpc::serialize(vectors, rowCount);

    uint64_t expectedRowCount{0};
    for (const auto& vector : vectors) {
      expectedRowCount += vector->size();
    }
    EXPECT_EQ(rowCount, expectedRowCount);

    return ArrowIpc::deserialize(
        std::string_view(
            reinterpret_cast<const char*>(buffer->data()), buffer->size()),
        pool());
  }
};

TEST_F(ArrowIpcTest, flat) {
  const auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeNullableFlatVector<std::string>({"a", std::nullopt, "c"}),
      makeArrayVector<int64_t>({{1, 2}, {}, {3}}),
  });

  const auto output = roundTrip({input, input});
  ASSERT_EQ(output.size(), 2);
  velox::test::assertEqualVectors(input, output[0]);
  velox::test::assertEqualVectors(input, output[1]);
}

// Constant columns of scalar and complex types are exported as flat columns.
TEST_F(ArrowIpcTest, constant) {
  const auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeConstant<int64_t>(7, 3),
      velox::BaseVector::wrapInConstant(
          3, 0, makeArrayVector<int64_t>({{1, 2}})),
      velox::BaseVector::wrapInConstant(
          3, 0, makeMapVector<int64_t, int64_t>({{{1, 10}}})),
      velox::BaseVector::wrapInConstant(
          3, 0, makeRowVector({makeFlatVector<int64_t>({5})})),
  });

  const auto expected = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeFlatVector<int64_t>({7, 7, 7}),
      makeArrayVector<int64_t>({{1, 2}, {1, 2}, {1, 2}}),
      makeMapVector<int64_t, int64_t>({{{1, 10}}, {{1, 10}}, {{1, 10}}}),
      makeRowVector({makeFlatVector<int64_t>({5, 5, 5})}),
  });

  const auto output = roundTrip({input});
  ASSERT_EQ(output.size(), 1);
  velox::test::assertEqualVectors(expected, output[0]);
}

// Dictionary columns of complex types are exported as flat columns.
TEST_F(ArrowIpcTest, dictionary) {
  const auto indices = makeIndices({0, 0, 1});
  const auto input = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      wrapInDictionary(indices, makeArrayVector<int64_t>({{1, 2}, {3}})),
      wrapInDictionary(
          indices, makeMapVector<int64_t, int64_t>({{{1, 10}}, {{2, 20}}})),
      wrapInDictionary(
          indices, makeRowVector({makeFlatVector<int64_t>({5, 6})})),
  });

  const auto expected = makeRowVector({
      makeFlatVector<int64_t>({1, 2, 3}),
      makeArrayVector<int64_t>({{1, 2}, {1, 2}, {3}}),
      makeMapVector<int64_t, int64_t>({{{1, 10}}, {{1, 10}}, {{2, 20}}}),
      makeRowVector({makeFlatVector<int64_t>({5, 5, 6})}),
  });

  const auto output = roundTrip({input});
  ASSERT_EQ(output.size(), 1);
  velox::test::assertEqualVectors(expected, output[0]);
}

TEST_F(ArrowIpcTest, empty) {
  uint64_t rowCount{1};
  const auto buffer = ArrowIpc::serialize({}, rowCount);
  EXPECT_EQ(rowCount, 0);
  EXPECT_EQ(buffer->size(), 0);
  EXPECT_TRUE(ArrowIpc::deserialize("", pool()).empty());
}

} // namespace
} // namespace axiom::spark_connect::test
