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

#include "axiom/optimizer/QueryGraphContext.h"
#include <folly/init/Init.h>
#include <gtest/gtest.h>
#include <algorithm>
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/OptimizerOptions.h"
#include "axiom/optimizer/QueryGraph.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/memory/Memory.h"
#include "velox/type/Type.h"

namespace facebook::axiom::optimizer {
namespace {

using namespace facebook::velox;

class QueryGraphContextTest : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    velox::memory::MemoryManager::testingSetInstance({});
  }

  void SetUp() override {
    pool_ = velox::memory::memoryManager()->addLeafPool();
    allocator_ = std::make_unique<velox::HashStringAllocator>(pool_.get());
    ctx_ = std::make_unique<QueryGraphContext>(
        *allocator_,
        OptimizerOptions::kMaxPlanObjectsDefault,
        std::make_shared<FunctionRegistry>());
    queryCtx() = ctx_.get();
  }

  void TearDown() override {
    queryCtx() = nullptr;
    ctx_.reset();
    allocator_.reset();
    pool_.reset();
  }

  std::shared_ptr<velox::memory::MemoryPool> pool_;
  std::unique_ptr<velox::HashStringAllocator> allocator_;
  std::unique_ptr<QueryGraphContext> ctx_;
};

TEST_F(QueryGraphContextTest, allocateAlignment) {
  for (int32_t size : {1, 3, 4, 7, 8, 9, 15, 16, 17, 31, 64, 4'097}) {
    void* ptr = queryCtx()->allocate(size);
    EXPECT_EQ(
        reinterpret_cast<uintptr_t>(ptr) % QueryGraphContext::kArenaAlignment,
        0u);
    queryCtx()->free(ptr);
  }
}

TEST_F(QueryGraphContextTest, f14Map) {
  QGF14FastMap<int32_t, double> map;

  for (auto i = 0; i < 10'000; i++) {
    map.try_emplace(i, i + 0.05);
  }
  for (auto i = 0; i < 10'000; i++) {
    ASSERT_EQ(1, map.count(i));
  }

  map.clear();
  for (auto i = 0; i < 10'000; i++) {
    ASSERT_EQ(0, map.count(i));
  }

  for (auto i = 10'000; i < 20'000; i++) {
    map.try_emplace(i, i + 0.15);
  }
  for (auto i = 10'000; i < 20'000; i++) {
    ASSERT_EQ(1, map.count(i));
  }
}

TEST_F(QueryGraphContextTest, f14Set) {
  QGF14FastSet<int32_t> set;

  for (auto i = 0; i < 10'000; i++) {
    set.insert(i);
  }
  for (auto i = 0; i < 10'000; i++) {
    ASSERT_EQ(1, set.count(i));
  }

  set.clear();
  for (auto i = 0; i < 10'000; i++) {
    ASSERT_EQ(0, set.count(i));
  }

  for (auto i = 10'000; i < 20'000; i++) {
    set.insert(i);
  }
  for (auto i = 10'000; i < 20'000; i++) {
    ASSERT_EQ(1, set.count(i));
  }
}

TEST_F(QueryGraphContextTest, toType) {
  TypePtr row1 = ROW({{"c1", ROW({{"c1a", INTEGER()}})}, {"c2", DOUBLE()}});
  TypePtr row2 = row1 =
      ROW({{"c1", ROW({{"c1a", INTEGER()}})}, {"c2", DOUBLE()}});
  TypePtr largeRow = ROW(
      {{"c1", ROW({{"c1a", INTEGER()}})},
       {"c2", DOUBLE()},
       {"m1", MAP(INTEGER(), ARRAY(INTEGER()))}});
  TypePtr differentNames =
      ROW({{"different", ROW({{"c1a", INTEGER()}})}, {"c2", DOUBLE()}});

  auto* dedupRow1 = toType(row1);
  auto* dedupRow2 = toType(row2);
  auto* dedupLargeRow = toType(largeRow);
  auto* dedupDifferentNames = toType(differentNames);

  // dedupped complex types make a copy.
  EXPECT_NE(row1.get(), dedupRow1);

  // Identical types get equal pointers.
  EXPECT_EQ(dedupRow1, dedupRow2);

  // Different names differentiate types.
  EXPECT_NE(dedupDifferentNames, dedupRow1);

  // Shared complex substructure makes equal pointers.
  EXPECT_EQ(dedupRow1->childAt(0).get(), dedupLargeRow->childAt(0).get());

  // Identical child types with different names get equal pointers.
  EXPECT_EQ(dedupRow1->childAt(0).get(), dedupDifferentNames->childAt(0).get());

  auto* path = make<Path>()->subscript("field")->subscript(123)->field("f1");
  auto interned = queryCtx()->toPath(path);
  EXPECT_EQ(interned, path);
  auto* path2 = make<Path>()->subscript("field")->subscript(123)->field("f1");
  auto interned2 = queryCtx()->toPath(path2);
  EXPECT_EQ(interned2, interned);
}

class TestCustomType : public RowType {
 public:
  TestCustomType() : RowType({"f1", "f2"}, {INTEGER(), VARCHAR()}) {}

  const char* name() const override {
    return "TEST_CUSTOM";
  }

  bool equivalent(const Type& other) const override {
    return this == &other;
  }

  std::span<const TypeParameter> parameters() const override {
    return {};
  }
};

class TestCustomTypeFactory : public CustomTypeFactory {
 public:
  explicit TestCustomTypeFactory(TypePtr type) : type_(std::move(type)) {}

  TypePtr getType(
      const std::vector<TypeParameter>& /*parameters*/) const override {
    return type_;
  }

  exec::CastOperatorPtr getCastOperator() const override {
    return nullptr;
  }

  AbstractInputGeneratorPtr getInputGenerator(
      const InputGeneratorConfig&) const override {
    return nullptr;
  }

 private:
  TypePtr type_;
};

// Custom types (e.g., IPPREFIX) must be preserved by toType, not
// reconstructed as plain ROW.
TEST_F(QueryGraphContextTest, customType) {
  auto customType = std::make_shared<const TestCustomType>();
  registerCustomType(
      customType->name(), std::make_unique<TestCustomTypeFactory>(customType));
  SCOPE_EXIT {
    unregisterCustomType(customType->name());
  };

  auto* deduped = toType(customType);
  EXPECT_EQ(deduped, customType.get());
}

TEST_F(QueryGraphContextTest, stepOrdering) {
  // Steps with different kinds.
  {
    Step a{.kind = StepKind::kField, .field = toName("a")};
    Step b{.kind = StepKind::kSubscript, .field = toName("b")};
    Step c{.kind = StepKind::kElementAt, .field = toName("c")};

    // kField < kSubscript < kElementAt (enum order).
    // Verify ordering and asymmetry: if A < B then B > A.
    EXPECT_LT(a, b);
    EXPECT_GT(b, a);
    EXPECT_LT(b, c);
    EXPECT_GT(c, b);

    // Irreflexivity for <, > and reflexivity for >=.
    EXPECT_FALSE(a < a);
    EXPECT_FALSE(a > a);
    EXPECT_GE(a, a);
    EXPECT_EQ(a, a);
    EXPECT_FALSE(b < b);
    EXPECT_FALSE(b > b);
    EXPECT_GE(b, b);
    EXPECT_EQ(b, b);
  }

  // Steps with same kind but different fields are ordered one way.
  {
    Step a{.kind = StepKind::kField, .field = toName("a")};
    Step b{.kind = StepKind::kField, .field = toName("b")};
    EXPECT_NE(a, b);
    EXPECT_NE(a < b, b < a);
  }

  // A wildcard subscript differs from the constant subscript with id 0.
  {
    Step wildcard{.kind = StepKind::kSubscript, .allFields = true};
    Step zero{.kind = StepKind::kSubscript};
    EXPECT_NE(wildcard, zero);
    EXPECT_NE(wildcard < zero, zero < wildcard);
    EXPECT_NE(toPath({&wildcard, 1}), toPath({&zero, 1}));
  }

  // Steps with same kind but different ids.
  {
    Step a{.kind = StepKind::kSubscript, .id = 1};
    Step b{.kind = StepKind::kSubscript, .id = 2};
    EXPECT_LT(a, b);
    EXPECT_GT(b, a);
    EXPECT_GE(b, a);
    EXPECT_GE(a, a);
    EXPECT_FALSE(a > a);
  }
}

TEST_F(QueryGraphContextTest, pathOrdering) {
  // Use subscript steps with different ids so that steps have distinct values
  // under operator<.
  auto* a = make<Path>()->subscript(1)->subscript(3);
  auto* b = make<Path>()->subscript(3)->subscript(1);
  auto* c = make<Path>()->subscript(1);
  auto* d = make<Path>()->subscript(1)->subscript(3)->subscript(5);

  // Irreflexivity for < and reflexivity for >=.
  EXPECT_FALSE(*a < *a);
  EXPECT_GE(*a, *a);
  EXPECT_EQ(*a, *a);
  EXPECT_FALSE(*b < *b);
  EXPECT_GE(*b, *b);
  EXPECT_EQ(*b, *b);
  EXPECT_FALSE(*c < *c);
  EXPECT_GE(*c, *c);
  EXPECT_EQ(*c, *c);

  // Asymmetry: if A < B then B >= A.
  // c (1 step) < a (2 steps, same prefix).
  EXPECT_LT(*c, *a);
  EXPECT_GE(*a, *c);

  // a (2 steps) < d (3 steps, same prefix).
  EXPECT_LT(*a, *d);
  EXPECT_GE(*d, *a);

  // Asymmetry: a [sub(1), sub(3)] < b [sub(3), sub(1)] because
  // the first step differs (1 < 3). Verify the reverse does not hold.
  EXPECT_LT(*a, *b);
  EXPECT_GE(*b, *a);

  // Verify std::sort works properly.
  std::vector<Path> pathValues = {*a, *b, *c, *d};
  std::sort(pathValues.begin(), pathValues.end());
  for (size_t i = 1; i < pathValues.size(); ++i) {
    EXPECT_FALSE(pathValues[i] < pathValues[i - 1])
        << "Sort result not ordered at index " << i;
  }
}

TEST_F(QueryGraphContextTest, pathCovers) {
  const Step wildcard{.kind = StepKind::kSubscript, .allFields = true};
  const Step zero{.kind = StepKind::kSubscript};
  const Step a{.kind = StepKind::kField, .field = toName("a")};
  const Step b{.kind = StepKind::kField, .field = toName("b")};

  auto path = [](std::vector<Step> steps) { return toPath(steps); };

  // [*].a reads [0].a and anything below it.
  EXPECT_TRUE(path({wildcard, a})->covers(*path({zero, a})));
  EXPECT_TRUE(path({wildcard, a})->covers(*path({zero, a, b})));
  // A prefix covers the paths below it.
  EXPECT_TRUE(path({zero})->covers(*path({zero, a})));
  // [*].a does not read [0].b, nor all of [0].
  EXPECT_FALSE(path({wildcard, a})->covers(*path({zero, b})));
  EXPECT_FALSE(path({wildcard, a})->covers(*path({zero})));
  // A constant key does not read every key.
  EXPECT_FALSE(path({zero, a})->covers(*path({wildcard, a})));
}

TEST_F(QueryGraphContextTest, dropCoveredByWildcards) {
  const Step wildcard{.kind = StepKind::kSubscript, .allFields = true};
  const Step zero{.kind = StepKind::kSubscript};
  const Step one{.kind = StepKind::kSubscript, .id = 1};
  const Step a{.kind = StepKind::kField, .field = toName("a")};
  const Step b{.kind = StepKind::kField, .field = toName("b")};

  auto id = [](std::vector<Step> steps) { return toPath(steps)->id(); };

  BitSet paths;
  paths.add(id({wildcard, a}));
  paths.add(id({zero, a}));
  paths.add(id({one, a}));
  paths.add(id({zero, b}));
  Path::dropCoveredByWildcards(paths);

  BitSet expected;
  expected.add(id({wildcard, a}));
  expected.add(id({zero, b}));
  EXPECT_EQ(paths, expected);
}

TEST_F(QueryGraphContextTest, planObjectLimit) {
  // Creating more plan objects than the limit fails the query. Uses its own
  // context so the limit is reached in a few objects.
  constexpr int32_t kLimit = 8;
  velox::HashStringAllocator allocator(pool_.get());
  auto context = std::make_unique<QueryGraphContext>(
      allocator, kLimit, std::make_shared<FunctionRegistry>());
  queryCtx() = context.get();
  SCOPE_EXIT {
    queryCtx() = ctx_.get();
  };

  const Value value(toType(velox::BIGINT()), 1);
  const auto* literal =
      queryCtx()->registerVariant(std::make_unique<velox::Variant>(1LL));

  for (auto i = 0; i < kLimit; ++i) {
    make<Literal>(value, literal);
  }

  VELOX_ASSERT_THROW(
      make<Literal>(value, literal),
      "Query is too complex to plan: it exceeds the plan object limit. Most plan objects by type: LiteralExpr: 8");
}

TEST_F(QueryGraphContextTest, planningStackLimitThrows) {
  const auto* saved = planningStackLimit();
  // Set limit above the real frame pointer so this also works under ASAN's
  // fake-stack allocation of local variables.
  planningStackLimit() =
      static_cast<const char*>(__builtin_frame_address(0)) + 1'048'576;
  VELOX_ASSERT_USER_THROW(
      checkPlanningStack(),
      "Query is too complex to plan: it exceeds the planning stack limit");
  planningStackLimit() = saved;
  EXPECT_NO_THROW(checkPlanningStack());
}

TEST_F(QueryGraphContextTest, planningInterruptRunsNowAndPeriodically) {
  const auto* saved = planningInterrupt();
  int32_t calls = 0;
  std::function<void()> check = [&] { ++calls; };
  planningInterrupt() = &check;

  checkPlanningInterrupt(/*now=*/true);
  EXPECT_EQ(calls, 1);

  for (int32_t i = 0; i < 300; ++i) {
    checkPlanningInterrupt();
  }
  EXPECT_GE(calls, 2);

  planningInterrupt() = saved;
}

} // namespace
} // namespace facebook::axiom::optimizer
