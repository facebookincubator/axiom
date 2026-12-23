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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "axiom/logical_plan/NameAllocator.h"
#include "axiom/logical_plan/NameMappings.h"

namespace facebook::axiom::logical_plan {

TEST(NameMappingsTest, basic) {
  NameAllocator allocator;

  auto newName = [&](const std::string& name) {
    return allocator.newName(name);
  };

  NameMappings mappings;

  auto reverseLookup = [&](const std::string& id) {
    auto names = mappings.reverseLookup(id);

    std::vector<std::string> strings;
    strings.reserve(names.size());
    for (auto& name : names) {
      strings.push_back(name.toString());
    }

    return strings;
  };

  auto makeNamesEq = [&](std::initializer_list<std::string> names) {
    return testing::UnorderedElementsAreArray(names);
  };

  {
    mappings.add("a", newName("a"));
    mappings.add("b", newName("b"));
    mappings.add("c", newName("c"));

    EXPECT_EQ(mappings.lookup("a"), "a");
    EXPECT_EQ(mappings.lookup("b"), "b");
    EXPECT_EQ(mappings.lookup("c"), "c");

    mappings.setAlias("t");

    EXPECT_EQ(mappings.lookup("t", "a"), "a");
    EXPECT_EQ(mappings.lookup("t", "b"), "b");
    EXPECT_EQ(mappings.lookup("t", "c"), "c");

    EXPECT_THAT(reverseLookup("a"), makeNamesEq({"a", "t.a"}));
    EXPECT_THAT(reverseLookup("b"), makeNamesEq({"b", "t.b"}));
    EXPECT_THAT(reverseLookup("c"), makeNamesEq({"c", "t.c"}));

    NameMappings other;
    other.add("a", newName("a"));
    other.add("c", newName("c"));
    other.add("e", newName("e"));

    mappings.merge(other);

    // "a" and "c" are no longer accessible w/o the alias. "a" from other is not
    // accessible at all.

    EXPECT_EQ(mappings.lookup("a"), std::nullopt);
    EXPECT_EQ(mappings.lookup("t", "a"), "a");

    EXPECT_EQ(mappings.lookup("b"), "b");
    EXPECT_EQ(mappings.lookup("t", "b"), "b");

    EXPECT_EQ(mappings.lookup("c"), std::nullopt);
    EXPECT_EQ(mappings.lookup("t", "c"), "c");

    EXPECT_EQ(mappings.lookup("e"), "e");

    EXPECT_THAT(reverseLookup("a"), makeNamesEq({"t.a"}));
    EXPECT_THAT(reverseLookup("b"), makeNamesEq({"b", "t.b"}));
    EXPECT_THAT(reverseLookup("c"), makeNamesEq({"t.c"}));
    EXPECT_THAT(reverseLookup("e"), makeNamesEq({"e"}));
  }

  {
    allocator.reset();
    mappings.reset();

    mappings.add("a", newName("a"));
    mappings.add("b", newName("b"));
    mappings.add("c", newName("c"));
    mappings.setAlias("t");

    NameMappings other;
    other.add("a", newName("a"));
    other.add("c", newName("c"));
    other.add("e", newName("e"));
    other.setAlias("u");
    mappings.merge(other);

    // "a" and "c" are no longer accessible w/o the alias.

    EXPECT_EQ(mappings.lookup("a"), std::nullopt);
    EXPECT_EQ(mappings.lookup("t", "a"), "a");
    EXPECT_EQ(mappings.lookup("u", "a"), "a_0");

    EXPECT_EQ(mappings.lookup("b"), "b");
    EXPECT_EQ(mappings.lookup("t", "b"), "b");
    EXPECT_EQ(mappings.lookup("u", "b"), std::nullopt);

    EXPECT_EQ(mappings.lookup("c"), std::nullopt);
    EXPECT_EQ(mappings.lookup("t", "c"), "c");
    EXPECT_EQ(mappings.lookup("u", "c"), "c_1");

    EXPECT_EQ(mappings.lookup("e"), "e");
    EXPECT_EQ(mappings.lookup("t", "e"), std::nullopt);
    EXPECT_EQ(mappings.lookup("u", "e"), "e");

    EXPECT_THAT(reverseLookup("a"), makeNamesEq({"t.a"}));
    EXPECT_THAT(reverseLookup("b"), makeNamesEq({"b", "t.b"}));
    EXPECT_THAT(reverseLookup("c"), makeNamesEq({"t.c"}));

    EXPECT_THAT(reverseLookup("a_0"), makeNamesEq({"u.a"}));
    EXPECT_THAT(reverseLookup("c_1"), makeNamesEq({"u.c"}));
    EXPECT_THAT(reverseLookup("e"), makeNamesEq({"e", "u.e"}));

    mappings.setAlias("v");

    // Only b and e are still accessible.

    EXPECT_EQ(mappings.lookup("a"), std::nullopt);
    EXPECT_EQ(mappings.lookup("b"), "b");
    EXPECT_EQ(mappings.lookup("v", "b"), "b");
    EXPECT_EQ(mappings.lookup("c"), std::nullopt);
    EXPECT_EQ(mappings.lookup("v", "e"), "e");

    EXPECT_THAT(reverseLookup("b"), makeNamesEq({"b", "v.b"}));
    EXPECT_THAT(reverseLookup("e"), makeNamesEq({"e", "v.e"}));
  }
}

TEST(NameMappingsTest, enableUnqualifiedAccess) {
  NameMappings mappings;
  mappings.add(
      NameMappings::QualifiedName{.alias = "n1", .name = "n_nationkey"},
      "nationkey1");
  mappings.add(
      NameMappings::QualifiedName{.alias = "n1", .name = "n_name"}, "name1");

  ASSERT_FALSE(mappings.lookup("n_nationkey").has_value());
  ASSERT_FALSE(mappings.lookup("n_name").has_value());

  mappings.enableUnqualifiedAccess();
  ASSERT_TRUE(mappings.lookup("n_name").has_value());
  ASSERT_EQ("name1", mappings.lookup("n_name").value());

  ASSERT_TRUE(mappings.lookup("n_nationkey").has_value());
  ASSERT_EQ("nationkey1", mappings.lookup("n_nationkey").value());
}

// Verifies that chained merges don't re-introduce unqualified access to
// ambiguous names. After merge(a, b) removes unqualified "x" (ambiguous),
// merge(result, c) must not re-add c's unqualified "x".
TEST(NameMappingsTest, chainedMerge) {
  NameMappings a;
  a.add("x", "x_a");
  a.setAlias("a");

  NameMappings b;
  b.add("x", "x_b");
  b.setAlias("b");

  a.merge(b);

  // After first merge: unqualified "x" removed, qualified a.x and b.x remain.
  EXPECT_EQ(a.lookup("x"), std::nullopt);
  EXPECT_EQ(a.lookup("a", "x"), "x_a");
  EXPECT_EQ(a.lookup("b", "x"), "x_b");

  NameMappings c;
  c.add("x", "x_c");
  c.setAlias("c");

  a.merge(c);

  // After second merge: unqualified "x" must still be absent — "x" is
  // ambiguous across all three tables.
  EXPECT_EQ(a.lookup("x"), std::nullopt);
  EXPECT_EQ(a.lookup("a", "x"), "x_a");
  EXPECT_EQ(a.lookup("b", "x"), "x_b");
  EXPECT_EQ(a.lookup("c", "x"), "x_c");
}

// Names each column once, as a query can reference it, in the order of the
// IDs.
TEST(NameMappingsTest, names) {
  NameMappings a;
  a.add("x", "x_a");
  a.add("y", "y_a");
  a.setAlias("a");

  NameMappings b;
  b.add("x", "x_b");
  b.add("h", "h_b");
  b.markHidden("h_b");
  b.setAlias("b");

  a.merge(b);

  // Only the qualified names of 'x' resolve, as both sides have it. 'h' is
  // hidden and 'z' has no name.
  const std::vector<std::string> ids{"y_a", "x_a", "h_b", "x_b", "z"};
  EXPECT_EQ(NameMappings::join(a.names(ids)), "y, a.x, b.x");
}

TEST(NameMappingsTest, markAmbiguous) {
  NameMappings mappings;
  mappings.add("x", "x_1");
  EXPECT_TRUE(mappings.contains({.alias = std::nullopt, .name = "x"}));
  mappings.markAmbiguous({.alias = std::nullopt, .name = "x"});

  EXPECT_EQ(mappings.lookup("x"), std::nullopt);
  // An ambiguous name is still in use.
  EXPECT_TRUE(mappings.contains({.alias = std::nullopt, .name = "x"}));

  // A name that resolved to more than one column resolves to none, whatever
  // order the columns claiming it are added in.
  mappings.add("x", "x_2");
  EXPECT_EQ(mappings.lookup("x"), std::nullopt);

  // Merging in another relation does not reinstate it either.
  NameMappings other;
  other.add("x", "x_3");
  mappings.merge(other);
  EXPECT_EQ(mappings.lookup("x"), std::nullopt);

  // An unrelated name is unaffected, and 'reset' clears the mark.
  mappings.add("y", "y_1");
  EXPECT_EQ(mappings.lookup("y"), "y_1");
  EXPECT_FALSE(mappings.contains({.alias = std::nullopt, .name = "z"}));

  mappings.reset();
  mappings.add("x", "x_4");
  EXPECT_EQ(mappings.lookup("x"), "x_4");
}

} // namespace facebook::axiom::logical_plan
