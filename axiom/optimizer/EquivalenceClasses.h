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

#include <folly/container/F14Map.h>

namespace facebook::axiom::optimizer {

/// Groups values, compared by pointer, into classes of values known equal: the
/// transitive closure of the equalities merged in.
///
///   EquivalenceClasses<ColumnCP> classes;
///   classes.merge(a, b);
///   classes.merge(b, c);
///   classes.areEqual(a, c); // true
///
/// Each class has one member that stands for it, its representative, which
/// find returns. When two classes merge, merge(a, b) keeps a's representative,
/// so a caller that needs a particular representative passes it first.
template <typename T>
class EquivalenceClasses {
 public:
  /// Returns the representative of the class holding 'value', or 'value'
  /// itself if it was never merged.
  T find(T value) {
    if (!parents_.contains(value)) {
      return value;
    }
    T root = value;
    while (parents_[root] != root) {
      root = parents_[root];
    }
    while (value != root) {
      T next = parents_[value];
      parents_[value] = root;
      value = next;
    }
    return root;
  }

  /// Returns true if 'left' and 'right' are in one class.
  bool areEqual(T left, T right) {
    return find(left) == find(right);
  }

  /// Records that 'left' and 'right' are equal. Afterwards find returns one
  /// representative for both, and for every value already equal to either:
  /// the representative 'left' had.
  void merge(T left, T right) {
    left = find(left);
    right = find(right);
    if (left != right) {
      parents_.try_emplace(left, left);
      parents_[right] = left;
    }
  }

 private:
  // Each value's parent in its class. A representative is its own parent;
  // find follows parents to it, and merge points one representative at the
  // other.
  folly::F14FastMap<T, T> parents_;
};

} // namespace facebook::axiom::optimizer
