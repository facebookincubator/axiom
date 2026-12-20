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

#include <utility>

#include "velox/common/base/Exceptions.h"

namespace facebook::axiom {

/// Two ranges of equal length walked in step. Built by zip.
template <typename First, typename Second>
class ZipView {
 public:
  ZipView(First& first, Second& second) : first_{first}, second_{second} {
    VELOX_CHECK_EQ(
        first.size(), second.size(), "Ranges to zip must have equal lengths");
  }

  class Iterator {
   public:
    Iterator(
        decltype(std::declval<First&>().begin()) first,
        decltype(std::declval<Second&>().begin()) second)
        : first_{first}, second_{second} {}

    auto operator*() const {
      return std::pair<decltype(*first_), decltype(*second_)>{
          *first_, *second_};
    }

    Iterator& operator++() {
      ++first_;
      ++second_;
      return *this;
    }

    bool operator!=(const Iterator& other) const {
      return first_ != other.first_;
    }

   private:
    decltype(std::declval<First&>().begin()) first_;
    decltype(std::declval<Second&>().begin()) second_;
  };

  Iterator begin() const {
    return {first_.begin(), second_.begin()};
  }

  Iterator end() const {
    return {first_.end(), second_.end()};
  }

 private:
  First& first_;
  Second& second_;
};

/// Walks two ranges of equal length in step, yielding a pair of references to
/// the elements at each position:
///
///   for (auto [left, right] : zip(leftKeys, rightKeys)) {
///     classes.merge(left, right);
///   }
///
/// Takes the ranges by lvalue reference, so a temporary range does not
/// compile. Stands in for std::views::zip until Axiom builds with C++23.
template <typename First, typename Second>
ZipView<First, Second> zip(First& first, Second& second) {
  return {first, second};
}

} // namespace facebook::axiom
