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
#include "axiom/logical_plan/NameMappings.h"
#include <folly/container/F14Map.h>
#include <velox/common/base/Exceptions.h>
#include <algorithm>

namespace facebook::axiom::logical_plan {

std::string NameMappings::QualifiedName::toString() const {
  if (alias.has_value()) {
    return fmt::format("{}.{}", alias.value(), name);
  }

  return name;
}

bool NameMappings::insert(const QualifiedName& name, const std::string& id) {
  if (ambiguousNames_.contains(name)) {
    return false;
  }
  if (!mappings_.emplace(name, id).second) {
    return false;
  }
  reverseIndex_[id].push_back(name);
  return true;
}

void NameMappings::add(const QualifiedName& name, const std::string& id) {
  VELOX_CHECK(!mappings_.contains(name), "Duplicate name: {}", name.toString());
  insert(name, id);
}

void NameMappings::add(const std::string& name, const std::string& id) {
  add(QualifiedName{.alias = {}, .name = name}, id);
}

void NameMappings::markAmbiguous(const QualifiedName& name) {
  ambiguousNames_.insert(name);

  auto it = mappings_.find(name);
  if (it == mappings_.end()) {
    return;
  }

  // The column keeps the name as its output name.
  userNames_.try_emplace(it->second, name.name);

  if (auto entry = reverseIndex_.find(it->second);
      entry != reverseIndex_.end()) {
    auto& names = entry->second;
    std::erase(names, name);
    if (names.empty()) {
      reverseIndex_.erase(entry);
    }
  }

  mappings_.erase(it);
}

void NameMappings::copyAmbiguousNames(const NameMappings& source) {
  for (const auto& name : source.ambiguousNames_) {
    if (!mappings_.contains(name)) {
      ambiguousNames_.insert(name);
    }
  }
}

void NameMappings::markHidden(const std::string& id) {
  hiddenIds_.emplace(id);
}

bool NameMappings::isHidden(const std::string& id) const {
  return hiddenIds_.contains(id);
}

void NameMappings::addUserName(const std::string& id, const std::string& name) {
  auto [it, inserted] = userNames_.emplace(id, name);
  VELOX_CHECK(inserted, "Duplicate user name for column ID: {}", id);
}

const std::string* NameMappings::userName(const std::string& id) const {
  auto it = userNames_.find(id);
  if (it != userNames_.end()) {
    return &it->second;
  }
  return nullptr;
}

void NameMappings::copyUserName(
    const std::string& id,
    const NameMappings& source) {
  if (auto name = source.userName(id)) {
    addUserName(id, *name);
  }
}

std::optional<std::string> NameMappings::lookup(const std::string& name) const {
  auto it = mappings_.find(QualifiedName{.alias = {}, .name = name});
  if (it != mappings_.end()) {
    return it->second;
  }

  return std::nullopt;
}

std::optional<std::string> NameMappings::lookup(
    const std::string& alias,
    const std::string& name) const {
  auto it = mappings_.find(QualifiedName{.alias = alias, .name = name});
  if (it != mappings_.end()) {
    return it->second;
  }

  return std::nullopt;
}

std::vector<NameMappings::QualifiedName> NameMappings::reverseLookup(
    const std::string& id) const {
  auto it = reverseIndex_.find(id);
  if (it == reverseIndex_.end()) {
    return {};
  }
  const auto& names = it->second;
  VELOX_CHECK_LE(names.size(), 2);
  if (names.size() == 2) {
    VELOX_CHECK_EQ(names[0].name, names[1].name);
    VELOX_CHECK_NE(names[0].alias.has_value(), names[1].alias.has_value());
  }
  return names;
}

std::vector<NameMappings::QualifiedName> NameMappings::names(
    std::span<const std::string> ids) const {
  std::vector<QualifiedName> result;
  for (const auto& id : ids) {
    auto it = reverseIndex_.find(id);
    if (it == reverseIndex_.end() || it->second.empty() ||
        hiddenIds_.contains(id)) {
      continue;
    }
    const auto& names = it->second;
    auto unqualified = std::ranges::find_if(
        names, [](const auto& name) { return !name.alias.has_value(); });
    result.push_back(unqualified != names.end() ? *unqualified : names.front());
  }
  return result;
}

// static
std::string NameMappings::join(std::span<const QualifiedName> names) {
  std::string result;
  for (const auto& name : names) {
    if (!result.empty()) {
      result += ", ";
    }
    result += name.toString();
  }
  return result;
}

void NameMappings::clearAliases() {
  folly::erase_if(mappings_, [](const auto& entry) {
    return entry.first.alias.has_value();
  });
  folly::erase_if(ambiguousNames_, [](const QualifiedName& name) {
    return name.alias.has_value();
  });

  rebuildReverseIndex();
}

void NameMappings::setAlias(const std::string& alias) {
  clearAliases();

  // Every unqualified name, mapped or ambiguous, gets the new alias.
  std::vector<std::pair<std::string, std::string>> names;
  for (const auto& [name, id] : mappings_) {
    names.emplace_back(name.name, id);
  }
  for (auto& [name, id] : names) {
    insert(QualifiedName{.alias = alias, .name = std::move(name)}, id);
  }

  std::vector<QualifiedName> ambiguous;
  for (const auto& name : ambiguousNames_) {
    ambiguous.push_back({.alias = alias, .name = name.name});
  }
  ambiguousNames_.insert(ambiguous.begin(), ambiguous.end());
}

void NameMappings::rebuildReverseIndex() {
  reverseIndex_.clear();
  for (const auto& [name, id] : mappings_) {
    reverseIndex_[id].push_back(name);
  }
}

void NameMappings::merge(const NameMappings& other) {
  const auto preserveOtherUserName = [&](const std::string& id,
                                         const std::string& fallback) {
    if (const auto* userName = other.userName(id)) {
      userNames_.try_emplace(id, *userName);
    } else {
      userNames_.try_emplace(id, fallback);
    }
  };

  for (const auto& [name, id] : other.mappings_) {
    if (auto existing = mappings_.find(name); existing != mappings_.end()) {
      // The same name exists on both sides, so it is ambiguous across the
      // merged relations: drop it. A qualified name collides here only when
      // both sides reuse a relation alias. Referencing a dropped name later
      // fails as unresolved, matching Presto's report-at-reference-time
      // behavior.
      preserveOtherUserName(id, name.name);
      markAmbiguous(name);
    } else if (isAmbiguous(name)) {
      preserveOtherUserName(id, name.name);
    } else {
      insert(name, id);
    }
  }

  // A name ambiguous on either side is ambiguous across the merged relations.
  for (const auto& name : other.ambiguousNames_) {
    markAmbiguous(name);
  }

  for (const auto& id : other.hiddenIds_) {
    markHidden(id);
  }

  for (const auto& [id, name] : other.userNames_) {
    userNames_.emplace(id, name);
  }
}

void NameMappings::enableUnqualifiedAccess() {
  folly::F14FastMap<std::string, size_t> counts;
  for (const auto& [name, id] : mappings_) {
    counts[name.name]++;
  }

  std::vector<std::pair<std::string, std::string>> toAdd;

  for (auto& [name, id] : mappings_) {
    if (counts.at(name.name) == 1) {
      if (name.alias.has_value()) {
        toAdd.emplace_back(name.name, id);
      }
    }
  }

  for (const auto& [name, id] : toAdd) {
    add(name, id);
  }
}

folly::F14FastMap<std::string, std::string> NameMappings::uniqueNames() const {
  folly::F14FastMap<std::string, std::string> names;
  for (const auto& [name, id] : mappings_) {
    if (!name.alias.has_value()) {
      names.emplace(id, name.name);
    }
  }
  return names;
}

folly::F14FastSet<std::string> NameMappings::idsWithAlias(
    const std::string& alias) const {
  folly::F14FastSet<std::string> ids;
  for (const auto& [name, id] : mappings_) {
    if (name.alias.has_value() && name.alias.value() == alias) {
      ids.emplace(id);
    }
  }
  return ids;
}

std::string NameMappings::toString() const {
  bool first = true;
  std::stringstream out;
  for (const auto& [name, id] : mappings_) {
    if (!first) {
      out << ", ";
    } else {
      first = false;
    }
    out << name.toString() << " -> " << id;
    if (hiddenIds_.contains(id)) {
      out << " (hidden)";
    }
  }
  return out.str();
}

size_t NameMappings::QualifiedNameHasher::operator()(
    const QualifiedName& value) const {
  size_t h1 = 0;
  if (value.alias.has_value()) {
    h1 = std::hash<std::string>()(value.alias.value());
  }

  size_t h2 = std::hash<std::string>()(value.name);

  return h1 ^ (h2 << 1U);
}
} // namespace facebook::axiom::logical_plan
