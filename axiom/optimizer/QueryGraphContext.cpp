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

#include <algorithm>

#include <folly/String.h>
#include <folly/hash/Hash.h>
#include "axiom/optimizer/BitSet.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "axiom/optimizer/QueryGraph.h"

namespace facebook::axiom::optimizer {

namespace {
const auto& stepKindNames() {
  static const folly::F14FastMap<StepKind, std::string_view> kNames = {
      {StepKind::kField, "FIELD"},
      {StepKind::kSubscript, "SUBSCRIPT"},
      {StepKind::kElementAt, "ELEMENT_AT"},
      {StepKind::kIsNull, "IS_NULL"},
  };
  return kNames;
}
} // namespace

AXIOM_DEFINE_ENUM_NAME(StepKind, stepKindNames);

std::string QueryGraphContext::topPlanObjectTypes(size_t top) const {
  folly::F14FastMap<PlanType, size_t> counts;
  for (const auto* object : objects_) {
    ++counts[object->type()];
  }
  std::vector<std::pair<PlanType, size_t>> sorted(counts.begin(), counts.end());
  top = std::min(top, sorted.size());
  std::partial_sort(
      sorted.begin(),
      sorted.begin() + top,
      sorted.end(),
      [](const auto& a, const auto& b) { return a.second > b.second; });
  std::vector<std::string> parts;
  parts.reserve(top);
  for (size_t i = 0; i < top; ++i) {
    parts.push_back(
        fmt::format(
            "{}: {}", PlanTypeName::toName(sorted[i].first), sorted[i].second));
  }
  return folly::join(", ", parts);
}

QueryGraphContext::QueryGraphContext(
    velox::HashStringAllocator& allocator,
    int32_t maxPlanObjects,
    std::shared_ptr<const FunctionRegistry> functionRegistry)
    : allocator_(allocator),
      cache_(allocator_),
      maxPlanObjects_(maxPlanObjects),
      functionRegistry_(std::move(functionRegistry)) {
  VELOX_USER_CHECK_GE(maxPlanObjects, 1, "max_plan_objects must be >= 1");
  VELOX_CHECK_NOT_NULL(functionRegistry_);

  auto addName = [&](const char* name) {
    names_.emplace(std::string_view(name, strlen(name)));
  };

  addName(SpecialFormCallNames::kAnd);
  addName(SpecialFormCallNames::kOr);
  addName(SpecialFormCallNames::kCast);
  addName(SpecialFormCallNames::kTryCast);
  addName(SpecialFormCallNames::kTry);
  addName(SpecialFormCallNames::kCoalesce);
  addName(SpecialFormCallNames::kIf);
  addName(SpecialFormCallNames::kSwitch);
  addName(SpecialFormCallNames::kCase);
  addName(SpecialFormCallNames::kIn);
  addName(SpecialFormCallNames::kRowConstructor);

  populateFunctionNames();
}

QueryGraphContext*& queryCtx() {
  static thread_local QueryGraphContext* context;
  return context;
}

const char*& planningStackLimit() {
  static thread_local const char* limit;
  return limit;
}

void checkPlanningStack() {
  const auto* limit = planningStackLimit();
  if (limit != nullptr &&
      static_cast<const char*>(__builtin_frame_address(0)) < limit) {
    VELOX_USER_FAIL(
        "Query is too complex to plan: it exceeds the planning stack limit");
  }
  checkPlanningInterrupt();
}

const std::function<void()>*& planningInterrupt() {
  static thread_local const std::function<void()>* check;
  return check;
}

void checkPlanningInterrupt(bool now) {
  static thread_local uint32_t countdown{0};
  const auto* check = planningInterrupt();
  if (check == nullptr || (!now && countdown-- != 0)) {
    return;
  }
  countdown = 256;
  (*check)();
}

const char* QueryGraphContext::toName(std::string_view str) {
  auto it = names_.find(str);
  if (it != names_.end()) {
    return it->data();
  }

  char* data = allocator_.allocate(str.size() + 1)->begin(); // NOLINT
  memcpy(data, str.data(), str.size());
  data[str.size()] = 0;
  names_.insert(std::string_view(data, str.size()));
  return data;
}

Name toName(std::string_view string) {
  return queryCtx()->toName(string);
}

void QueryGraphContext::reserveNames(std::span<const std::string> names) {
  for (const auto& name : names) {
    reservedNames_.insert(toName(name));
  }
}

Name QueryGraphContext::newName(std::string_view prefix) {
  for (;;) {
    const Name candidate = toName(fmt::format("{}{}", prefix, ++nameCounter_));
    if (reservedNames_.insert(candidate).second) {
      return candidate;
    }
  }
}

const velox::Type* QueryGraphContext::toType(const velox::TypePtr& type) {
  return dedupType(type).get();
}

velox::TypePtr QueryGraphContext::dedupType(const velox::TypePtr& type) {
  auto it = deduppedTypes_.find(type);
  if (it != deduppedTypes_.end()) {
    return *it;
  }

  const auto size = type->size();
  if (size == 0) {
    deduppedTypes_.insert(type);
    toTypePtr_[type.get()] = type;
    return type;
  }

  // Custom types (e.g., IPPREFIX) extend built-in types like RowType.
  // Reconstructing them as a plain built-in type would lose their identity.
  // Preserve the original type.
  if (velox::customTypeExists(type->name())) {
    VELOX_USER_CHECK(
        type->parameters().empty(),
        "Custom types with type parameters are not supported: {}",
        type->toString());
    deduppedTypes_.insert(type);
    toTypePtr_[type.get()] = type;
    return type;
  }

  std::vector<velox::TypePtr> children;
  children.reserve(size);
  for (auto i = 0; i < size; ++i) {
    children.push_back(dedupType(type->childAt(i)));
  }
  velox::TypePtr newType;
  switch (type->kind()) {
    case velox::TypeKind::ROW:
      newType = ROW(type->asRow().names(), std::move(children));
      break;
    case velox::TypeKind::ARRAY:
      newType = ARRAY(children[0]);
      break;
    case velox::TypeKind::MAP:
      newType = MAP(children[0], children[1]);
      break;
    case velox::TypeKind::FUNCTION: {
      auto returnType = std::move(children.back());
      children.pop_back();
      newType = FUNCTION(std::move(children), std::move(returnType));
    } break;
    default:
      VELOX_FAIL("Type has size > 0 and is not row/array/map");
  }
  deduppedTypes_.insert(newType);
  toTypePtr_[newType.get()] = newType;
  return newType;
}

const velox::TypePtr& QueryGraphContext::toTypePtr(const velox::Type* type) {
  auto it = toTypePtr_.find(type);
  if (it != toTypePtr_.end()) {
    return it->second;
  }
  VELOX_FAIL("Cannot translate {} back to TypePtr", type->toString());
}

const velox::Type* toType(const velox::TypePtr& type) {
  return queryCtx()->toType(type);
}

const velox::TypePtr& toTypePtr(const velox::Type* type) {
  return queryCtx()->toTypePtr(type);
}

int32_t Step::fieldIndex(const velox::RowType& rowType) const {
  VELOX_CHECK_EQ(kind, StepKind::kField);
  return field != nullptr ? rowType.getChildIdx(field)
                          : static_cast<int32_t>(id);
}

bool Step::operator==(const Step& other) const {
  return kind == other.kind && field == other.field && id == other.id &&
      allFields == other.allFields;
}

bool Step::operator<(const Step& other) const {
  if (kind != other.kind) {
    return kind < other.kind;
  }

  if (field != other.field) {
    return field < other.field;
  }

  if (id != other.id) {
    return id < other.id;
  }

  return allFields < other.allFields;
}

size_t Step::hash() const {
  return folly::hash::hash_combine(kind, field, id, allFields);
}

size_t Path::hash() const {
  size_t h = 123;
  for (auto& step : steps_) {
    h = (h + 1921) * step.hash();
  }
  return h;
}

bool Path::operator==(const Path& other) const {
  if (steps_.size() != other.steps_.size()) {
    return false;
  }

  for (size_t i = 0; i < steps_.size(); ++i) {
    if (steps_[i] != other.steps_[i]) {
      return false;
    }
  }
  return true;
}

bool Path::operator<(const Path& other) const {
  for (auto i = 0; i < steps_.size() && i < other.steps_.size(); ++i) {
    if (steps_[i] < other.steps_[i]) {
      return true;
    }
    if (steps_[i] > other.steps_[i]) {
      return false;
    }
  }
  return steps_.size() < other.steps_.size();
}

bool Path::hasPrefix(const Path& prefix) const {
  if (prefix.steps_.size() >= steps_.size()) {
    return false;
  }

  for (size_t i = 0; i < prefix.steps_.size(); ++i) {
    if (steps_[i] != prefix.steps_[i]) {
      return false;
    }
  }
  return true;
}

bool Path::covers(const Path& other) const {
  if (steps_.size() > other.steps_.size()) {
    return false;
  }

  for (size_t i = 0; i < steps_.size(); ++i) {
    const auto& step = steps_[i];
    const auto& otherStep = other.steps_[i];
    if (step == otherStep) {
      continue;
    }
    if (!step.allFields) {
      return false;
    }
  }
  return true;
}

bool Path::hasWildcard() const {
  return std::ranges::any_of(
      steps_, [](const Step& step) { return step.allFields; });
}

void Path::dropCoveredByWildcards(BitSet& subfields) {
  auto ctx = queryCtx();
  std::vector<PathCP> wildcards;
  subfields.forEach([&](auto id) {
    PathCP path = ctx->pathById(id);
    if (path->hasWildcard()) {
      wildcards.push_back(path);
    }
  });
  if (wildcards.empty()) {
    return;
  }

  const BitSet candidates = subfields;
  candidates.forEach([&](auto id) {
    PathCP path = ctx->pathById(id);
    for (PathCP wildcard : wildcards) {
      if (wildcard != path && wildcard->covers(*path)) {
        subfields.erase(id);
        return;
      }
    }
  });
}

std::string Path::toString() const {
  if (steps_.empty()) {
    return "<empty>";
  }

  std::stringstream out;
  for (auto& step : steps_) {
    switch (step.kind) {
      case StepKind::kField:
        if (step.field) {
          out << "." << step.field;
          break;
        }
        out << fmt::format("__{}", step.id);
        break;
      case StepKind::kSubscript:
      case StepKind::kElementAt:
        if (step.field) {
          out << "[" << step.field << "]";
        } else {
          out << "[" << step.id << "]";
        }
        break;
      case StepKind::kIsNull:
        out << " IS NULL";
        break;
    }
  }
  return out.str();
}

PathCP QueryGraphContext::toPath(PathCP path) {
  path->setId(static_cast<int32_t>(pathById_.size()));
  path->makeImmutable();
  auto pair = deduppedPaths_.insert(path);
  if (path != *pair.first) {
    delete path;
  } else {
    pathById_.push_back(path);
  }
  return *pair.first;
}

void Path::subfieldSkyline(BitSet& subfields) {
  if (subfields.empty()) {
    return;
  }

  auto ctx = queryCtx();
  bool allFields = false;
  // Groups paths by their size (number of steps - 1). This allows efficient
  // prefix-based filtering: paths at index i can only be prefixes of paths at
  // indices > i.
  std::vector<std::vector<PathCP>> bySize;
  subfields.forEach([&](auto id) {
    auto path = ctx->pathById(id);
    auto size = path->steps().size();
    if (size == 0) {
      allFields = true;
    }
    if (!allFields) {
      --size;
      if (size >= bySize.size()) {
        bySize.resize(size + 1);
      }
      bySize[size].push_back(path);
    }
  });

  if (allFields) {
    subfields = BitSet();
    return;
  }

  for (auto& set : bySize) {
    std::ranges::sort(
        set, [](PathCP left, PathCP right) { return *left < *right; });
  }

  for (int32_t i = 0; i < bySize.size() - 1; ++i) {
    for (auto path : bySize[i]) {
      // Delete paths where 'path' is a prefix.
      for (int32_t size = i + 1; size < bySize.size(); ++size) {
        ptrdiff_t firstErase = -1;
        auto& paths = bySize[size];
        auto it = std::ranges::lower_bound(
            paths, path, [](PathCP left, PathCP right) {
              return *left < *right;
            });
        while (it != paths.end() && (*it)->hasPrefix(*path)) {
          if (firstErase < 0) {
            firstErase = it - paths.begin();
          }
          subfields.erase((*it)->id());
          ++it;
        }
        if (firstErase != -1) {
          paths.erase(paths.begin() + firstErase, it);
        }
      }
    }
  }
}

PathCP toPath(std::span<const Step> steps, bool reverse) {
  PathCP path = reverse ? make<Path>(steps, std::true_type{})
                        : make<Path>(steps, std::false_type{});
  return queryCtx()->toPath(path);
}

void QueryGraphContext::populateFunctionNames() {
  const auto& registry = *functionRegistry_;

  functionNames_.equality = this->toName(registry.equality());
  functionNames_.negation = this->toName(registry.negation());

  if (auto elementAt = registry.elementAt()) {
    functionNames_.elementAt = this->toName(elementAt.value());
  }

  if (auto subscript = registry.subscript()) {
    functionNames_.subscript = this->toName(subscript.value());
  }

  if (auto cardinality = registry.cardinality()) {
    functionNames_.cardinality = this->toName(cardinality.value());
  }

  if (auto arbitrary = registry.arbitrary()) {
    functionNames_.arbitrary = this->toName(arbitrary.value());
  }

  if (auto count = registry.count()) {
    functionNames_.count = this->toName(count.value());
  }

  if (auto prefix = registry.internalPrefix()) {
    internalFunctionNames_ = InternalFunctionNames{
        .bigintAdd = this->toName(*prefix + "bigint_add"),
        .arrayAppend = this->toName(*prefix + "array_append"),
        .arrayPrepend = this->toName(*prefix + "array_prepend"),
        .arrayContains = this->toName(*prefix + "array_contains"),
        .arraysOverlap = this->toName(*prefix + "arrays_overlap"),
    };
  }

  if (auto lt = registry.lessThan()) {
    functionNames_.lt = this->toName(lt.value());
  }

  if (auto lte = registry.lessThanOrEqual()) {
    functionNames_.lte = this->toName(lte.value());
  }

  if (auto gt = registry.greaterThan()) {
    functionNames_.gt = this->toName(gt.value());
  }

  if (auto gte = registry.greaterThanOrEqual()) {
    functionNames_.gte = this->toName(gte.value());
  }

  if (auto isNull = registry.isNull()) {
    functionNames_.isNull = this->toName(isNull.value());
  }

  if (auto distinctFrom = registry.distinctFrom()) {
    functionNames_.distinctFrom = this->toName(distinctFrom.value());
  }

  if (auto between = registry.between()) {
    functionNames_.between = this->toName(between.value());
  }

  if (auto like = registry.like()) {
    functionNames_.like = this->toName(like.value());
  }

  if (auto random = registry.random()) {
    functionNames_.random = this->toName(random.value());
  }

  if (auto fail = registry.fail()) {
    functionNames_.fail = this->toName(fail.value());
  }

  if (auto rowNumber = registry.rowNumber()) {
    functionNames_.rowNumber = this->toName(rowNumber.value());
  }

  if (auto rank = registry.rank()) {
    functionNames_.rank = this->toName(rank.value());
  }

  if (auto denseRank = registry.denseRank()) {
    functionNames_.denseRank = this->toName(denseRank.value());
  }
}

const connector::PartitionType* QueryGraphContext::scaledPartitionType(
    const connector::PartitionType* type,
    int32_t numWorkers) {
  VELOX_CHECK_NOT_NULL(type);
  auto [it, inserted] =
      scaledPartitionTypes_.emplace(std::pair{type, numWorkers}, nullptr);
  if (inserted) {
    it->second = registerPartitionType(type->scaleDown(numWorkers));
  }
  return it->second;
}

const connector::PartitionType* QueryGraphContext::copartitionedType(
    const connector::PartitionType* left,
    const connector::PartitionType* right) {
  VELOX_CHECK_NOT_NULL(left);
  VELOX_CHECK_NOT_NULL(right);
  auto [it, inserted] =
      copartitionedTypes_.emplace(std::pair{left, right}, nullptr);
  if (inserted) {
    auto folded = left->copartition(*right);
    it->second =
        folded == nullptr ? nullptr : registerPartitionType(std::move(folded));
  }
  return it->second;
}

const connector::PartitionType* QueryGraphContext::registerPartitionType(
    std::shared_ptr<const connector::PartitionType> type) {
  VELOX_CHECK_NOT_NULL(type);
  const auto* raw = type.get();
  partitionTypes_.emplace(raw, std::move(type));
  return raw;
}

std::shared_ptr<const connector::PartitionType>
QueryGraphContext::sharedPartitionType(
    const connector::PartitionType* type) const {
  const auto it = partitionTypes_.find(type);
  return it == partitionTypes_.end() ? nullptr : it->second;
}

} // namespace facebook::axiom::optimizer
