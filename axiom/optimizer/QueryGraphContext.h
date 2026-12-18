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

#include <memory>

#include <fmt/format.h>
#include <folly/container/F14Map.h>
#include <folly/container/F14Set.h>
#include <folly/hash/Hash.h>
#include <functional>
#include "axiom/common/Enums.h"
#include "axiom/connectors/ConnectorMetadata.h"
#include "axiom/optimizer/ArenaCache.h"
#include "velox/common/memory/HashStringAllocator.h"
#include "velox/type/Variant.h"

// #define QG_USE_MALLOC
#define QG_CACHE_ARENA

/// Thread local context and utilities for query planning.

namespace facebook::axiom::optimizer {

class FunctionRegistry;

/// Pointer to an arena allocated interned copy of a null terminated string.
/// Used for identifiers. Allows comparing strings by comparing pointers.
using Name = const char*;

using TypeCP = const velox::Type*;

/// Shorthand for a view on an array of T*
template <typename T>
using CPSpan = std::span<const T* const>;

class PlanObject;

using PlanObjectP = PlanObject*;
using PlanObjectCP = const PlanObject*;

struct TypeHasher {
  size_t operator()(const velox::TypePtr& type) const {
    // hash on recursive TypeKind. Structs that differ in field names
    // only or decimals with different precisions will collide, no
    // other collisions expected.
    return type->hashKind();
  }
};

struct TypeComparer {
  bool operator()(const velox::TypePtr& lhs, const velox::TypePtr& rhs) const {
    return *lhs == *rhs;
  }
};

/// Converts std::string to name used in query graph objects. raw pointer to
/// arena allocated const chars.
Name toName(std::string_view string);

namespace v1 {
struct Plan;
using PlanP = Plan*;
class Optimization;
} // namespace v1

/// STL compatible allocator that manages std:: containers allocated in the
/// QueryGraphContext arena.
template <class T>
struct QGAllocator {
  using value_type = T;
  QGAllocator() = default;

  template <typename U>
  explicit QGAllocator(QGAllocator<U> /*other*/) {}

  T* allocate(std::size_t n);

  void deallocate(T* p, std::size_t /*n*/) noexcept;

  friend bool operator==(
      const QGAllocator& /*lhs*/,
      const QGAllocator& /*rhs*/) {
    return true;
  }
};

template <typename T>
using QGVector = std::vector<T, QGAllocator<T>>;

/// Aligns 'raw + 4' forward to 'alignment' bytes within
/// [raw, raw + paddedSize), writes the resulting 4-byte offset from raw
/// in the 4 bytes immediately before the aligned address, and returns
/// the aligned address. 'paddedSize' must be at least
/// 'bytes + alignment + 4'.
inline void*
alignWithDelta(char* raw, size_t bytes, size_t alignment, size_t paddedSize) {
  void* aligned = raw + 4;
  paddedSize -= 4;
  aligned = std::align(alignment, bytes, aligned, paddedSize);
  VELOX_DCHECK_NOT_NULL(aligned);
  int32_t delta = static_cast<int32_t>(static_cast<char*>(aligned) - raw - 4);
  *reinterpret_cast<int32_t*>(static_cast<char*>(aligned) - 4) = delta;
  return aligned;
}

/// Returns the raw pointer that backs an aligned pointer produced by
/// alignWithDelta().
inline void* rawFromAligned(void* aligned) {
  int32_t delta = *reinterpret_cast<int32_t*>(static_cast<char*>(aligned) - 4);
  return static_cast<char*>(aligned) - 4 - delta;
}

/// An allocator backed by QueryGraphContext that guarantees a configurable
/// alignment. The alignment must be a power of 2 and not be 0. This allocator
/// can be used with folly F14 containers that require 16-byte alignment.
template <class T, uint8_t Alignment = 16>
struct QGAlignedAllocator {
  using value_type = T;

  static_assert(Alignment != 0, "Alignment cannot be 0.");
  static_assert(
      (Alignment & (Alignment - 1)) == 0,
      "Alignment must be a power of 2.");

  template <class Other>
  struct rebind {
    using other = QGAlignedAllocator<Other, Alignment>;
  };

  QGAlignedAllocator() = default;

  template <class U, uint8_t A>
  explicit QGAlignedAllocator(const QGAlignedAllocator<U, A>& /*other*/) {}

  T* allocate(std::size_t n);

  void deallocate(T* p, std::size_t n) noexcept;

  friend bool operator==(
      const QGAlignedAllocator& /*lhs*/,
      const QGAlignedAllocator& /*rhs*/) {
    return true;
  }

 private:
  // Pad the memory user requested by some padding to facilitate memory
  // alignment later. Memory layout:
  // - padding (length is stored in `delta`)
  // - delta (4 bytes storing the size of padding)
  // - the aligned ptr
  static std::size_t calculatePaddedSize(std::size_t n) {
    return velox::checkedPlus<size_t>(
        Alignment + 4, velox::checkedMultiply(n, sizeof(T)));
  }
};

/// F14FastMap using QGAlignedAllocator for use in QueryGraphContext.
template <
    typename Key,
    typename Value,
    typename Hasher = std::hash<Key>,
    typename KeyEqual = std::equal_to<Key>>
using QGF14FastMap = folly::F14FastMap<
    Key,
    Value,
    Hasher,
    KeyEqual,
    QGAlignedAllocator<std::pair<const Key, Value>>>;

/// F14FastSet using QGAlignedAllocator for use in QueryGraphContext.
template <
    typename Key,
    typename Hasher = std::hash<Key>,
    typename KeyEqual = std::equal_to<Key>>
using QGF14FastSet =
    folly::F14FastSet<Key, Hasher, KeyEqual, QGAlignedAllocator<Key>>;

/// Elements of subfield paths. The QueryGraphContext holds a dedupped
/// collection of distinct paths.
enum class StepKind : uint8_t {
  /// Reads a struct field: by name in 'field', or by position in 'id' when
  /// the field has no usable name.
  kField,
  /// Reads a map value by key or an array element by one-based index. The key
  /// is in 'field' for a VARCHAR key and in 'id' otherwise.
  kSubscript,
  /// Same as kSubscript, through element_at. Recorded only by the v1
  /// optimizer.
  kElementAt,
  /// Reads only whether the value the earlier steps reach is null. Always the
  /// last step of a path.
  kIsNull,
};

AXIOM_DECLARE_ENUM_NAME(StepKind);

struct Step {
  StepKind kind;

  /// VARCHAR map key if kind is kSubscript or kElementAt. Struct field name if
  /// kind is kField. Unused for kIsNull.
  Name field{nullptr};

  /// Integer map key or one-based array index if kind is kSubscript or
  /// kElementAt. Field position if kind is kField and 'field' is null. Unused
  /// for kIsNull.
  int64_t id{0};

  /// True if all fields/keys are accessed at this level but there is a subset
  /// of fields accessed at a child level. Such a wildcard step has no key:
  /// 'field' is null and 'id' is 0.
  bool allFields{false};

  /// Returns the index in 'rowType' of the field a kField step reads.
  int32_t fieldIndex(const velox::RowType& rowType) const;

  bool operator==(const Step& other) const;

  bool operator<(const Step& other) const;

  bool operator>=(const Step& other) const {
    return !(*this < other);
  }

  bool operator>(const Step& other) const {
    return other < *this;
  }

  size_t hash() const;
};

using StepVector = QGVector<Step>;

class BitSet;

class Path {
 public:
  Path() = default;

  explicit Path(std::span<const Step> steps, std::false_type /*reverse*/)
      : steps_{steps.begin(), steps.end()} {}

  explicit Path(std::span<const Step> steps, std::true_type /*reverse*/)
      : steps_{steps.rbegin(), steps.rend()} {}

  void operator delete(void* ptr);

  /// True if 'prefix' is a prefix of 'this', but doesn't equal to 'this'.
  bool hasPrefix(const Path& prefix) const;

  /// True if reading 'this' reads all of 'other': 'this' is no longer than
  /// 'other', and each of its steps equals the step of 'other' at the same
  /// position or is a wildcard. Given [*].a, covers [0].a and [0].a.b but not
  /// [0].b.
  bool covers(const Path& other) const;

  /// True if a step of 'this' is a wildcard subscript.
  bool hasWildcard() const;

  /// True if 'this' reads only whether a value is null: its last step is
  /// kIsNull.
  bool isNullCheck() const {
    return !steps_.empty() && steps_.back().kind == StepKind::kIsNull;
  }

  Path* field(const char* name) {
    VELOX_CHECK(mutable_);
    steps_.push_back(Step{.kind = StepKind::kField, .field = toName(name)});
    return this;
  }

  Path* subscript(const char* name) {
    VELOX_CHECK(mutable_);
    steps_.push_back(Step{.kind = StepKind::kSubscript, .field = toName(name)});
    return this;
  }

  Path* subscript(int64_t id) {
    VELOX_CHECK(mutable_);
    steps_.push_back(Step{.kind = StepKind::kSubscript, .id = id});
    return this;
  }

  const StepVector& steps() const {
    return steps_;
  }

  int32_t id() const {
    return id_;
  }

  bool empty() const {
    return steps_.empty();
  }

  void setId(int32_t id) const {
    VELOX_CHECK(mutable_);
    id_ = id;
  }

  bool operator==(const Path& other) const;

  bool operator<(const Path& other) const;

  bool operator>=(const Path& other) const {
    return !(*this < other);
  }

  bool operator>(const Path& other) const {
    return other < *this;
  }

  size_t hash() const;

  std::string toString() const;

  void makeImmutable() const {
    mutable_ = false;
  }

  /// Reduces 'subfields' to the shortest paths that cover it: drops every path
  /// that has a prefix in 'subfields', since reading the prefix already reads
  /// the longer path. Given {m[k].a, m[k].a.b, m[k], s.x}, keeps {m[k], s.x}.
  ///
  /// An empty result means the whole column is read and no subfield pruning is
  /// possible. That happens either because 'subfields' was already empty or
  /// because it held a zero-step path, which stands for the whole column and
  /// makes every other path redundant.
  static void subfieldSkyline(BitSet& subfields);

  /// Drops every path in 'subfields' that a path with a wildcard step covers
  /// (see 'covers'): given {m[0].a, m[*].a}, keeps {m[*].a}.
  static void dropCoveredByWildcards(BitSet& subfields);

 private:
  StepVector steps_;
  mutable int32_t id_{-1};
  mutable bool mutable_{true};
};

using PathCP = const Path*;

struct PathHasher {
  size_t operator()(const PathCP path) const {
    return path->hash();
  }
};

struct PathComparer {
  bool operator()(const PathCP left, const PathCP right) const {
    return *left == *right;
  }
};

/// Holds function names with well-defined semantics that the optimizer can use
/// for expression analysis and transformations. These are looked up from the
/// function registry during query graph construction.
struct FunctionNames {
  /// Scalar functions.
  Name equality{nullptr};
  Name negation{nullptr};
  Name elementAt{nullptr};
  Name subscript{nullptr};
  Name cardinality{nullptr};
  Name lt{nullptr};
  Name lte{nullptr};
  Name gt{nullptr};
  Name gte{nullptr};
  Name isNull{nullptr};
  Name distinctFrom{nullptr};
  Name between{nullptr};
  Name like{nullptr};
  Name random{nullptr};
  Name fail{nullptr};

  /// Aggregate functions.
  Name arbitrary{nullptr};
  Name count{nullptr};

  /// Window functions.
  Name rowNumber{nullptr};
  Name rank{nullptr};
  Name denseRank{nullptr};

  /// True if 'name' is a ranking window function (row_number, rank,
  /// dense_rank).
  bool isRanking(Name name) const {
    return name == rowNumber || name == rank || name == denseRank;
  }
};

/// Names of the internal functions: those the optimizer adds to plans to
/// compute values during execution, as opposed to the functions in
/// FunctionNames, which it interprets to derive facts. They are the internal
/// prefix followed by the function's name. They exist only when the process
/// registered the prefix, and then all are set.
struct InternalFunctionNames {
  Name bigintAdd{nullptr};
  Name arrayAppend{nullptr};
  Name arrayPrepend{nullptr};
  Name arrayContains{nullptr};
  Name arraysOverlap{nullptr};
};

/// Context for making a query plan. Owns all memory associated to
/// planning, except for the input PlanNode tree. The result of
/// planning is also owned by 'this', so the planning result must be
/// copied into a non-owned target specific representation before
/// destroying 'this'. QueryGraphContext is not thread safe and may
/// be accessed from one thread at a time. Memory allocation
/// references this via a thread local through queryCtx().
class QueryGraphContext {
 public:
  static constexpr int32_t kArenaAlignment = 8;

  /// 'maxPlanObjects' caps how many plan objects this query may create; a
  /// query that exceeds it fails rather than planning. The sets kept per
  /// object are indexed by object id, so planning memory grows with the
  /// square of this count, and an unbounded plan exhausts memory instead of
  /// erroring. See OptimizerOptions::kMaxPlanObjectsDefault.
  /// 'functionRegistry' supplies function semantics for the query and must be
  /// non-null.
  QueryGraphContext(
      velox::HashStringAllocator& allocator,
      int32_t maxPlanObjects,
      std::shared_ptr<const FunctionRegistry> functionRegistry);

  /// Returns a new unique id to use for 'object' and associates 'object' to
  /// this id. Tagging objects with integers ids is useful for efficiently
  /// representing sets of objects as bitmaps.
  int32_t newId(PlanObject* object) {
    VELOX_USER_CHECK_LT(
        objects_.size(),
        maxPlanObjects_,
        "Query is too complex to plan: it exceeds the plan object limit. Most plan objects by type: {}",
        topPlanObjectTypes(3));
    objects_.push_back(object);
    return static_cast<int32_t>(objects_.size() - 1);
  }

  /// Returns the number of plan objects created so far.
  size_t numPlanObjects() const {
    return objects_.size();
  }

  /// Returns the bytes the arena holds, including freed allocations it keeps
  /// for reuse.
  int64_t arenaBytes() const {
    return allocator_.retainedSize();
  }

  /// Allocates 'size' bytes from the arena of 'this', aligned to
  /// kArenaAlignment. The allocation lives until free() is called on it or
  /// the arena is destroyed.
  void* allocate(int32_t size) {
    // See facebookincubator/axiom#1422: required for libc++ std::hash<T*>
    // correctness under TBAA.
    size_t paddedSize = static_cast<size_t>(size) + kArenaAlignment + 4;
    char* ptr;
#ifdef QG_TEST_USE_MALLOC
    // Benchmark-only. Dropping the arena will not free un-free'd allocs.
    ptr = reinterpret_cast<char*>(::malloc(paddedSize));
#elif defined(QG_CACHE_ARENA)
    ptr = reinterpret_cast<char*>(
        cache_.allocate(static_cast<int32_t>(paddedSize)));
#else
    ptr = reinterpret_cast<char*>(allocator_.allocate(paddedSize)->begin());
#endif
    return alignWithDelta(ptr, size, kArenaAlignment, paddedSize);
  }

  /// Frees ptr, which must have been allocated with allocate() above. Calling
  /// this is not mandatory since objects from the arena get freed at latest
  /// when the arena is destroyed.
  void free(void* ptr) {
    void* raw = rawFromAligned(ptr);
#ifdef QG_TEST_USE_MALLOC
    ::free(raw);
#elif defined(QG_CACHE_ARENA)
    cache_.free(raw);
#else
    allocator_.free(velox::HashStringAllocator::headerOf(raw));
#endif
  }

  /// Returns the object associated to 'id'. See newId()
  PlanObjectCP objectAt(int32_t id) {
    return objects_[id];
  }

  PlanObjectP mutableObjectAt(int32_t id) {
    return objects_[id];
  }

  /// Returns the top level plan being processed when printing operator trees.
  /// If non-null, allows showing percentages.
  v1::PlanP& contextPlan() {
    return contextPlan_;
  }

  /// The top level Optimization instance.
  v1::Optimization*& optimization() {
    return optimization_;
  }

  /// If false, correlation names are not included in Column::toString(). Used
  /// for canonicalizing join cache keys.
  bool& cnamesInExpr() {
    return cnamesInExpr_;
  }

  /// Returns the function names used for expression analysis.
  const FunctionNames& functionNames() const {
    return functionNames_;
  }

  /// Returns the names of the internal functions, or nullopt when the process
  /// registered no internal prefix.
  const std::optional<InternalFunctionNames>& internalFunctionNames() const {
    return internalFunctionNames_;
  }

  /// Returns the function semantics used to plan this query.
  const FunctionRegistry& functionRegistry() const {
    return *functionRegistry_;
  }

  /// Returns the interned representation of 'str', i.e. Returns a
  /// pointer to a canonical null terminated const char* with the same
  /// characters as 'str'. Allows comparing names by comparing
  /// pointers.
  Name toName(std::string_view str);

  // Records the use of a TypePtr in optimization. Returns a canonical
  // representative of the type, allowing pointer equality for exact match.
  // Allows mapping from the Type* back to TypePtr.
  const velox::Type* toType(const velox::TypePtr& type);

  /// Returns the canonical TypePtr corresponding to 'type'. 'type' must have
  /// been previously returned by toType().
  const velox::TypePtr& toTypePtr(const velox::Type* type);

  /// Returns the interned instance of 'path'. 'path' is either
  /// retained if it is not previously known or it is deleted. Must be
  /// allocated from the arena of 'this'.
  PathCP toPath(PathCP path);

  PathCP pathById(uint32_t id) {
    VELOX_DCHECK_LT(id, pathById_.size());
    return pathById_[id];
  }

  /// Takes ownership of a Variant for the duration. Variants are allocated
  /// with new so not in the arena.
  velox::Variant* registerVariant(std::unique_ptr<velox::Variant> value) {
    allVariants_.push_back(std::move(value));
    return allVariants_.back().get();
  }

  /// Returns 'type' coarsened to at most 'numWorkers' groups and owned for the
  /// duration, so a plan can hold it as a plain pointer. Memoized on the pair,
  /// so scaling one type the same way twice yields one object and the nodes
  /// and partitionings holding it stay pointer-equal.
  const connector::PartitionType* scaledPartitionType(
      const connector::PartitionType* type,
      int32_t numWorkers);

  /// The partitioning two connector-bucketed sides agree on, or null when they
  /// do not copartition. Owned for the duration and memoized on the pair, so
  /// the same fold always yields the same object.
  const connector::PartitionType* copartitionedType(
      const connector::PartitionType* left,
      const connector::PartitionType* right);

  /// Takes ownership of a PartitionType derived during planning (a
  /// `copartition` result) and returns a plain pointer to it. Idempotent: the
  /// same object registered twice is stored once.
  const connector::PartitionType* registerPartitionType(
      std::shared_ptr<const connector::PartitionType> type);

  /// The owning pointer for a type handed out by the two calls above. Used
  /// when emitting a plan that outlives this context. Null if 'type' was never
  /// registered here.
  std::shared_ptr<const connector::PartitionType> sharedPartitionType(
      const connector::PartitionType* type) const;

  /// Reserves all external names before the first call to `newName()`.
  void reserveNames(std::span<const std::string> names);

  /// Returns a globally unique interned name `{prefix}{N}` within this query
  /// context. Example: `newName("a_")` returns `"a_47"`.
  Name newName(std::string_view prefix);

  /// True when the v2 optimizer is driving this query. v2 runs without an
  /// `Optimization` (a v1 construct), so a null `optimization()` marks v2.
  bool isV2() const {
    return optimization_ == nullptr;
  }

 private:
  void populateFunctionNames();

  velox::TypePtr dedupType(const velox::TypePtr& type);

  velox::HashStringAllocator& allocator_;
  ArenaCache cache_;

  // PlanObjects are stored at the index given by their id.
  std::vector<PlanObjectP> objects_;

  // Returns the 'top' most numerous plan object types and their counts, for
  // the error newId() raises at the limit.
  std::string topPlanObjectTypes(size_t top) const;

  // See the constructor. Always >= 1, so the comparison in newId() is
  // meaningful; size_t to compare against objects_.size() without a cast.
  const size_t maxPlanObjects_;

  const std::shared_ptr<const FunctionRegistry> functionRegistry_;

  // Set of interned copies of identifiers. insert() into this returns the
  // canonical interned copy of any string. Lifetime is limited to 'allocator_'.
  folly::F14FastSet<std::string_view> names_;

  folly::F14FastSet<velox::TypePtr, TypeHasher, TypeComparer> deduppedTypes_;

  // Maps raw Type* back to shared TypePtr. Used in toType()() and toTypePtr().
  folly::F14FastMap<const velox::Type*, velox::TypePtr> toTypePtr_;

  folly::F14FastSet<PathCP, PathHasher, PathComparer> deduppedPaths_;

  std::vector<PathCP> pathById_;

  v1::PlanP contextPlan_{nullptr};
  v1::Optimization* optimization_{nullptr};
  bool cnamesInExpr_{true};
  FunctionNames functionNames_;
  std::optional<InternalFunctionNames> internalFunctionNames_;

  std::vector<std::unique_ptr<velox::Variant>> allVariants_;

  // PartitionTypes derived during planning, owned for the duration. Keyed by
  // the object so a plain pointer can be traded back for its owner, and by
  // (type, worker count) so scaling is done once.
  folly::F14FastMap<
      const connector::PartitionType*,
      std::shared_ptr<const connector::PartitionType>>
      partitionTypes_;
  folly::F14FastMap<
      std::pair<const connector::PartitionType*, int32_t>,
      const connector::PartitionType*,
      folly::Hash>
      scaledPartitionTypes_;
  folly::F14FastMap<
      std::pair<
          const connector::PartitionType*,
          const connector::PartitionType*>,
      const connector::PartitionType*,
      folly::Hash>
      copartitionedTypes_;

  uint32_t nameCounter_{0};

  // Names unavailable to newName(), including logical-plan symbols and names
  // returned by earlier calls.
  folly::F14FastSet<std::string_view> reservedNames_;
};

/// Returns a mutable reference to the calling thread's QueryGraphContext.
QueryGraphContext*& queryCtx();

/// The lowest stack address the calling thread's planning may reach (stacks
/// grow down), or null for no bound.
const char*& planningStackLimit();

/// Throws a VeloxUserError when the calling frame lies below
/// planningStackLimit(): a pass recursing once per plan node calls it so a
/// plan too deep for the stack is refused rather than overflowing it. It also
/// runs checkPlanningInterrupt().
void checkPlanningStack();

/// The calling thread's planning interruption check, or null for none. It
/// throws to abandon planning, e.g. when the statement was cancelled.
const std::function<void()>*& planningInterrupt();

/// Runs planningInterrupt(), if set: at once when 'now' (between passes),
/// else at most once every 256 calls on this thread (per recursion step and
/// per enumerated join set).
void checkPlanningInterrupt(bool now = false);

template <class T>
T* QGAllocator<T>::allocate(std::size_t n) {
  return reinterpret_cast<T*>(
      queryCtx()->allocate(velox::checkedMultiply(n, sizeof(T))));
}

template <class T>
void QGAllocator<T>::deallocate(T* p, std::size_t /*n*/) noexcept {
  queryCtx()->free(p);
}

template <class T, uint8_t Alignment>
T* QGAlignedAllocator<T, Alignment>::allocate(std::size_t n) {
  auto paddedSize = calculatePaddedSize(n);
  auto* ptr = reinterpret_cast<char*>(queryCtx()->allocate(paddedSize));
  return reinterpret_cast<T*>(
      alignWithDelta(ptr, n * sizeof(T), Alignment, paddedSize));
}

template <class T, uint8_t Alignment>
void QGAlignedAllocator<T, Alignment>::deallocate(
    T* p,
    std::size_t /*n*/) noexcept {
  queryCtx()->free(rawFromAligned(p));
}

template <class T, class... Args>
inline T* make(Args&&... args) {
  static_assert(
      alignof(T) <= QueryGraphContext::kArenaAlignment,
      "Type alignment exceeds arena alignment.");
  return new (queryCtx()->allocate(sizeof(T))) T(std::forward<Args>(args)...);
}

/// Shorthand for toType() in queryCtx().
const velox::Type* toType(const velox::TypePtr& type);

/// Shorthand for toTypePtr() in queryCtx().
const velox::TypePtr& toTypePtr(const velox::Type* type);

/// Shorthand for toPath() in queryCtx().
PathCP toPath(std::span<const Step> steps, bool reverse = false);

inline void Path::operator delete(void* ptr) {
  queryCtx()->free(ptr);
}

/// Shorthand for registerVariant() in queryCtx().
template <typename... Args>
velox::Variant* registerVariant(Args&&... args) {
  return queryCtx()->registerVariant(
      std::make_unique<velox::Variant>(std::forward<Args>(args)...));
}

// Forward declarations of common types and collections.
class Expr;
using ExprCP = const Expr*;
using ExprVector = QGVector<ExprCP>;

class Column;
using ColumnCP = const Column*;
using ColumnVector = QGVector<ColumnCP>;

class Literal;
using LiteralCP = const Literal*;

class Aggregate;
using AggregateCP = const Aggregate*;

} // namespace facebook::axiom::optimizer

AXIOM_ENUM_FORMATTER(facebook::axiom::optimizer::StepKind);
