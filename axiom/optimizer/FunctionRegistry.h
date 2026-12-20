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

#include <span>
#include "axiom/common/Enums.h"
#include "axiom/logical_plan/Expr.h"
#include "axiom/optimizer/QueryGraphContext.h"
#include "velox/type/Variant.h"

namespace facebook::axiom::optimizer {

/// A bit set that qualifies an Expr. Represents which functions/kinds
/// of functions are found inside the children of an Expr.
class FunctionSet {
 public:
  /// Indicates an aggregate function in the set.
  static constexpr uint64_t kAggregate = 1;

  /// Indicates a non-determinstic function in the set.
  static constexpr uint64_t kNonDeterministic = 1UL << 1;

  /// Indicates an aggregate function that is sensitive to the order of inputs.
  /// Same inputs provided in a different order may produce different results.
  static constexpr uint64_t kOrderSensitiveAggregate = 1UL << 2;

  /// Indicates an aggregate function that ignores duplicate inputs.
  static constexpr uint64_t kIgnoreDuplicatesAggregate = 1UL << 3;

  /// Indicates a function that doesn't propagate nulls, e.g. null in some input
  /// may produce non-null result.
  static constexpr uint64_t kNonDefaultNullBehavior = 1UL << 4;

  /// Indicates a window function in the set.
  static constexpr uint64_t kWindow = 1UL << 5;

  /// Indicates a remote inference function in the set. Velox evaluates such a
  /// call in its own operator, so it cannot stay inside an expression.
  static constexpr uint64_t kInference = 1UL << 6;

  /// Indicates a function with a registered ScalarRewrite in the set.
  static constexpr uint64_t kRewrite = 1UL << 7;

  FunctionSet() : set_(0) {}

  explicit FunctionSet(uint64_t set) : set_(set) {}

  /// True if 'item' is in 'this'.
  bool contains(int64_t item) const {
    return 0 != (set_ & item);
  }

  /// Unions 'this' and 'other' and returns the result.
  FunctionSet operator|(const FunctionSet& other) const {
    return FunctionSet(set_ | other.set_);
  }

  /// Unions 'this' and 'other' and returns the result.
  FunctionSet operator|(uint64_t other) const {
    return FunctionSet(set_ | other);
  }

 private:
  uint64_t set_;
};

/// Describes where the args given to a lambda come from.
enum class LambdaArg : int8_t { kKey, kValue, kElement };

// Lambda function process arrays or maps using lambda expressions.
// Example:
//
//    filter(array, x -> x > 0)
//
//    LambdaInfo{.ordinal = 1, .lambdaArg = {kElement}, .argOrdinal = {0}}
//
// , where .ordinal = 1 says that lambda expression is the second argument of
// the function; .lambdaArg = {kElement} together with .argOrdinal = {0} say
// that the lambda expression takes one argument, which is the element of the
// array, which is to be found in the first argument of the function.
//
// clang-format off
//    transform_values(map, (k, v) -> v + 1)
//
//    LambdaInfo{.ordinal = 1, .lambdaArg = {kKey, kValue}, .argOrdinal = {0, 0}}
// clang-format on
//
// , where ordinal = 1 says that lambda expression is the second argument of the
// function; .lambdaArg = {kKey, kValue} together with .argOrdinal = {0, 0} say
// that lambda expression takes two arguments, which are the key and the value
// of the same map, which is to be found in the first argument of the function.
//
// clang-format off
//    zip(a, b, (x, y) -> x + y)
//
//    LambdaInfo{.ordinal = 2, .lambdaArg = {kElement, kElement}, .argOrdinal = {0, 1}}
// clang-format on
//
// , where ordinal = 2 says that lambda expression is the third argument of the
// function; .lambdaArg = {kElement, kElement} together with .argOrdinal = {0,
// 1} say that lambda expression takes two arguments: first is an element of the
// array in the first argument of the function; second is an element of the
// array in the second argument of the function.
//
struct LambdaInfo {
  /// The ordinal of the lambda in the function's args.
  int32_t ordinal;

  /// Getter applied to the collection given in corresponding 'argOrdinal' to
  /// get each argument of the lambda.
  std::vector<LambdaArg> lambdaArg;

  /// The ordinal of the array or map that provides the lambda argument in the
  /// function's args. 1:1 with lambdaArg.
  std::vector<int32_t> argOrdinal;
};

class Call;
class ExprFactory;

/// Per-row cost of a function call that has no specific cost. Used both when a
/// call has no metadata and when its metadata leaves the cost at the default.
constexpr float kDefaultCallCost = 5;

/// Describes functions accepting lambdas, functions with special treatment of
/// subfields, and where a function's result values come from.
struct FunctionMetadata {
  bool processSubfields() const {
    return subfieldArg.has_value() || !fieldIndexForArg.empty() ||
        isArrayConstructor || isMapConstructor || valuePathToArgPath;
  }

  const LambdaInfo* lambdaInfo(int32_t index) const {
    for (const auto& lambda : lambdas) {
      if (lambda.ordinal == index) {
        return &lambda;
      }
    }
    return nullptr;
  }

  std::vector<LambdaInfo> lambdas;

  /// If accessing a subfield on the result means that the same subfield is
  /// required in an argument, this is the ordinal of the argument. This is 1
  /// for transform_values, which means that transform_values(map, <lambda>)[1]
  /// implies that key 1 is accessed in 'map'.
  std::optional<int32_t> subfieldArg;

  /// If true, then access of subscript 'i' in result means that argument 'i' is
  /// accessed.
  bool isArrayConstructor{false};

  /// If key 'k' in result is accessed, then the argument that corresponds to
  /// this key is accessed.
  bool isMapConstructor{false};

  /// If ordinal fieldIndexForArg_[i] is accessed, then argument argOrdinal_[i]
  /// is accessed.
  std::vector<int32_t> fieldIndexForArg;

  /// Ordinal of argument that produces the result subfield in the corresponding
  /// element of 'fieldIndexForArg_'.
  std::vector<int32_t> argOrdinal;

  using ValuePathToArgPath =
      std::function<std::pair<std::vector<Step>, int32_t>(
          std::span<const Step>,
          const logical_plan::CallExpr& call)>;

  /// Translates a path over the function result to a path over an argument.
  ValuePathToArgPath valuePathToArgPath;

  /// Static fixed cost for processing one row.
  float cost{kDefaultCallCost};

  /// True if the aggregate's intermediate result for a group has a bounded
  /// size, as sum's and count's do. False if it grows with the group's rows,
  /// as array_agg's does, keeping every input row. A partial aggregation of
  /// such an aggregate shrinks nothing however few groups there are.
  bool partialAggregationReduces{true};

  /// Translates a set of paths into path, expression pairs if the complex type
  /// returning function is decomposable into per-path subexpressions. Suppose
  /// the function applies array sort to all arrays in a map. suppose it is used
  /// in [k1][0] and [k2][1]. This could return [k1] = array_sort(arg[k1]) and
  /// k2 = array_sort(arg[k2]. 'arg'  comes from 'call'.
  std::function<folly::F14FastMap<PathCP, logical_plan::ExprPtr>(
      const logical_plan::CallExpr* call,
      std::vector<PathCP>& paths)>
      explode;

  /// Relates a subfield of the result to a subfield of an argument: each
  /// non-null value of the result's subfield is one of the values of the
  /// argument's subfield. For an aggregate, the argument's values are taken
  /// across the group's rows. A subfield is a number: 0 is the value itself;
  /// for an array, 1 is its elements; for a map, 1 is its keys and 2 its
  /// values; for a row, i + 1 is field i. Several entries for the same subfield
  /// of the result draw it from the union of their arguments' subfields: each
  /// non-null value is one of the values of one of them.
  ///
  /// For example, map_values(m) returns an array whose elements are some of
  /// m's values: DrawnFrom::resultElement().drawnFromMapValue(0).
  struct DrawnFrom {
    static DrawnFrom resultValue() {
      return {.resultSubfield = 0};
    }

    static DrawnFrom resultElement() {
      return {.resultSubfield = 1};
    }

    static DrawnFrom resultMapKey() {
      return {.resultSubfield = 1};
    }

    static DrawnFrom resultMapValue() {
      return {.resultSubfield = 2};
    }

    DrawnFrom drawnFromValue(uint32_t arg) const {
      return {resultSubfield, arg, 0};
    }

    DrawnFrom drawnFromElement(uint32_t arg) const {
      return {resultSubfield, arg, 1};
    }

    DrawnFrom drawnFromMapKey(uint32_t arg) const {
      return {resultSubfield, arg, 1};
    }

    DrawnFrom drawnFromMapValue(uint32_t arg) const {
      return {resultSubfield, arg, 2};
    }

    /// Returns 'this' drawn from the value of each of 'numArgs' arguments,
    /// for a function that returns one of its arguments' values, as least(a,
    /// b) does, or collects them into an array.
    std::vector<DrawnFrom> fromEachArgument(size_t numArgs) const;

    uint32_t resultSubfield{0};
    uint32_t arg{0};
    uint32_t argSubfield{0};
  };

  using DrawnFromFunction =
      std::function<std::vector<DrawnFrom>(std::span<const TypeCP> argTypes)>;

  /// Returns where the result's values come from for a call with 'argTypes'.
  /// Unset when nothing is known.
  DrawnFromFunction drawnFrom;

  /// Returns a 'drawnFrom' that draws 'result' from the value of every
  /// argument (see DrawnFrom::fromEachArgument).
  static DrawnFromFunction drawnFromEachArgument(DrawnFrom result);

  /// Returns a 'drawnFrom' for a function whose result is an element of the
  /// array, or a value of the map, that is its first argument.
  static DrawnFromFunction drawnFromElementOrMapValue();

  /// Describes a function over maps as a relational operator over each map's
  /// entries, read as a table of (key, value) rows. A query that reads some
  /// keys of the result then reads only the keys they come from in the input
  /// maps (see axiom/optimizer/docs/MapsAndArraysAsTables.md).
  ///
  /// For example, map_filter(m, (k, v) -> k IN (1, 2)) is
  ///
  ///   {
  ///     .kind = Kind::kFilter,
  ///     .filterArg = 1,
  ///   }
  ///
  /// The function's maps are its MAP-typed arguments other than 'filterArg'.
  /// Their number depends on the kind, and 'mapArgs' checks it:
  ///  - kFilter, kProject: one map.
  ///  - kUnion: one or more maps; map_concat takes any number, map_append
  ///    one map and two arrays.
  ///  - kJoin: two or more maps; map_zip_with takes two.
  ///
  /// Invariants:
  ///  - Only a kFilter sets 'filterArg'.
  ///  - A kFilter without a lambda at 'filterArg' tests only keys, values
  ///    that have no parts, such as numbers, or whether a value is null.
  struct MapOperator {
    /// Returns a kFilter whose keys no argument bounds.
    static MapOperator filter() {
      return {.kind = Kind::kFilter};
    }

    /// Returns a kFilter that keeps the keys its argument at 'filterArg'
    /// names.
    static MapOperator filter(int32_t filterArg) {
      return {.kind = Kind::kFilter, .filterArg = filterArg};
    }

    static MapOperator project() {
      return {.kind = Kind::kProject};
    }

    static MapOperator unite() {
      return {.kind = Kind::kUnion};
    }

    static MapOperator join() {
      return {.kind = Kind::kJoin};
    }

    enum class Kind {
      /// Keeps the entries of its one map that meet a condition on the key,
      /// the value or both: a filter over the map's rows. Returns the entries
      /// kept, unchanged, or a value computed from all of them, such as
      /// whether any remain.
      ///
      /// Examples:
      ///   map_filter(m, (k, v) -> v > 0)
      ///   map_subset(m, ARRAY[1, 2])
      ///   map_remove_null_values(m)
      ///   map_key_exists(m, 1)
      kFilter,

      /// Computes a new value for each entry of its one map, keeping the key: a
      /// projection that rewrites the value column.
      ///
      /// Examples:
      ///   transform_values(m, (k, v) -> v * 2)
      ///   map_trim_values(m, 3)
      kProject,

      /// Combines the entries of its maps, and entries built from its other
      /// arguments, into one map: a union of the maps' rows.
      ///
      /// Examples:
      ///   map_concat(m1, m2)
      ///   map_append(m, ARRAY[1], ARRAY[10])
      kUnion,

      /// Pairs the entries of its maps by key, and computes one value for each
      /// key from the values paired: a full outer join on the key.
      ///
      /// Example:
      ///   map_zip_with(m1, m2, (k, v1, v2) -> v1 + v2)
      kJoin,
    };

    AXIOM_DECLARE_EMBEDDED_ENUM_NAME(Kind);

    /// The operator the function is.
    Kind kind;

    /// Returns the ordinals of the map arguments in a call with 'argTypes'.
    /// Throws if their number does not suit the kind. A Call checks this when
    /// it is built.
    std::vector<int32_t> mapArgs(
        std::string_view functionName,
        std::span<const TypeCP> argTypes) const;

    /// Ordinal of the argument that bounds the keys a kFilter keeps. The
    /// argument is one of:
    ///  - A lambda whose predicate on its key parameter accepts the keys. In
    ///    map_filter(m, (k, v) -> k = 1 OR k IN (2, 3)), it accepts keys 1, 2
    ///    and 3; in map_filter(m, (k, v) -> k > 1), keys greater than 1.
    ///  - A constant of the map's key type: the key, as in
    ///    map_key_exists(m, 1).
    ///  - Any other constant: an array of keys, as in
    ///    map_subset(m, ARRAY[1, 2]).
    ///
    /// Unset when the function's arguments do not bound the keys, as for
    /// map_remove_null_values(m).
    std::optional<int32_t> filterArg;
  };

  /// Set for a function that reads from its maps only the keys its result
  /// needs.
  std::optional<MapOperator> mapOperator;
};

using FunctionMetadataCP = const FunctionMetadata*;

/// Names of aggregate functions used for computing column statistics during
/// table writes. Registered by the dialect (e.g., Presto) to map semantic
/// slots to concrete Velox function names. The optimizer also reads 'min' and
/// 'max' to recognize those aggregates; see FunctionRegistry::min() and max().
///
/// All functions take a single argument. 'count' is not included here since
/// it has its own slot via registerCount().
struct StatsAggregates {
  /// min(x) -> same type as x. Applicable to orderable types (numeric, date,
  /// timestamp). Not used for boolean, varchar, varbinary, array, map, or row.
  std::string min;

  /// max(x) -> same type as x. Applicable to orderable types (numeric, date,
  /// timestamp). Not used for boolean, varchar, varbinary, array, map, or row.
  std::string max;

  /// count_if(boolean) -> bigint. Counts the number of TRUE values. Used only
  /// for boolean columns.
  std::string countIf;

  /// approx_distinct(x) -> bigint. Estimates the number of distinct values
  /// using HyperLogLog. Applicable to all comparable types (numeric, date,
  /// timestamp, varchar, varbinary). Not used for array, map, or row.
  std::string approxDistinct;

  /// Takes x of any type and returns bigint: the total size in bytes of the
  /// non-null values of x, including nested children; null when all values
  /// are null. Used for variable-width types to estimate the average size of
  /// a column's values, so an approximate size is acceptable.
  std::string sumDataSize;

  /// vector_count(VECTOR_INDEX) -> bigint: the number of embeddings in the
  /// vector indexes. Used for VECTOR_INDEX columns, in place of min, max and
  /// approx_distinct.
  std::string vectorCount;
};

/// Function semantics the optimizer plans with. An application creates one,
/// populates it with its dialect's functions, and passes it to
/// OptimizerSession and QueryGraphContext.
///
/// Example:
///   auto registry = std::make_shared<FunctionRegistry>();
///   registry->registerEquality("eq");
///   auto session = std::make_shared<OptimizerSession>(
///       context, registry, statsWriter, properties, options);
class FunctionRegistry {
 public:
  FunctionRegistry() = default;
  FunctionRegistry(FunctionRegistry&&) = delete;
  FunctionRegistry(const FunctionRegistry&) = delete;

  /// Callback that returns the result of an aggregate function over empty
  /// input. Only used for "counting-like" aggregates that return non-NULL
  /// values for empty input (e.g., count returns 0).
  /// @param name The aggregate function name.
  /// @param argTypes The argument types of the aggregate function.
  /// @return The result as a Variant (must be non-null).
  using AggregateEmptyResultResolver = std::function<
      velox::Variant(std::string_view name, std::span<const TypeCP> argTypes)>;

  /// @return metadata for function 'name' or nullptr if 'name' is not
  /// registered.
  FunctionMetadataCP metadata(std::string_view name) const;

  const std::string& equality() const {
    return equality_;
  }

  const std::string& negation() const {
    return negation_;
  }

  const std::optional<std::string>& elementAt() const {
    return elementAt_;
  }

  const std::optional<std::string>& subscript() const {
    return subscript_;
  }

  const std::optional<std::string>& cardinality() const {
    return cardinality_;
  }

  /// @return a mapping of reversible functions.
  const folly::F14FastMap<std::string, std::string>& reversibleFunctions()
      const {
    return reversibleFunctions_;
  }

  /// Registers function 'name' with specified 'metadata' if 'name' is not
  /// already registered.
  /// @return true if registered 'name' successfully, false otherwise.
  bool registerFunction(
      std::string_view name,
      std::unique_ptr<FunctionMetadata> metadata);

  /// Registers function 'name' that has semantics of Presto's 'eq'.
  void registerEquality(std::string_view name);

  /// Registers function 'name' that has semantics of Presto's 'not'.
  void registerNegation(std::string_view name);

  /// Registers function 'name' that has semantics of Presto's 'element_at'.
  /// When applied to an array, returns element of the array at the specified
  /// zero-based index. When applies to a map, returns value correspondig to the
  /// specified key. Returns null if array index is out of bounds or map key is
  /// not found.
  /// @return true if successfully registered, false if a different 'element_at'
  /// function is already registered.
  bool registerElementAt(std::string_view name);

  /// Registers function 'name' that has semantics of Presto's 'subfield'.
  /// Similar to 'element_at', but throws if array index is out of bounds or map
  /// key is missing.
  /// @return true if successfully registered, false if a different 'subfield'
  /// function is already registered.
  bool registerSubscript(std::string_view name);

  /// Registers function 'name' that returns the number of entries in an array
  /// or map as a BIGINT.
  /// @return true if successfully registered, false if a different
  /// 'cardinality' function is already registered.
  bool registerCardinality(std::string_view name);

  /// Registers function 'name' that has semantics of Presto's 'arbitrary'
  /// aggregate function, i.e. returns an arbitrary value from the group.
  /// @return true if successfully registered, false if a different
  /// 'arbitrary' function is already registered.
  bool registerArbitrary(std::string_view name);

  /// Returns the name of the 'arbitrary' aggregate function.
  const std::optional<std::string>& arbitrary() const {
    return arbitrary_;
  }

  /// Registers function 'name' that has semantics of Presto's 'count'
  /// aggregate function, i.e. counts the number of rows in a group.
  /// @return true if successfully registered, false if a different
  /// 'count' function is already registered.
  bool registerCount(std::string_view name);

  /// Returns the name of the 'count' aggregate function.
  const std::optional<std::string>& count() const {
    return count_;
  }

  /// Registers function 'name' that has semantics of Presto's 'bool_or'
  /// aggregate function, i.e. returns true if any input is true, false
  /// if all inputs are false, and NULL only if there are no rows or
  /// all inputs are NULL.
  /// @return true if successfully registered, false if a different
  /// 'bool_or' function is already registered.
  bool registerBoolOr(std::string_view name);

  /// Returns the name of the 'bool_or' aggregate function.
  const std::optional<std::string>& boolOr() const {
    return boolOr_;
  }

  /// Registers aggregate function names used for computing column statistics
  /// during table writes. 'count' is omitted since it has its own slot.
  /// @return true if successfully registered, false if stats aggregates are
  /// already registered with different names.
  bool registerStatsAggregates(StatsAggregates aggregates);

  /// Returns the stats aggregate function names, if registered.
  const std::optional<StatsAggregates>& statsAggregates() const {
    return statsAggregates_;
  }

  /// Returns the name of the 'min' aggregate function, if registered through
  /// registerStatsAggregates.
  std::optional<std::string_view> min() const {
    if (!statsAggregates_.has_value()) {
      return std::nullopt;
    }
    return statsAggregates_->min;
  }

  /// Returns the name of the 'max' aggregate function, if registered through
  /// registerStatsAggregates.
  std::optional<std::string_view> max() const {
    if (!statsAggregates_.has_value()) {
      return std::nullopt;
    }
    return statsAggregates_->max;
  }

  /// Records the prefix of the internal functions: those the optimizer adds to
  /// plans for its own computation, such as the hop count of a graph walk. The
  /// process registers them with Velox through
  /// velox::functions::axiom::registerFunctions(prefix). Rewrites that need
  /// them fail without the prefix.
  /// @return true if successfully registered, false if a different prefix is
  /// already registered.
  bool registerInternalPrefix(std::string_view prefix);

  /// Returns the prefix of the internal functions.
  const std::optional<std::string>& internalPrefix() const {
    return internalPrefix_;
  }

  /// Registers function 'name' that has semantics of Presto's 'lt',
  /// i.e. returns true if left argument is less than right.
  /// @return true if successfully registered, false if a different
  /// 'lessThan' function is already registered.
  bool registerLessThan(std::string_view name);

  /// Returns the name of the 'lessThan' function.
  const std::optional<std::string>& lessThan() const {
    return lessThan_;
  }

  /// Registers function 'name' that has semantics of Presto's 'lte',
  /// i.e. returns true if left argument is less than or equal to right.
  /// @return true if successfully registered, false if a different
  /// 'lessThanOrEqual' function is already registered.
  bool registerLessThanOrEqual(std::string_view name);

  /// Returns the name of the 'lessThanOrEqual' function.
  const std::optional<std::string>& lessThanOrEqual() const {
    return lessThanOrEqual_;
  }

  /// Registers function 'name' that has semantics of Presto's 'gt',
  /// i.e. returns true if left argument is greater than right.
  /// @return true if successfully registered, false if a different
  /// 'greaterThan' function is already registered.
  bool registerGreaterThan(std::string_view name);

  /// Returns the name of the 'greaterThan' function.
  const std::optional<std::string>& greaterThan() const {
    return greaterThan_;
  }

  /// Registers function 'name' that has semantics of Presto's 'gte',
  /// i.e. returns true if left argument is greater than or equal to right.
  /// @return true if successfully registered, false if a different
  /// 'greaterThanOrEqual' function is already registered.
  bool registerGreaterThanOrEqual(std::string_view name);

  /// Returns the name of the 'greaterThanOrEqual' function.
  const std::optional<std::string>& greaterThanOrEqual() const {
    return greaterThanOrEqual_;
  }

  /// Registers function 'name' that has semantics of Presto's 'is_null',
  /// i.e. returns true if the argument is null.
  /// @return true if successfully registered, false if a different
  /// 'isNull' function is already registered.
  bool registerIsNull(std::string_view name);

  /// Returns the name of the 'isNull' function.
  const std::optional<std::string>& isNull() const {
    return isNull_;
  }

  /// Registers function 'name' that returns whether its two arguments differ,
  /// comparing NULL as a value: NULL differs from every non-NULL value and not
  /// from NULL. Never returns NULL.
  /// @return true if successfully registered, false if a different
  /// 'distinctFrom' function is already registered.
  bool registerDistinctFrom(std::string_view name);

  /// Returns the name of the 'distinctFrom' function.
  const std::optional<std::string>& distinctFrom() const {
    return distinctFrom_;
  }

  /// Registers function 'name' that has semantics of Presto's 'between', i.e.
  /// returns true if the first argument is within the inclusive range bounded
  /// by the second and third arguments.
  /// @return true if successfully registered, false if a different
  /// 'between' function is already registered.
  bool registerBetween(std::string_view name);

  /// Returns the name of the 'between' function.
  const std::optional<std::string>& between() const {
    return between_;
  }

  /// Registers function 'name' that has semantics of Presto's 'like', i.e.
  /// matches its first argument against a SQL LIKE pattern.
  /// @return true if successfully registered, false if a different
  /// 'like' function is already registered.
  bool registerLike(std::string_view name);

  /// Returns the name of the 'like' function.
  const std::optional<std::string>& like() const {
    return like_;
  }

  /// Registers function 'name' that has semantics of Presto's 'rand', i.e.
  /// returns a pseudo-random double in [0, 1). Used to implement BERNOULLI
  /// sampling as a filter.
  /// @return true if successfully registered, false if a different 'random'
  /// function is already registered.
  bool registerRandom(std::string_view name);

  /// Returns the name of the 'random' function.
  const std::optional<std::string>& random() const {
    return random_;
  }

  /// Registers function 'name' that has semantics of Presto's 'fail', i.e.
  /// fails the query with its message whenever it is evaluated.
  /// @return true if successfully registered, false if a different 'fail'
  /// function is already registered.
  bool registerFail(std::string_view name);

  /// Returns the name of the 'fail' function.
  const std::optional<std::string>& fail() const {
    return fail_;
  }

  /// The result of a ScalarRewrite. Neither field set means the rewrite does
  /// not apply; at most one is set.
  struct ScalarRewriteResult {
    /// An expression equivalent to the call: where the call returns a value, it
    /// returns the same value; where the call fails, it may fail or return a
    /// value.
    ExprCP expr{nullptr};

    /// Set when the call fails on every row it is evaluated on. The optimizer
    /// replaces the call with the dialect's 'fail' carrying this message, or
    /// keeps the call if the dialect registers no 'fail'.
    std::optional<std::string> error;
  };

  /// Rewrites a call into an equivalent expression or a failure. The call is
  /// type-checked against the function's signature and its arguments are
  /// already simplified, so a rewrite does not check argument counts or types.
  /// Returns an empty result, before building any expression, when the rewrite
  /// does not apply. An expression it returns must have fewer nodes than the
  /// call, so that simplifying it again terminates. The optimizer checks that
  /// the expression has the call's type and is not the call itself.
  using ScalarRewrite = std::function<
      ScalarRewriteResult(const Call& call, ExprFactory& factory)>;

  /// Registers 'rewrite' for calls to function 'name'. A function may have
  /// several; the optimizer applies the first that returns a result.
  void registerRewrite(std::string_view name, ScalarRewrite rewrite);

  /// Returns the rewrites registered for function 'name', in registration
  /// order. Empty if it has none.
  std::span<const ScalarRewrite> rewrites(std::string_view name) const;

  /// An aggregate that computes the results of several other aggregates.
  /// For example, approx_percentile(x, ARRAY[0.5, 0.9]) computes the results
  /// of approx_percentile(x, 0.5) and approx_percentile(x, 0.9): with column c
  /// holding its result, they are element_at(c, 1) and element_at(c, 2).
  struct CombinedAggregate {
    /// The aggregate that computes the others' results.
    AggregateCP aggregate{nullptr};

    /// Positions, in the aggregates passed to the combiner, of the aggregates
    /// 'aggregate' replaces.
    std::vector<size_t> replaced;

    /// Given the column that holds the result of 'aggregate', returns the
    /// result of each aggregate in 'replaced', in the same order, as an
    /// expression over that column.
    std::function<ExprVector(ColumnCP column)> results;
  };

  /// Combines aggregates that one aggregate can compute together. For example,
  /// approx_percentile(x, 0.5) and approx_percentile(x, 0.9) become
  /// approx_percentile(x, ARRAY[0.5, 0.9]), with results element 1 and element
  /// 2 of its result.
  ///
  /// Receives two or more aggregates of one function from one Aggregation,
  /// with their arguments, FILTER conditions and order keys already simplified.
  /// Returns the combined aggregates it finds, possibly none; aggregates no
  /// combined aggregate replaces stay as they are. Each combined aggregate:
  /// - replaces two or more of the aggregates;
  /// - shares no replaced aggregate with another combined aggregate;
  /// - gives each replaced aggregate a result of the same type and the same
  ///   value for every group, including groups with no rows or none that pass
  ///   the FILTER.
  ///
  /// The optimizer checks the first two and the type.
  using AggregateCombiner = std::function<std::vector<CombinedAggregate>(
      std::span<const AggregateCP> aggregates,
      ExprFactory& factory)>;

  /// Registers 'combiner' for aggregate function 'name'.
  /// @return true if successfully registered, false if 'name' already has a
  /// combiner.
  bool registerAggregateCombiner(
      std::string_view name,
      AggregateCombiner combiner);

  /// Returns the combiner registered for aggregate function 'name', or nullptr.
  const AggregateCombiner* aggregateCombiner(std::string_view name) const;

  /// Registers function 'name' that has semantics of 'row_number' window
  /// function, i.e. assigns sequential numbers to rows within a partition.
  /// @return true if successfully registered, false if a different
  /// 'rowNumber' function is already registered.
  bool registerRowNumber(std::string_view name);

  /// Returns the name of the 'row_number' window function.
  const std::optional<std::string>& rowNumber() const {
    return rowNumber_;
  }

  /// Registers function 'name' that has semantics of 'rank' window function,
  /// i.e. assigns rank with gaps for ties within a partition.
  /// @return true if successfully registered, false if a different
  /// 'rank' function is already registered.
  bool registerRank(std::string_view name);

  /// Returns the name of the 'rank' window function.
  const std::optional<std::string>& rank() const {
    return rank_;
  }

  /// Registers function 'name' that has semantics of 'dense_rank' window
  /// function, i.e. assigns rank without gaps for ties within a partition.
  /// @return true if successfully registered, false if a different
  /// 'denseRank' function is already registered.
  bool registerDenseRank(std::string_view name);

  /// Returns the name of the 'dense_rank' window function.
  const std::optional<std::string>& denseRank() const {
    return denseRank_;
  }

  /// Registers a function that takes 2 arguments whose order can be changed
  /// without affecting the results, i.e. f(x, y) == f(y, x). For example,
  /// plus, multiple, eq.
  /// @return true if registered 'name' successfully, false if function is
  /// already registered.
  bool registerReversibleFunction(std::string_view name);

  /// Registers a pair of functions that take 2 arguments such that name(x, y)
  /// == reverseName(y, x) for any x and y. For example, {lt, gt}, {lte, gte}.
  /// @return true if registered 'name' successfully, false if 'name' is
  /// already registered.s
  bool registerReversibleFunction(
      std::string_view name,
      std::string_view reverseName);

  /// Returns the process-wide registry, for applications that do not create
  /// their own yet. New code creates a registry and passes it to
  /// OptimizerSession and QueryGraphContext.
  [[deprecated(
      "Create a FunctionRegistry and pass it to OptimizerSession and QueryGraphContext.")]]
  static const std::shared_ptr<FunctionRegistry>& deprecatedGlobal();

  /// Registers a callback that provides results for aggregate functions over
  /// empty input. The callback is invoked for functions in 'names'.
  ///
  /// IMPORTANT: This method should only be used for "counting-like" aggregates
  /// that satisfy the following properties:
  /// - Return a non-NULL value for empty input (e.g., count returns 0)
  /// - NEVER return NULL for non-empty input
  ///
  /// Examples: count, count_if, approx_distinct
  ///
  /// This property is relied upon by the optimizer when decorrelating scalar
  /// subqueries. The optimizer wraps such aggregates with COALESCE to replace
  /// NULL (from LEFT JOIN with no matches) with the empty-input result. If an
  /// aggregate could return NULL for non-empty input, COALESCE would
  /// incorrectly replace that NULL.
  ///
  /// NOTE: It is not necessary to include 'count' in 'names' if registerCount()
  /// was called. The 'count' function is handled automatically.
  /// @param names List of aggregate function names handled by this callback.
  /// @param resolver Callback that returns the result for empty input.
  /// @return true if registered successfully, false if any function is already
  ///   registered.
  bool registerAggregateEmptyResultResolver(
      const std::vector<std::string>& names,
      AggregateEmptyResultResolver resolver);

  /// Returns the result of an aggregate function over empty input. Returns 0
  /// as BIGINT for the 'count' registered via registerCount(); otherwise uses
  /// a resolver registered via registerAggregateEmptyResultResolver().
  /// @param name The aggregate function name.
  /// @param argTypes The argument types of the aggregate function.
  /// @return Non-null Variant with the result for empty input, or null Variant
  ///   if no resolver is registered for this aggregate.
  velox::Variant aggregateResultForEmptyInput(
      std::string_view name,
      std::span<const TypeCP> argTypes) const;

 private:
  folly::F14FastMap<std::string, std::unique_ptr<FunctionMetadata>> metadata_;
  folly::F14FastMap<std::string, std::vector<ScalarRewrite>> rewrites_;

  folly::F14FastMap<std::string, AggregateCombiner> aggregateCombiners_;

  // Scalar functions.
  std::string equality_{"eq"};
  std::string negation_{"not"};
  std::optional<std::string> elementAt_;
  std::optional<std::string> subscript_;
  std::optional<std::string> cardinality_;
  std::optional<std::string> internalPrefix_;
  std::optional<std::string> lessThan_;
  std::optional<std::string> lessThanOrEqual_;
  std::optional<std::string> greaterThan_;
  std::optional<std::string> greaterThanOrEqual_;
  std::optional<std::string> isNull_;
  std::optional<std::string> distinctFrom_;
  std::optional<std::string> between_;
  std::optional<std::string> like_;
  std::optional<std::string> random_;
  std::optional<std::string> fail_;

  // Aggregate functions.
  std::optional<std::string> arbitrary_;
  std::optional<std::string> count_;
  std::optional<std::string> boolOr_;
  // Aggregate function names for computing column statistics during writes.
  std::optional<StatsAggregates> statsAggregates_;

  // Window functions.
  std::optional<std::string> rowNumber_;
  std::optional<std::string> rank_;
  std::optional<std::string> denseRank_;

  folly::F14FastMap<std::string, std::string> reversibleFunctions_;
  folly::F14FastMap<std::string, AggregateEmptyResultResolver>
      aggregateEmptyResultResolvers_;
};

/// Returns metadata for 'name' from the active QueryGraphContext's function
/// registry.
FunctionMetadataCP functionMetadata(std::string_view name);

/// Returns FunctionSet bits for a scalar function or special form. If
/// 'specialForm' is true, the function is treated as a special form (e.g.
/// COALESCE, IF, SWITCH).
FunctionSet functionBits(Name name, bool specialForm);

/// True if 'name' is a remote inference function. Unlike 'functionBits', this
/// accepts a name that is not a registered function.
bool isInferenceFunction(Name name);

} // namespace facebook::axiom::optimizer

AXIOM_EMBEDDED_ENUM_FORMATTER(
    facebook::axiom::optimizer::FunctionMetadata::MapOperator,
    Kind);
