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

#include "axiom/optimizer/Builder.h"

namespace facebook::axiom::optimizer {

/// Constructors for the recurring `Call` expression shapes that
/// translate, decorrelate, and downstream rewrites need. Holds a
/// `Builder&` so hash-cons construction goes through the right cache;
/// construct one per logical "rewrite context" (typically once per
/// pass / per `Translator`).
///
/// Column synthesis lives on the `Column` class itself
/// (`Column::create(prefix, value)`) since `Column` is arena-allocated,
/// not hash-consed via `Builder`.
///
/// New combinators belong here, not as free functions scattered across
/// caller files. Each method enforces the shared invariants (correct
/// `FunctionSet` propagation via `Call::unionArgFunctions`, function
/// names sourced from `FunctionRegistry`, cardinality conventions for
/// boolean results) so call sites can't get them wrong.
///
/// Combinators do not null-handle their operands; callers that pass
/// optional predicates should null-check before delegating. Methods
/// that source their function name from `FunctionRegistry` throw
/// `VELOX_USER_CHECK` if the active dialect did not register that
/// function.
class ExprFactory {
 public:
  explicit ExprFactory(Builder& builder) : builder_(builder) {}

  /// Flattens an AND tree into conjuncts. `expr` may be an AND call
  /// (nested arbitrarily) or any other expression (appended as a
  /// single conjunct).
  static ExprVector flattenAnd(ExprCP expr);
  static void flattenAnd(ExprCP expr, ExprVector& conjuncts);

  /// Flattens an OR tree into disjuncts. `expr` may be an OR call
  /// (nested arbitrarily) or any other expression (appended as a
  /// single disjunct).
  static ExprVector flattenOr(ExprCP expr);
  static void flattenOr(ExprCP expr, ExprVector& disjuncts);

  /// Builds `lhs AND rhs`, or returns `lhs` when the two sides are the
  /// same deterministic expression.
  ExprCP makeAnd(ExprCP lhs, ExprCP rhs) const;

  /// Builds `lhs OR rhs`.
  ExprCP makeOr(ExprCP lhs, ExprCP rhs) const;

  /// Builds `not(arg)`. Preserves three-valued logic: `not(NULL)` is
  /// NULL. Used to turn a semi-project mark into the antijoin predicate.
  ExprCP makeNot(ExprCP arg) const;

  /// Builds `lhs = rhs`.
  ExprCP makeEq(ExprCP lhs, ExprCP rhs) const;

  /// Builds `lhs IS NOT DISTINCT FROM rhs`.
  ExprCP makeNotDistinctFrom(ExprCP lhs, ExprCP rhs) const;

  /// Returns the two sides of an equality, or nullopt for any other
  /// expression.
  static std::optional<std::pair<ExprCP, ExprCP>> equality(ExprCP expr);

  /// Returns the two sides of `NOT (a IS DISTINCT FROM b)`, or nullopt for any
  /// other expression.
  static std::optional<std::pair<ExprCP, ExprCP>> notDistinctFrom(ExprCP expr);

  /// Returns the non-literal and literal sides of a canonical equality, or
  /// nullopt for any other expression.
  static std::optional<std::pair<ExprCP, ExprCP>> literalEquality(ExprCP expr);

  /// Builds `lhs < rhs`.
  ExprCP makeLessThan(ExprCP lhs, ExprCP rhs) const;

  /// Builds `lhs + rhs` over BIGINTs. Fails on overflow.
  ExprCP makeBigintAdd(ExprCP lhs, ExprCP rhs) const;

  /// Builds 'array' with 'element' appended. A NULL element adds a NULL
  /// entry.
  ExprCP makeArrayAppend(ExprCP array, ExprCP element) const;

  /// Builds 'array' with 'element' prepended. A NULL element adds a NULL
  /// entry.
  ExprCP makeArrayPrepend(ExprCP element, ExprCP array) const;

  /// Builds true if an entry of 'array' equals 'element', comparing NULL as a
  /// value.
  ExprCP makeArrayContains(ExprCP array, ExprCP element) const;

  /// Builds true if an entry of 'lhs' equals an entry of 'rhs', comparing NULL
  /// as a value.
  ExprCP makeArraysOverlap(ExprCP lhs, ExprCP rhs) const;

  /// Builds `value IN (values...)` over constants, with 'values' of the type
  /// of 'value', in canonical form:
  /// - Duplicate values are dropped.
  /// - A single distinct value builds `value = <value>`.
  /// - Otherwise '__in(value, <ARRAY literal>)'; see Call::constantInList.
  /// 'values' must not be empty.
  ExprCP makeIn(ExprCP value, std::vector<velox::Variant> values) const;

  /// Builds a literal of 'type'.
  ExprCP makeLiteral(velox::Variant value, TypeCP type) const;

  /// Builds a NULL literal of 'type'.
  ExprCP makeNull(TypeCP type) const;

  /// Builds a call named `name` over `arguments` that returns `value`, seeding
  /// the `FunctionSet` from the function's own bits (`specialForm` selects
  /// special-form vs registered-function lookup) and its arguments.
  ExprCP makeCall(
      Name name,
      Value value,
      ExprVector arguments,
      bool specialForm) const;

  /// Builds `lhs <= rhs`.
  ExprCP makeLessThanOrEqual(ExprCP lhs, ExprCP rhs) const;

  /// Builds `lhs > rhs`.
  ExprCP makeGreaterThan(ExprCP lhs, ExprCP rhs) const;

  /// Builds `lhs >= rhs`.
  ExprCP makeGreaterThanOrEqual(ExprCP lhs, ExprCP rhs) const;

  /// Builds `value BETWEEN lower AND upper`.
  ExprCP makeBetween(ExprCP value, ExprCP lower, ExprCP upper) const;

  /// Builds `cardinality(value)`.
  ExprCP makeCardinality(ExprCP value) const;

  /// Builds the `row_number()` window function call.
  ExprCP makeRowNumber() const;

  /// Builds the `rank()` window function call.
  ExprCP makeRank() const;

  /// Builds the `dense_rank()` window function call.
  ExprCP makeDenseRank() const;

  /// Builds the `count(*)` aggregate, whose result has 'value'.
  AggregateCP makeCountStar(const Value& value) const;

  /// Builds a ROW of type 'rowType' with one field per argument.
  ExprCP makeRowConstructor(ExprVector arguments, TypeCP rowType) const;

  /// Builds 'fields' as one value: the field itself when there is one, else a
  /// ROW of them with unnamed fields. Fields of equal types give values of
  /// equal types.
  ExprCP makeComposite(const ExprVector& fields) const;

  /// Returns the type of `makeComposite(fields)`.
  static TypeCP compositeType(const ExprVector& fields);

  /// Builds the BERNOULLI sampling predicate `rand() < fraction`, where
  /// 'fraction' is in [0, 1). The `rand()` call is non-deterministic, so it is
  /// re-evaluated per row.
  ExprCP makeSamplePredicate(double fraction) const;

  /// Builds `is_null(arg)`. Result is BOOLEAN and is never NULL —
  /// returns `true` when 'arg' is NULL and `false` otherwise.
  ExprCP makeIsNull(ExprCP arg) const;

  /// Builds `CAST(fail(message) AS type)`, an expression of 'type' that fails
  /// with 'message' when evaluated. 'message' must be VARCHAR. Requires the
  /// dialect to register a 'fail' function.
  ExprCP makeFail(ExprCP message, TypeCP type) const;

  /// Builds `coalesce(value, fallback)`. Both operands must be of the
  /// same type per Velox's COALESCE rules; the factory does not verify.
  ExprCP makeCoalesce(ExprCP value, ExprCP fallback) const;

  /// Builds `if(condition, thenExpr, elseExpr)`. `thenExpr` and
  /// `elseExpr` must be the same type per Velox's IF rules; the factory
  /// does not verify.
  ExprCP makeIf(ExprCP condition, ExprCP thenExpr, ExprCP elseExpr) const;

  /// Builds `switch(when[0].first, when[0].second, ..., elseExpr)`, reading
  /// the result of the first `when` whose condition holds. Every result and
  /// `elseExpr` must be the same type per Velox's SWITCH rules; the factory
  /// does not verify. `when` must be non-empty.
  ExprCP makeSwitch(
      const std::vector<std::pair<ExprCP, ExprCP>>& when,
      ExprCP elseExpr) const;

  /// Maps a subexpression to what it should be replaced by.
  using ExprSubstitution = folly::F14FastMap<ExprCP, ExprCP>;

  /// Returns `expr` with every subexpression that is a key of `mapping`
  /// replaced by the mapped value. Matching is by pointer identity, exact
  /// because expressions are hash-consed. A replaced subexpression is not
  /// descended into. A lambda's bound arguments are dropped from the mapping
  /// before its body is visited, since they shadow anything outside.
  ///
  /// A subexpression shared by several parents is rewritten once.
  ExprCP replace(ExprCP expr, const ExprSubstitution& mapping) const;

  /// Applies `replace` to each element of `exprs`, returning the rewritten
  /// vector in the same order. A subexpression shared by several elements is
  /// rewritten once.
  ExprVector replace(const ExprVector& exprs, const ExprSubstitution& mapping)
      const;

  /// Substitutes the i-th source `Column*` with the i-th `target`
  /// Expr in `expr`, returning a rewritten Expr. Handles
  /// Column/Literal/Call/Field/Lambda. Columns not in `sources` pass
  /// through unchanged. `Call`s with at least one substituted child
  /// are rebuilt through `Builder::makeCall` so hash-consing remains
  /// canonical; Field/Lambda are rebuilt through `make`
  /// (arena allocator, no dedup table). For Lambda, bound args are
  /// removed from the source mapping before recursing into the body
  /// — callers don't need to filter them out.
  ///
  /// `kAggregateExpr` substitution is not implemented (aggregates only
  /// live inside `Aggregation` nodes, not embedded in scalar expressions
  /// we substitute through); throws `VELOX_NYI` if encountered.
  ExprCP substitute(
      ExprCP expr,
      const ColumnVector& sources,
      const ExprVector& targets) const;

  /// Applies `substitute` to each element of `exprs`, returning the
  /// rewritten vector in the same order.
  ExprVector substitute(
      const ExprVector& exprs,
      const ColumnVector& sources,
      const ExprVector& targets) const;

  /// Returns `call` with its arguments replaced by 'args', preserving
  /// the name, value and conservative `FunctionSet`, including function kinds
  /// that are not registered as scalar functions. Goes through
  /// `Builder::makeCall` so hash-consing stays canonical.
  ExprCP rebuildCall(const Call* call, ExprVector args) const;

  /// Returns 'aggregate' with 'args', and the result and intermediate types
  /// Velox resolves for them, keeping every other field.
  AggregateCP rebuildAggregate(AggregateCP aggregate, ExprVector args) const;

  /// Returns `lambda` with its body replaced by `body`.
  ExprCP rebuildLambda(const Lambda* lambda, ExprCP body) const;

  /// Returns `field` with its base replaced by 'base', preserving whether
  /// the field is named or positional. `Field` is arena-allocated rather
  /// than hash-consed, so this goes through `make`.
  ExprCP rebuildField(const Field* field, ExprCP base) const;

  /// Left-folds a non-empty sequence of boolean predicates with
  /// `makeAnd`: `[p1, p2, p3]` → `AND(AND(p1, p2), p3)`. Single-element
  /// input returns the predicate unchanged. The empty case is a
  /// caller error (no neutral element is constructed).
  template <typename Range>
  ExprCP andAll(const Range& predicates) const {
    auto it = std::begin(predicates);
    auto end = std::end(predicates);
    VELOX_CHECK(it != end, "andAll requires a non-empty sequence");
    ExprCP result = *it++;
    for (; it != end; ++it) {
      result = makeAnd(result, *it);
    }
    return result;
  }

  /// Left-folds a non-empty sequence of boolean predicates with
  /// `makeOr`. Single-element input returns the predicate unchanged.
  /// The empty case is a caller error.
  template <typename Range>
  ExprCP orAll(const Range& predicates) const {
    auto it = std::begin(predicates);
    auto end = std::end(predicates);
    VELOX_CHECK(it != end, "orAll requires a non-empty sequence");
    ExprCP result = *it++;
    for (; it != end; ++it) {
      result = makeOr(result, *it);
    }
    return result;
  }

 private:
  // Builds a BOOLEAN-typed (cardinality 2) call; see makeCall.
  ExprCP makeBooleanCall(Name name, ExprVector arguments, bool specialForm)
      const;

  Builder& builder_;
};

} // namespace facebook::axiom::optimizer
