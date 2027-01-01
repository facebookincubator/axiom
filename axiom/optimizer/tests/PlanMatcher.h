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

#include <functional>
#include "axiom/optimizer/MultiFragmentPlan.h"
#include "velox/core/PlanNode.h"
#include "velox/parse/ExpressionsParser.h"
#include "velox/type/Filter.h"

namespace facebook::velox::core {

/// PlanMatcher is used to verify the structure and content of a Velox plan.
/// It supports both single-node plans (via match(PlanNodePtr)) and distributed
/// multi-fragment plans (via match(MultiFragmentPlan)).
///
/// For distributed plans, use shuffle() or shuffleMerge() to mark fragment
/// boundaries. These boundaries are verified against the actual plan structure
/// to ensure Exchange/MergeExchange nodes align with PartitionedOutput nodes.
///
/// Expression Syntax:
/// ------------------
/// String expressions (e.g., in filter(), project(), singleAggregation()) are
/// parsed as DuckDB SQL. Use DuckDB-compatible syntax for expressions.
/// See https://duckdb.org/docs/stable/sql/functions/overview for reference.
///
/// To match any subexpression, use the ExprMatcher wildcard written as
/// `"any"()` — double-quoted, since DuckDB rejects the bare identifier `any`.
///
/// Symbol Rewriting:
/// -----------------
/// PlanMatcher supports symbol (alias) capture and rewriting to allow
/// verification of expressions that reference columns from child nodes.
///
/// When a matcher specifies an expression with an alias (e.g., "count(*) as
/// c"), the alias is captured and mapped to the actual column name in the plan.
/// Subsequent matchers can then use the alias in their expressions, and it will
/// be rewritten to the actual column name before comparison.
///
/// Example:
///   .singleAggregation({}, {"count(*) as c"})  // Captures alias 'c'
///   .filter("not(eq(c, 0))")                   // 'c' is rewritten to actual
///                                              // column name (e.g.,
///                                              // "__count6")
///
/// Symbol rewriting is supported by: ProjectMatcher, AggregationMatcher,
/// FilterMatcher, JoinMatcher. The symbols are propagated from child matchers
/// to parent matchers during plan matching.
class PlanMatcher {
 public:
  virtual ~PlanMatcher() = default;

  // Context for distributed plan matching. Passed through the match() method
  // to provide fragment information needed by ShuffleBoundaryMatcher.
  struct DistributedMatchContext {
    const std::vector<Stage>* fragments;
    const Stage* currentFragment;
    const std::unordered_map<int32_t, int32_t>* fragmentIdToIndex;
    // The plan 'fragments' belong to, for what their scans need; null when
    // they are not a MultiFragmentPlan's.
    const axiom::optimizer::MultiFragmentPlan* plan;
  };

  struct MatchResult {
    const bool match;

    /// Mapping from an alias specified in the PlanMatcher to the actual symbol
    /// found in the plan.
    const std::unordered_map<std::string, std::string> symbols;

    static MatchResult success(
        std::unordered_map<std::string, std::string> symbols = {}) {
      return MatchResult{true, std::move(symbols)};
    }

    static MatchResult failure() {
      return MatchResult{false, {}};
    }
  };

  /// Matches the plan against this matcher.
  /// On mismatch, sets gtest failures with detailed diagnostics. The caller
  /// should not handle 'false' result in any way other than failing the test.
  bool match(const PlanNodePtr& plan) const {
    return match(plan, {}, nullptr).match;
  }

  /// Matches a distributed multi-fragment plan.
  /// On mismatch, sets gtest failures with detailed diagnostics. The caller
  /// should not handle 'false' result in any way other than failing the test.
  /// The matcher must contain shuffle() boundaries that correspond to
  /// fragment boundaries in the plan. Verifies:
  ///   - Plan structure matches within each fragment
  ///   - PartitionedOutput terminates producer fragments
  ///   - Exchange consumes from correct producer fragments
  ///   - Fragment topology matches shuffle boundary structure
  bool match(const axiom::optimizer::MultiFragmentPlan& plan) const;

  /// Matches the plan against this matcher with symbol rewriting support.
  /// On mismatch, sets gtest failures with detailed diagnostics.
  /// @param plan The plan node to match.
  /// @param symbols Mapping from aliases to actual column names for expression
  /// rewriting.
  /// @param context Optional context for distributed plan matching. When
  /// non-null, enables ShuffleBoundaryMatcher to verify Exchange nodes and
  /// match producer fragments.
  /// @return MatchResult with match status and updated symbol mappings.
  virtual MatchResult match(
      const PlanNodePtr& plan,
      const std::unordered_map<std::string, std::string>& symbols,
      const DistributedMatchContext* context) const = 0;

  /// Returns the number of shuffle boundaries in this matcher and all nested
  /// matchers. Override in subclasses that contain nested matchers.
  virtual int32_t shuffleBoundaryCount() const {
    return 0;
  }

  /// Binds aliases to the matched node's output columns by position. See
  /// PlanMatcherBuilder::aliases() for usage. nullopt entries are skipped.
  void setAliases(std::vector<std::optional<std::string>> aliases) {
    aliases_ = std::move(aliases);
  }

  /// Registers a callback invoked with the matched node on a successful match.
  void setOnMatch(std::function<void(const PlanNodePtr&)> onMatch) {
    onMatch_ = std::move(onMatch);
  }

 protected:
  explicit PlanMatcher(parse::ParseOptions options = {})
      : options_{std::move(options)} {}

  /// Parses `expr` as a DuckDB SQL expression using this matcher's parse
  /// options. Use instead of constructing a DuckSqlExpressionsParser directly
  /// so the matcher's options (e.g. integer-literal kind) are honored.
  ExprPtr parseExpr(std::string_view expr) const {
    return parse::DuckSqlExpressionsParser(options_).parseExpr(
        std::string(expr));
  }

  // Expects 'actual' to have as many entries as 'expected', each equal to the
  // matching entry of 'expected' parsed by `parseExpr` and with its columns
  // renamed by 'symbols'.
  void matchKeys(
      const std::vector<velox::core::FieldAccessTypedExprPtr>& actual,
      const std::vector<std::string>& expected,
      const std::unordered_map<std::string, std::string>& symbols) const;

  // Aliases bound to the matched node's output columns by position.
  // Applied on successful match by PlanMatcherImpl::match().
  std::vector<std::optional<std::string>> aliases_;

  // Invoked with the matched node on a successful match, if set.
  std::function<void(const PlanNodePtr&)> onMatch_;

  // Parse options for SQL expressions this matcher parses.
  const parse::ParseOptions options_;
};

/// Match details for a HashJoin node beyond join type. Each field is
/// optional: leave as nullopt to skip the check, set a value to assert it.
struct HashJoinDetails {
  /// When set, asserts plan.isNullAware() matches.
  std::optional<bool> nullAware;

  /// When set, asserts plan.isNullAsValue() matches: whether NULL keys match
  /// each other.
  std::optional<bool> nullAsValue;

  /// When set, asserts the join's equi-keys. Each entry is a single
  /// equality expression written as "<left> = <right>" (DuckDB SQL
  /// syntax). The LHS of each `=` matches `plan.leftKeys()[i]`; the
  /// RHS matches `plan.rightKeys()[i]`. Supports alias rewriting from
  /// child matchers.
  std::optional<std::vector<std::string>> keys;

  /// When set, asserts the join filter expression (e.g., "a = b AND c > 0").
  /// Empty string asserts no filter.
  std::optional<std::string> filter;

  /// When set, asserts output column names (order-insensitive, duplicates
  /// rejected).
  std::optional<std::vector<std::string>> outputColumnNames;
};

class PlanMatcherBuilder;

/// Describes the parts of a FixedPointNode to assert, for
/// `PlanMatcherBuilder::fixedPoint`. A part that is not named is not checked,
/// but naming the output state or any body plan also asserts how many the node
/// has, so a test notices one that appears later.
///
///   PlanMatcherBuilder().fixedPoint(
///       FixedPointMatch("counter")
///           .outputState(/*append=*/true, matchValues())
///           .plan(PlanMatcherBuilder()
///                     .stateSource("counter", /*delta=*/true)
///                     .aliases({"n"})
///                     .filter("n < 10")
///                     .project({"n + 1"}))
///           .convergeOnEmpty({.maxIterations = 1000}));
class FixedPointMatch {
 public:
  /// One expected VectorStateDeclaration.
  struct State {
    std::string name;
    bool append{false};
    std::shared_ptr<PlanMatcher> initialPlan;
  };

  /// 'outputStateEntry' is an alias for the state entry the fixed point emits,
  /// as a column alias is for a column: it binds to that entry's name in the
  /// plan, and stateSource() in the body plans resolves it.
  explicit FixedPointMatch(std::string outputStateEntry)
      : outputStateEntry_{std::move(outputStateEntry)} {}

  /// Matches the VectorStateDeclaration the fixed point outputs — the entry
  /// named at construction — with the given append mode, and its initial plan.
  /// Reads of the state in the body and convergence plans can name a state
  /// column by the alias 'initialPlan' gives the initial plan's column at the
  /// same position.
  FixedPointMatch& outputState(bool append, PlanMatcherBuilder initialPlan);

  /// Matches the next HashTableStateDeclaration, in declaration order, by its
  /// initial plan.
  FixedPointMatch& hashTableState(PlanMatcherBuilder initialPlan);

  /// Matches the next VectorStateDeclaration other than the output state, in
  /// declaration order, by its initial plan, and binds 'alias' to its name for
  /// stateSource() in the body plans. Reads of this state name its columns by
  /// their names in the plan.
  FixedPointMatch& vectorState(
      std::string alias,
      PlanMatcherBuilder initialPlan);

  /// Matches the body's stages, for a recursive CTE on one task the step,
  /// from the stage that writes the state. Each shuffle() or broadcast() in
  /// 'body' reads the stage its Exchange names, so a stage that reads several
  /// shuffles matches a join whose sides each end in one. 'body' must reach
  /// every stage, and a 'body' with no boundary matches a single stage. Call
  /// it once.
  FixedPointMatch& plan(PlanMatcherBuilder body);

  /// Assertions about convergence beyond how the loop decides to stop.
  struct Convergence {
    /// The fixed point's iteration bound, checked when set.
    std::optional<int32_t> maxIterations;
    /// Whether reaching the iteration bound before converging fails the query,
    /// or returns the current result. Unset means it fails.
    std::optional<bool> failAtBound;
  };

  /// Asserts the loop stops once an iteration produces no rows.
  FixedPointMatch& convergeOnEmpty(Convergence assertions = {});

  /// Matches the loop's convergence stages from the one that decides the
  /// verdict, as plan() matches the body's: each gather() in 'convergence'
  /// reads the rows of the stage every worker runs, for the verdict worker 0
  /// computes. Without one, the convergence runs on each task.
  FixedPointMatch& converge(
      PlanMatcherBuilder convergence,
      Convergence assertions = {});

  /// Matches the convergence of a loop whose state every worker holds: worker
  /// 0 runs 'convergence' over its own state, with no convergence plans
  /// before it, and shares the answer.
  FixedPointMatch& convergeOnWorkerZero(
      PlanMatcherBuilder convergence,
      Convergence assertions = {});

  /// Asserts that only worker 0 emits the output state.
  FixedPointMatch& outputOnWorkerZero();

  /// Asserts a partitioned loop stops once an iteration produces no rows on
  /// any worker: every worker counts the rows of its delta, and worker 0 adds
  /// up the counts.
  FixedPointMatch& convergeOnEmptyEverywhere(Convergence assertions = {});

  const std::string& outputStateEntry() const {
    return outputStateEntry_;
  }

  const std::vector<State>& states() const {
    return states_;
  }

  const std::vector<std::shared_ptr<PlanMatcher>>& hashTableStates() const {
    return hashTableStates_;
  }

  const std::vector<std::pair<std::string, std::shared_ptr<PlanMatcher>>>&
  vectorStates() const {
    return vectorStates_;
  }

  const std::shared_ptr<PlanMatcher>& body() const {
    return body_;
  }

  bool stopWhenDeltaEmpty() const {
    return stopWhenDeltaEmpty_;
  }

  const std::shared_ptr<PlanMatcher>& convergence() const {
    return convergence_;
  }

  bool stopWhenEmptyEverywhere() const {
    return stopWhenEmptyEverywhere_;
  }

  const std::shared_ptr<PlanMatcher>& workerZeroVerdict() const {
    return workerZeroVerdict_;
  }

  bool outputOnWorkerZero() const {
    return outputOnWorkerZero_;
  }

  const std::optional<int32_t>& maxIterations() const {
    return maxIterations_;
  }

  const std::optional<bool>& errorWhenMaxIterationReached() const {
    return errorWhenMaxIterationReached_;
  }

 private:
  std::string outputStateEntry_;
  std::vector<State> states_;
  std::vector<std::shared_ptr<PlanMatcher>> hashTableStates_;
  std::vector<std::pair<std::string, std::shared_ptr<PlanMatcher>>>
      vectorStates_;
  std::shared_ptr<PlanMatcher> body_;
  std::shared_ptr<PlanMatcher> convergence_;
  std::shared_ptr<PlanMatcher> workerZeroVerdict_;
  bool outputOnWorkerZero_{false};
  bool stopWhenDeltaEmpty_{false};
  bool stopWhenEmptyEverywhere_{false};
  std::optional<int32_t> maxIterations_;
  std::optional<bool> errorWhenMaxIterationReached_;
};

class PlanMatcherBuilder {
 public:
  /// Callback invoked with the matched node on a successful match.
  using OnMatchCallback = std::function<void(const PlanNodePtr&)>;

  /// Matches any TableScan node regardless of table name or output type.
  PlanMatcherBuilder& tableScan();

  /// Matches a TableScan node with the specified table name.
  /// @param tableName The expected table name.
  PlanMatcherBuilder& tableScan(std::string_view tableName);

  /// Matches a TableScan node with the specified table name and output type.
  /// @param tableName The name of the table.
  /// @param outputType The list of schema names and types of columns in the
  /// output of the scan node.
  PlanMatcherBuilder& tableScan(
      std::string_view tableName,
      const RowTypePtr& outputType);

  /// Matches a TableScan node with the specified table name and invokes
  /// 'onMatch' with it. Lets a test assert something the matchers do not
  /// cover — a column handle's required subfields, say — on one scan of a
  /// plan that has several.
  /// @param tableName The expected table name.
  /// @param onMatch Invoked with the matched scan node.
  PlanMatcherBuilder& tableScan(
      std::string_view tableName,
      OnMatchCallback onMatch);

  /// Matches a Hive TableScan node with the specified table name, subfield
  /// filters, and optional remaining filter.
  /// @param tableName The name of the table.
  /// @param subfieldFilters Filters pushed down into the scan as subfield
  /// filters.
  /// @param remainingFilter Optional filter expression that couldn't be pushed
  /// down into the scan.
  /// @param sampleRate When set, asserts the scan's sample rate equals
  /// this value (Hive's `rand() < k` encoding).
  /// @param onMatch Invoked with the matched scan node, for assertions the
  /// matchers do not cover.
  PlanMatcherBuilder& hiveScan(
      std::string_view tableName,
      common::SubfieldFilters subfieldFilters,
      std::string_view remainingFilter = "",
      std::optional<double> sampleRate = std::nullopt,
      OnMatchCallback onMatch = nullptr);

  /// Matches any Values node regardless of type. 'onMatch', if set, is invoked
  /// with the matched Values node.
  PlanMatcherBuilder& values(OnMatchCallback onMatch = nullptr);

  /// Matches a Values node with the specified output type. Only the number of
  /// columns and their types are asserted, not the column names. The names in
  /// 'outputType' are registered as aliases (by position) so downstream
  /// matchers can reference the columns by those names.
  /// @param outputType The expected output type of the Values node.
  PlanMatcherBuilder& values(const RowTypePtr& outputType);

  /// Matches a Values node whose rows equal 'expected' (order-insensitive).
  /// Only the number of columns and their types are asserted, not the column
  /// names. The names in 'expected's row type are registered as aliases (by
  /// position) so downstream matchers can reference the columns by those names.
  PlanMatcherBuilder& values(const std::vector<RowVectorPtr>& expected);

  /// Matches a StateSourceNode reading fixed-point state 'stateName', an
  /// alias the enclosing FixedPointMatch binds or the state's name. 'delta'
  /// selects which read: true is the rows the previous iteration produced,
  /// false the entry's full accumulation.
  PlanMatcherBuilder& stateSource(std::string_view stateName, bool delta);

  /// Same as above, also matching the state columns the read takes, in output
  /// order. Each of 'columns' names one, as "label", or as "label AS l" to
  /// give the output column alias 'l'. A state column is named by its name in
  /// the plan or by an alias the enclosing FixedPointMatch's initial-state
  /// matcher gives the column at its position.
  PlanMatcherBuilder& stateSource(
      std::string_view stateName,
      bool delta,
      const std::vector<std::string>& columns);

  /// Matches a StateHashJoinNode probing a fixed point's hash table state on
  /// the columns 'probeKeys'. Supports symbol rewriting from child matchers.
  PlanMatcherBuilder& stateHashJoin(const std::vector<std::string>& probeKeys);

  /// Matches any FixedPointNode.
  PlanMatcherBuilder& fixedPoint();

  /// Matches the FixedPointNode described by 'match'.
  PlanMatcherBuilder& fixedPoint(FixedPointMatch match);

  /// Matches any Filter node regardless of predicate.
  PlanMatcherBuilder& filter();

  /// Adds a Filter matcher (see filter()) only when 'condition' is true;
  /// otherwise a no-op.
  PlanMatcherBuilder& filterIf(bool condition) {
    return condition ? filter() : *this;
  }

  /// Matches a Filter node with the specified predicate expression.
  /// Supports symbol rewriting from child matchers.
  /// @param predicate The expected filter predicate (DuckDB SQL syntax).
  ///
  /// The predicate is parsed and compared to the plan's filter expression by
  /// structure, so it must match the optimizer's form, not just be logically
  /// equivalent. Gotchas:
  ///   - Conjunctions/disjunctions of three or more terms: the optimizer emits
  ///     a flat n-ary call, but 'a and b and c' parses as nested binary
  ///     'and(and(a, b), c)' and will not match. Use the function-call form
  ///     '"and"(a, b, c)' for a flat call.
  ///   - Numeric literal type: a literal is compared by both value and type
  ///     kind. A bare integer such as '24' is INTEGER and will not match a
  ///     constant the optimizer coerced to the column's type. Write '24.0' to
  ///     compare against a DOUBLE column.
  /// @param options Parse options for 'predicate'. Defaults parse integer
  /// literals as BIGINT; pass '{.parseIntegerAsBigint = false}' when the plan
  /// uses INTEGER literals.
  PlanMatcherBuilder& filter(
      std::string_view predicate,
      const parse::ParseOptions& options = {});

  PlanMatcherBuilder& filterIf(
      bool condition,
      std::string_view predicate,
      const parse::ParseOptions& options = {}) {
    return condition ? filter(predicate, options) : *this;
  }

  /// Matches any Project node regardless of expressions.
  PlanMatcherBuilder& project();

  /// Matches any Project node and invokes 'onMatch' with it.
  PlanMatcherBuilder& project(OnMatchCallback onMatch);

  /// Matches a Project node with no output columns.
  PlanMatcherBuilder& projectNone() {
    return project(std::vector<std::string>{});
  }

  /// Adds a Project matcher (see project()) only when 'condition' is true;
  /// otherwise a no-op.
  PlanMatcherBuilder& projectIf(bool condition) {
    return condition ? project() : *this;
  }

  /// Matches a Project node with the specified projection expressions.
  /// Expressions with aliases (e.g., "a + b as c") capture the alias for use
  /// in parent matchers via symbol rewriting.
  /// @param expressions The expected projection expressions (DuckDB SQL
  /// syntax).
  /// @param options Parse options for 'expressions'. Defaults parse integer
  /// literals as BIGINT; pass '{.parseIntegerAsBigint = false}' when the plan
  /// uses INTEGER literals (e.g. Presto array constructors) and the expression
  /// contains a complex constant where the scalar INTEGER/BIGINT tolerance does
  /// not apply.
  PlanMatcherBuilder& project(
      const std::vector<std::string>& expressions,
      const parse::ParseOptions& options = {});

  PlanMatcherBuilder& projectIf(
      bool condition,
      const std::vector<std::string>& expressions,
      const parse::ParseOptions& options = {}) {
    return condition ? project(expressions, options) : *this;
  }

  /// Matches any Unnest node regardless of expressions.
  PlanMatcherBuilder& unnest();

  /// Matches an Unnest node with the specified replicate and unnest
  /// expressions.
  /// @param replicateExprs Expressions that are replicated for each unnested
  /// row. Supports symbol rewriting from child matchers (see class
  /// documentation).
  /// @param unnestExprs Array/map expressions to unnest. Supports symbol
  /// rewriting from child matchers (see class documentation). An alias on an
  /// array, as in "a AS e", names its element for downstream matchers.
  /// @param ordinalityName Optional name for the ordinality column.
  PlanMatcherBuilder& unnest(
      const std::vector<std::string>& replicateExprs,
      const std::vector<std::string>& unnestExprs,
      const std::optional<std::string>& ordinalityName = std::nullopt);

  /// Matches an Aggregation node that performs DISTINCT (all input columns as
  /// grouping keys, no aggregate functions).
  PlanMatcherBuilder& distinct();

  /// Matches any Aggregation node regardless of step or expressions.
  PlanMatcherBuilder& aggregation();

  /// Matches any single (non-distributed) Aggregation node.
  PlanMatcherBuilder& singleAggregation();

  /// Adds a single Aggregation matcher (see singleAggregation()) only when
  /// 'condition' is true; otherwise a no-op.
  PlanMatcherBuilder& singleAggregationIf(bool condition) {
    return condition ? singleAggregation() : *this;
  }

  /// Matches a single (non-distributed) Aggregation node with the specified
  /// grouping keys and aggregate expressions.
  /// @param groupingKeys Columns to group by.
  /// @param aggregates Aggregate expressions (e.g., "sum(x)", "count(*) as c").
  /// Supports alias capture for symbol rewriting in parent matchers.
  PlanMatcherBuilder& singleAggregation(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates);

  /// Matches a single Aggregation node that hashes its input, which arrives
  /// with equal values of 'preGroupedKeys', some but not all of
  /// 'groupingKeys', contiguous within each driver. Velox then flushes the hash
  /// table whenever those values change. The all-keys case is
  /// `streamingAggregation`.
  /// @param groupingKeys Columns to group by.
  /// @param preGroupedKeys Grouping keys the input is pre-grouped on, in the
  /// node's order.
  /// @param aggregates Aggregate expressions.
  PlanMatcherBuilder& preGroupedAggregation(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& preGroupedKeys,
      const std::vector<std::string>& aggregates);

  /// Adds a single Aggregation matcher (see singleAggregation()) only when
  /// 'condition' is true; otherwise a no-op.
  PlanMatcherBuilder& singleAggregationIf(
      bool condition,
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates) {
    return condition ? singleAggregation(groupingKeys, aggregates) : *this;
  }

  /// Matches any partial Aggregation node.
  PlanMatcherBuilder& partialAggregation();

  /// Matches a partial Aggregation node with the specified grouping keys and
  /// aggregate expressions.
  /// @param groupingKeys Columns to group by.
  /// @param aggregates Aggregate expressions.
  PlanMatcherBuilder& partialAggregation(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates);

  /// Matches any final Aggregation node.
  PlanMatcherBuilder& finalAggregation();

  /// Matches a final Aggregation node with the specified grouping keys and
  /// aggregate expressions.
  /// @param groupingKeys Columns to group by.
  /// @param aggregates Aggregate expressions.
  PlanMatcherBuilder& finalAggregation(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates);

  /// Matches any streaming Aggregation node (input is pre-grouped on all
  /// grouping keys).
  PlanMatcherBuilder& streamingAggregation();

  /// Matches a streaming Aggregation node with the specified grouping keys and
  /// aggregate expressions.
  /// @param groupingKeys Columns to group by.
  /// @param aggregates Aggregate expressions.
  PlanMatcherBuilder& streamingAggregation(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates);

  /// Matches a HashJoin node with the specified right side matcher.
  /// @param rightMatcher Matcher for the right (build) side of the join.
  PlanMatcherBuilder& hashJoin(PlanMatcherBuilder rightMatcher);

  /// Matches a HashJoin node with the specified right side matcher, join type,
  /// and optional details. Supports symbol rewriting from child matchers.
  /// @param rightMatcher Matcher for the right (build) side of the join.
  /// @param joinType Type of join.
  /// @param details Join details. See HashJoinDetails.
  PlanMatcherBuilder& hashJoin(
      PlanMatcherBuilder rightMatcher,
      JoinType joinType,
      const HashJoinDetails& details = {});

  /// Typed shortcuts for `hashJoin` with a fixed `JoinType`.
  PlanMatcherBuilder& hashJoinInner(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(std::move(rightMatcher), JoinType::kInner, details);
  }

  PlanMatcherBuilder& hashJoinLeft(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(std::move(rightMatcher), JoinType::kLeft, details);
  }

  PlanMatcherBuilder& hashJoinRight(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(std::move(rightMatcher), JoinType::kRight, details);
  }

  PlanMatcherBuilder& hashJoinFull(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(std::move(rightMatcher), JoinType::kFull, details);
  }

  PlanMatcherBuilder& hashJoinLeftSemiFilter(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(
        std::move(rightMatcher), JoinType::kLeftSemiFilter, details);
  }

  PlanMatcherBuilder& hashJoinLeftSemiProject(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(
        std::move(rightMatcher), JoinType::kLeftSemiProject, details);
  }

  PlanMatcherBuilder& hashJoinRightSemiFilter(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(
        std::move(rightMatcher), JoinType::kRightSemiFilter, details);
  }

  PlanMatcherBuilder& hashJoinRightSemiProject(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(
        std::move(rightMatcher), JoinType::kRightSemiProject, details);
  }

  PlanMatcherBuilder& hashJoinAnti(
      PlanMatcherBuilder rightMatcher,
      const HashJoinDetails& details = {}) {
    return hashJoin(std::move(rightMatcher), JoinType::kAnti, details);
  }

  /// Matches an IndexLookupJoin node with the specified lookup-side matcher,
  /// join type, and equi-keys.
  /// @param lookupMatcher Matcher for the indexed table scan.
  /// @param joinType Type of join.
  /// @param keys Equality expressions mapping probe keys to lookup keys.
  /// @param filter When set, asserts the residual join filter. Empty asserts no
  /// filter.
  PlanMatcherBuilder& indexLookupJoin(
      PlanMatcherBuilder lookupMatcher,
      JoinType joinType,
      const std::vector<std::string>& keys,
      std::optional<std::string> filter = std::nullopt);

  /// Matches a VectorSearchJoinNode: the current plan is its left side.
  /// Whichever side has 'index' has the indexes.
  /// @param rightMatcher Matcher for the right side.
  /// @param keys Equality expressions mapping left keys to right keys.
  /// @param embedding The query embedding column.
  /// @param index The index column.
  PlanMatcherBuilder& vectorSearchJoin(
      PlanMatcherBuilder rightMatcher,
      JoinType joinType,
      const std::vector<std::string>& keys,
      std::string_view embedding,
      std::string_view index,
      int64_t k);

  /// Matches a NestedLoopJoin node with the specified right side matcher and
  /// join type.
  /// @param rightMatcher Matcher for the right side of the join.
  /// @param joinType Type of join (defaults to kInner).
  /// @param joinCondition When set, asserts the join condition (e.g., "a > b").
  /// Empty string asserts no join condition, i.e. a plain cross join.
  PlanMatcherBuilder& nestedLoopJoin(
      PlanMatcherBuilder rightMatcher,
      JoinType joinType = JoinType::kInner,
      std::optional<std::string> joinCondition = std::nullopt);

  /// Typed shortcuts for `nestedLoopJoin` with a fixed `JoinType`.
  PlanMatcherBuilder& nestedLoopJoinInner(
      PlanMatcherBuilder rightMatcher,
      std::optional<std::string> joinCondition = std::nullopt) {
    return nestedLoopJoin(
        std::move(rightMatcher), JoinType::kInner, std::move(joinCondition));
  }

  PlanMatcherBuilder& nestedLoopJoinLeft(
      PlanMatcherBuilder rightMatcher,
      std::optional<std::string> joinCondition = std::nullopt) {
    return nestedLoopJoin(
        std::move(rightMatcher), JoinType::kLeft, std::move(joinCondition));
  }

  PlanMatcherBuilder& nestedLoopJoinRight(
      PlanMatcherBuilder rightMatcher,
      std::optional<std::string> joinCondition = std::nullopt) {
    return nestedLoopJoin(
        std::move(rightMatcher), JoinType::kRight, std::move(joinCondition));
  }

  PlanMatcherBuilder& nestedLoopJoinFull(
      PlanMatcherBuilder rightMatcher,
      std::optional<std::string> joinCondition = std::nullopt) {
    return nestedLoopJoin(
        std::move(rightMatcher), JoinType::kFull, std::move(joinCondition));
  }

  PlanMatcherBuilder& nestedLoopJoinLeftSemiFilter(
      PlanMatcherBuilder rightMatcher,
      std::optional<std::string> joinCondition = std::nullopt) {
    return nestedLoopJoin(
        std::move(rightMatcher),
        JoinType::kLeftSemiFilter,
        std::move(joinCondition));
  }

  PlanMatcherBuilder& nestedLoopJoinAnti(
      PlanMatcherBuilder rightMatcher,
      std::optional<std::string> joinCondition = std::nullopt) {
    return nestedLoopJoin(
        std::move(rightMatcher), JoinType::kAnti, std::move(joinCondition));
  }

  PlanMatcherBuilder& nestedLoopJoinLeftSemiProject(
      PlanMatcherBuilder rightMatcher,
      std::optional<std::string> joinCondition = std::nullopt) {
    return nestedLoopJoin(
        std::move(rightMatcher),
        JoinType::kLeftSemiProject,
        std::move(joinCondition));
  }

  /// Matches any LocalPartition node.
  PlanMatcherBuilder& localPartition();

  /// Matches a LocalPartition node with repartition type and the specified
  /// partition keys.
  PlanMatcherBuilder& localPartition(
      const std::vector<std::string>& partitionKeys);

  /// Matches a LocalPartition node that repartitions on 'partitionKeys' with
  /// the partition function 'partitionType' makes for a local exchange, as a
  /// connector's write layout asks for.
  PlanMatcherBuilder& localPartition(
      const std::vector<std::string>& partitionKeys,
      std::shared_ptr<const axiom::connector::PartitionType> partitionType);

  /// Matches a keyed LocalPartition node only when 'condition' is true;
  /// otherwise a no-op.
  PlanMatcherBuilder& localPartitionIf(
      bool condition,
      const std::vector<std::string>& partitionKeys) {
    return condition ? localPartition(partitionKeys) : *this;
  }

  /// Matches a LocalPartition node with the specified source matchers.
  /// @param sources Matchers for the partition sources.
  PlanMatcherBuilder& localPartition(
      std::initializer_list<PlanMatcherBuilder> sources);

  /// Matches a LocalPartition node with a single source matcher.
  /// @param matcher Matcher for the partition source.
  PlanMatcherBuilder& localPartition(PlanMatcherBuilder matcher) {
    return localPartition({std::move(matcher)});
  }

  /// Matches a LocalPartition node with gather type (N-to-1, empty partition
  /// keys).
  PlanMatcherBuilder& localGather();

  /// Matches any LocalMerge node.
  PlanMatcherBuilder& localMerge();

  /// Matches a LocalMerge and verifies its sort ordering. Each entry is an
  /// ORDER BY expression with optional direction and null ordering.
  PlanMatcherBuilder& localMerge(const std::vector<std::string>& ordering);

  /// Matches any Exchange node.
  [[deprecated("Use shuffle() with AXIOM_ASSERT_DISTRIBUTED_PLAN instead")]]
  PlanMatcherBuilder& exchange();

  /// Marks a shuffle boundary (data exchange between fragments).
  /// In a distributed plan:
  ///   - Producer side expects PartitionedOutput node
  ///   - Consumer side expects Exchange node
  /// Cannot be used with match(PlanNodePtr) - use match(MultiFragmentPlan).
  PlanMatcherBuilder& shuffle();

  /// Marks a shuffle boundary (see shuffle()) only when 'condition' is true;
  /// otherwise a no-op.
  PlanMatcherBuilder& shuffleIf(bool condition) {
    return condition ? shuffle() : *this;
  }

  /// Matches a PartitionedOutput node with a single partition.
  PlanMatcherBuilder& partitionedOutputSingle();

  /// Matches a single-partition output using 'shuffleOptions'.
  PlanMatcherBuilder& partitionedOutputSingle(
      const ShuffleOptions& shuffleOptions);

  /// Adds a single-partition PartitionedOutput matcher (see
  /// partitionedOutputSingle()) only when 'condition' is true; otherwise a
  /// no-op.
  PlanMatcherBuilder& partitionedOutputSingleIf(bool condition) {
    return condition ? partitionedOutputSingle() : *this;
  }

  /// Adds a single-partition output using 'shuffleOptions' only when
  /// 'condition' is true; otherwise a no-op.
  PlanMatcherBuilder& partitionedOutputSingleIf(
      bool condition,
      const ShuffleOptions& shuffleOptions) {
    return condition ? partitionedOutputSingle(shuffleOptions) : *this;
  }

  /// Marks a shuffle boundary with verification of partition keys.
  /// @param keys Expected partition key column names. Supports symbol rewriting
  /// from child matchers.
  /// @param replicateNullsAndAny Expected value of the replicateNullsAndAny
  /// flag on the PartitionedOutput node.
  PlanMatcherBuilder& shuffle(
      const std::vector<std::string>& keys,
      bool replicateNullsAndAny = false);

  /// Like shuffle(keys), additionally asserting the type of the producer
  /// fragment this boundary closes.
  PlanMatcherBuilder& shuffle(
      const std::vector<std::string>& keys,
      StageType producer);

  /// Marks a shuffle boundary with partition keys (see shuffle(keys,
  /// replicateNullsAndAny)) only when 'condition' is true; otherwise a no-op.
  PlanMatcherBuilder& shuffleIf(
      bool condition,
      const std::vector<std::string>& keys,
      bool replicateNullsAndAny = false) {
    return condition ? shuffle(keys, replicateNullsAndAny) : *this;
  }

  /// Marks an ordered shuffle boundary (uses MergeExchange instead of
  /// Exchange). In a distributed plan:
  ///   - Producer side expects PartitionedOutput node
  ///   - Consumer side expects MergeExchange node
  /// Cannot be used with match(PlanNodePtr) - use match(MultiFragmentPlan).
  PlanMatcherBuilder& shuffleMerge();

  /// Like shuffleMerge(), additionally asserting the type of the producer
  /// fragment this boundary closes.
  PlanMatcherBuilder& shuffleMerge(StageType producer);

  /// Like `shuffleMerge()`, additionally verifying the MergeExchange's sort
  /// ordering. Each entry is an ORDER BY expression with optional direction,
  /// e.g. "c" or "c DESC NULLS FIRST". Supports symbol rewriting from the
  /// producer matcher.
  PlanMatcherBuilder& shuffleMerge(const std::vector<std::string>& ordering);

  /// Matches a broadcast shuffle boundary in a distributed plan.
  /// Verifies that PartitionedOutputNode::isBroadcast() is true. When
  /// 'producer' is set, also asserts the type of the producer fragment this
  /// boundary closes.
  PlanMatcherBuilder& broadcast(
      std::optional<StageType> producer = std::nullopt);

  /// Matches a broadcast shuffle boundary (see broadcast()) only when
  /// 'condition' is true; otherwise a no-op.
  PlanMatcherBuilder& broadcastIf(
      bool condition,
      std::optional<StageType> producer = std::nullopt) {
    return condition ? broadcast(producer) : *this;
  }

  /// Matches an arbitrary (round-robin) shuffle boundary in a distributed plan.
  /// Verifies that PartitionedOutputNode::isArbitrary() is true and that
  /// 'producer' is the type of the producer fragment this boundary closes.
  PlanMatcherBuilder& arbitrary(StageType producer);

  /// Matches a gather shuffle boundary in a distributed plan.
  /// Verifies that PartitionedOutputNode::numPartitions() == 1. When 'producer'
  /// is set, also asserts the type of the producer fragment this boundary
  /// closes. A gather collapses multiple producer tasks to one, so a
  /// single-task producer (kSingle / kCoordinator) is a redundant funnel and is
  /// rejected.
  PlanMatcherBuilder& gather(std::optional<StageType> producer = std::nullopt);

  /// Matches a gather shuffle boundary (see gather()) only when 'condition' is
  /// true; otherwise a no-op.
  PlanMatcherBuilder& gatherIf(
      bool condition,
      std::optional<StageType> producer = std::nullopt) {
    return condition ? gather(producer) : *this;
  }

  /// Matches any Limit node regardless of offset, count, or partial/final step.
  PlanMatcherBuilder& limit();

  /// Matches a partial Limit node with the specified offset and count.
  /// @param offset Number of rows to skip.
  /// @param count Maximum number of rows to return.
  PlanMatcherBuilder& partialLimit(int64_t offset, int64_t count);

  /// Matches a final Limit node with the specified offset and count.
  /// @param offset Number of rows to skip.
  /// @param count Maximum number of rows to return.
  PlanMatcherBuilder& finalLimit(int64_t offset, int64_t count);

  /// Matches the local limit pattern: partialLimit(0, offset + count) →
  /// localPartition → finalLimit(offset, count). Used when data is already on a
  /// single node and no gather is needed.
  /// @param offset Number of rows to skip.
  /// @param count Maximum number of rows to return.
  PlanMatcherBuilder& localLimit(int64_t offset, int64_t count);

  /// Matches the distributed limit pattern: localLimit(0, offset + count) →
  /// gather → finalLimit(offset, count).
  /// @param offset Number of rows to skip.
  /// @param count Maximum number of rows to return.
  PlanMatcherBuilder& distributedLimit(int64_t offset, int64_t count);

  /// Matches any TopN node.
  PlanMatcherBuilder& topN();

  /// Matches a TopN node with the specified count.
  /// @param count Maximum number of rows to return.
  PlanMatcherBuilder& topN(int64_t count);

  /// Matches a TopN node with the specified count and ordering.
  /// @param count Maximum number of rows to return.
  /// @param ordering List of sort keys. Uses the same syntax as `orderBy`.
  PlanMatcherBuilder& topN(
      int64_t count,
      const std::vector<std::string>& ordering);

  /// Matches any OrderBy node.
  PlanMatcherBuilder& orderBy();

  /// Matches an OrderBy node with the specified ordering.
  /// @param ordering List of sort keys (e.g., {"a ASC", "b DESC"}). Parsed by
  /// the DuckDB SQL parser: an omitted direction defaults to `ASC` and an
  /// omitted null ordering to `NULLS LAST`. So "c" means "c ASC NULLS LAST" and
  /// "c DESC" means "c DESC NULLS LAST".
  PlanMatcherBuilder& orderBy(const std::vector<std::string>& ordering);

  /// Matches a partial OrderBy node with the specified ordering: each driver
  /// sorts its own rows. 'ordering' is parsed as in orderBy(ordering).
  PlanMatcherBuilder& partialOrderBy(const std::vector<std::string>& ordering);

  /// Matches any TableWrite node.
  PlanMatcherBuilder& tableWrite();

  /// Matches a TableWrite node whose `columnNames()` equal 'columnNames', in
  /// order. These are the names the connector knows the written columns by,
  /// which for a delete is what tells it which column identifies a row.
  PlanMatcherBuilder& tableWrite(const std::vector<std::string>& columnNames);

  /// Matches any TableWriteMerge node.
  PlanMatcherBuilder& tableWriteMerge();

  /// Shortcut for localGather().tableWriteMerge(), which merges the results of
  /// one writer task's drivers. A write ends in one of four shapes, by the
  /// number of writer tasks and of drivers per task:
  ///
  ///   tasks x drivers | matcher
  ///   1 x 1           | tableWrite()
  ///   1 x N           | tableWrite().localWriteMerge()
  ///   N x 1           | tableWrite().finalWriteMerge(writerStage)
  ///   N x N           | tableWrite().localWriteMerge().finalWriteMerge(
  ///                   |     writerStage)
  PlanMatcherBuilder& localWriteMerge();

  /// Shortcut for gather(writerStage).tableWriteMerge(), which merges the
  /// results of all writer tasks: the N x 1 and N x N shapes listed at
  /// localWriteMerge().
  PlanMatcherBuilder& finalWriteMerge(StageType writerStage);

  /// Matches an EnforceSingleRow node, which validates that its input
  /// produces exactly one row. Used for scalar subqueries.
  PlanMatcherBuilder& enforceSingleRow();

  /// Matches an ObserveNode with the specified aggregate expressions (e.g.,
  /// "count(1)", "sum(a) FILTER (WHERE b)"), which it computes over its input
  /// on the side.
  PlanMatcherBuilder& observe(const std::vector<std::string>& aggregates);

  /// Matches an AssignUniqueId node, which assigns unique identifiers to
  /// each input row. Used for decorrelating subqueries with non-equi
  /// correlation conditions.
  PlanMatcherBuilder& assignUniqueId();

  /// Matches an AssignUniqueId node and captures the unique ID column name
  /// as a symbol alias for use in parent matchers via symbol rewriting.
  /// @param alias The alias to use for the unique ID column.
  PlanMatcherBuilder& assignUniqueId(std::string_view alias);

  /// Binds aliases to the previous matcher's output columns by position so
  /// downstream matchers can reference them by stable names regardless of
  /// optimizer-generated internal names. For each i where aliases[i] is set,
  /// maps the alias to the i-th output column name. nullopt entries are
  /// skipped. Fails at match time if aliases.size() exceeds the matched
  /// node's output column count.
  ///
  /// Use lowercase aliases. Downstream expressions are parsed as DuckDB SQL,
  /// which lowercases unquoted identifiers, so an alias like "myCol" registered
  /// here would be looked up as "mycol".
  /// @param aliases The aliases to register, indexed by output column
  /// position. Use std::nullopt to skip a column.
  PlanMatcherBuilder& aliases(
      const std::vector<std::optional<std::string>>& aliases);

  /// Matches an EnforceDistinct node, which validates that input has unique
  /// values for the specified key columns. Throws if duplicates are found.
  PlanMatcherBuilder& enforceDistinct();

  /// Matches an EnforceDistinct node and verifies the distinct key expressions.
  /// @param distinctKeys List of expected distinct key expressions (DuckDB SQL
  /// syntax). Supports symbol rewriting from child matchers.
  PlanMatcherBuilder& enforceDistinct(
      const std::vector<std::string>& distinctKeys);

  /// Matches an EnforceDistinct node and verifies its distinct keys and the
  /// subset of them its input is pre-grouped on. With all of them the check
  /// streams.
  /// @param distinctKeys Expected distinct key expressions.
  /// @param preGroupedKeys Distinct keys the input is pre-grouped on, in the
  /// node's order.
  PlanMatcherBuilder& enforceDistinct(
      const std::vector<std::string>& distinctKeys,
      const std::vector<std::string>& preGroupedKeys);

  /// Matches an inference node evaluating 'call', e.g.
  /// "text_embedding(comment) as embedding". An alias names the result
  /// column for downstream matchers.
  PlanMatcherBuilder& inference(std::string_view call);

  /// What a Python call node must carry besides its calls. Unset fields are
  /// not checked.
  struct PythonCallDetails {
    /// The URI of the environment the node's worker runs in.
    std::optional<std::string> environmentUri;
    /// The Python version the node's functions were pickled with.
    std::optional<std::string> pythonVersion;
    /// Each function's own name and pickled code, in any order. Two functions
    /// may share a name.
    std::optional<std::vector<std::pair<std::string, std::string>>> functions;
  };

  /// Matches a Python call node evaluating 'calls', in order, e.g.
  /// {"score(comment) as s", "try(label(score(comment))) as l"}. A call names
  /// a function by the function's own name, not the unique name the node
  /// gives it, nests the calls whose results it reads, and is wrapped in
  /// try() when under TRY. An alias names the result column for downstream
  /// matchers.
  PlanMatcherBuilder& pythonCall(
      const std::vector<std::string>& calls,
      const PythonCallDetails& details = {});

  /// Matches any Window node regardless of functions or partitioning.
  PlanMatcherBuilder& window();

  /// Matches a Window node with the specified SQL window expressions.
  /// Each expression should be a complete window clause, e.g.
  /// "row_number() OVER (PARTITION BY n_regionkey ORDER BY n_name) as rn".
  /// Verifies function names, partition keys, and order by keys.
  /// @param windowExprs SQL window expressions to match.
  PlanMatcherBuilder& window(const std::vector<std::string>& windowExprs);

  /// Matches any RowNumber node.
  PlanMatcherBuilder& rowNumber();

  /// Matches a RowNumber node with the specified partition keys and limit.
  /// @param partitionKeys Expected partition key column names.
  /// @param limit Expected per-partition limit.
  PlanMatcherBuilder& rowNumber(
      const std::vector<std::string>& partitionKeys,
      std::optional<int32_t> limit = std::nullopt);

  /// Matches any TopNRowNumber node.
  PlanMatcherBuilder& topNRowNumber();

  /// Matches a final TopNRowNumber node with the specified partition keys,
  /// sorting keys, and limit, and whether it outputs its ranking column.
  /// @param partitionKeys Expected partition key column names.
  /// @param sortingKeys List of sort keys (e.g., {"a ASC", "b DESC"}). Parsed
  /// by the DuckDB SQL parser: an omitted direction defaults to `ASC` and an
  /// omitted null ordering to `NULLS LAST`. So "c" means "c ASC NULLS LAST" and
  /// "c DESC" means "c DESC NULLS LAST".
  /// @param limit Expected per-partition row limit.
  /// @param rankColumn Whether the node outputs its ranking column. A final
  /// node omits it when no later node reads it.
  PlanMatcherBuilder& topNRowNumber(
      const std::vector<std::string>& partitionKeys,
      const std::vector<std::string>& sortingKeys,
      int32_t limit,
      bool rankColumn = true);

  /// Matches a final TopNRowNumber node as topNRowNumber() does, ranking rows
  /// with 'function' instead of row_number.
  PlanMatcherBuilder& topNRank(
      const std::vector<std::string>& partitionKeys,
      const std::vector<std::string>& sortingKeys,
      int32_t limit,
      TopNRowNumberNode::RankFunction function,
      bool rankColumn);

  /// Matches a partial TopNRowNumber node: one with the specified partition
  /// keys, sorting keys, and limit that outputs no ranking column.
  PlanMatcherBuilder& partialTopNRowNumber(
      const std::vector<std::string>& partitionKeys,
      const std::vector<std::string>& sortingKeys,
      int32_t limit);

  /// Matches a partial TopNRowNumber node as partialTopNRowNumber() does,
  /// ranking rows with 'function' instead of row_number.
  PlanMatcherBuilder& partialTopNRank(
      const std::vector<std::string>& partitionKeys,
      const std::vector<std::string>& sortingKeys,
      int32_t limit,
      TopNRowNumberNode::RankFunction function);

  /// Matches the distributed mark-distinct pattern: shuffle(keys) →
  /// localPartition(keys) → markDistinct(keys, markerAliases). The
  /// localPartition is expected only in multiThreaded() mode.
  PlanMatcherBuilder& distributedMarkDistinct(
      const std::vector<std::string>& keys,
      const std::vector<std::string>& markerAliases);

  /// Sets whether this matcher describes a multi-threaded
  /// (maxLocalPartitions > 1) plan. When enabled (the default for a new
  /// builder), the distributed*
  /// helpers (distributedAggregation, distributedSingleAggregation,
  /// distributedOrderBy, distributedMarkDistinct) expect the additional
  /// local-exchange nodes that intra-node parallelism inserts, e.g.
  /// localPartition/localGather before a final aggregation and a partial sort +
  /// LocalMerge before a merge boundary. Pass false for a single-driver plan.
  PlanMatcherBuilder& multiThreaded(bool enabled);

  /// Matches the single-node split aggregation pattern:
  /// partialAggregation(groupingKeys, aggregates) →
  /// localPartition(groupingKeys) → finalAggregation, with localGather in place
  /// of localPartition when there are no grouping keys. This is the shape
  /// intra-node parallelism produces when the input is already on one node.
  PlanMatcherBuilder& localAggregation(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates);

  /// Matches the local aggregation pattern only when 'condition' is true;
  /// otherwise a no-op.
  PlanMatcherBuilder& localAggregationIf(
      bool condition,
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates) {
    return condition ? localAggregation(groupingKeys, aggregates) : *this;
  }

  /// Matches the distributed (split) aggregation pattern:
  /// partialAggregation(groupingKeys, aggregates) → shuffle →
  /// localPartition(groupingKeys) → finalAggregation.
  /// For empty groupingKeys, uses gather instead of shuffle. The local exchange
  /// (localPartition / localGather) between the shuffle and the final
  /// aggregation is expected only in multiThreaded() mode. When
  /// 'shuffleOptions' is set, the shuffle or gather must use them.
  PlanMatcherBuilder& distributedAggregation(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates,
      const std::optional<ShuffleOptions>& shuffleOptions = std::nullopt);

  /// Matches the distributed sort feeding a MergeExchange: an OrderBy on
  /// 'ordering' followed by the merge boundary (see shuffleMerge). In
  /// multiThreaded() mode the OrderBy is partial and a LocalMerge precedes the
  /// boundary; otherwise the OrderBy is final and there is no LocalMerge.
  PlanMatcherBuilder& distributedOrderBy(
      const std::vector<std::string>& ordering);

  /// Matches the distributed single-step aggregation pattern:
  /// shuffle → localPartition(groupingKeys) → singleAggregation(groupingKeys,
  /// aggregates). For empty groupingKeys, uses gather instead of shuffle. The
  /// local exchange (localPartition / localGather) between the shuffle and the
  /// aggregation is expected only in multiThreaded() mode.
  PlanMatcherBuilder& distributedSingleAggregation(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates);

  /// Matches any MarkDistinct node regardless of distinct keys.
  PlanMatcherBuilder& markDistinct();

  /// Matches a MarkDistinct node with the specified distinct keys and
  /// registers symbol aliases for every marker column it produces. A
  /// MarkDistinct node emits 1 + masks().size() marker columns: a no-mask
  /// marker at index 0 and one per-mask marker at index i+1 for masks()[i].
  /// @param distinctKeys List of expected distinct keys. Supports symbol
  ///   rewriting from child matchers.
  /// @param markerAliases Aliases for every marker column, in position order.
  ///   Must have exactly one entry per marker the node produces. Pass the
  ///   no-argument `markDistinct()` overload to match without verifying
  ///   marker count.
  PlanMatcherBuilder& markDistinct(
      const std::vector<std::string>& distinctKeys,
      const std::vector<std::string>& markerAliases);

  /// Matches a GroupId node with the specified grouping sets, aggregation
  /// inputs, and group ID column alias. Each grouping set is a list of output
  /// column names for the active keys in that set.
  /// @param groupingSets The expected grouping sets (each set is a list of
  /// output column names).
  /// @param aggregationInputs The expected aggregation input expressions.
  /// @param groupIdAlias Alias for the group ID output column. The actual
  ///   column name is captured as a symbol so downstream matchers can reference
  ///   it by this alias.
  /// @param keyAliases Maps input column names to test aliases for keys that
  ///   also appear as aggregate inputs. Downstream matchers can use the alias
  ///   to reference the auto-generated output key name.
  PlanMatcherBuilder& groupId(
      const std::vector<std::vector<std::string>>& groupingSets,
      const std::vector<std::string>& aggregationInputs,
      std::string_view groupIdAlias,
      const std::vector<std::pair<std::string, std::string>>& keyAliases = {});

  /// Asserts the current fragment has at least one grouped scan record
  /// (bucketed scheduling is active).
  PlanMatcherBuilder& bucketed();

  /// Asserts the current fragment has no grouped scan record (no bucketed
  /// scheduling).
  PlanMatcherBuilder& notBucketed();

  /// What the fragment holding the current node must look like. An unset field
  /// is not checked.
  struct FragmentDetails {
    /// Number of tasks the fragment runs as.
    std::optional<int32_t> width;

    /// Scans read one bucket group at a time. Each must be a TableScan.
    std::optional<int32_t> bucketedScans;
  };

  /// Asserts 'details' about the fragment holding the current node.
  PlanMatcherBuilder& fragment(FragmentDetails details);

  /// Asserts the fragment holding the current node runs as 'width' tasks.
  PlanMatcherBuilder& fragmentWidth(int32_t width) {
    return fragment({.width = width});
  }

  /// Adds a width assertion (see `fragmentWidth()`) only when 'condition' is
  /// true; otherwise a no-op.
  PlanMatcherBuilder& fragmentWidthIf(bool condition, int32_t width) {
    return condition ? fragmentWidth(width) : *this;
  }

  /// Asserts the type of the root (output) fragment. Use as the final call in
  /// the chain: it binds to the plan's output fragment, which has no closing
  /// boundary to carry the type. Producer fragments carry their type on the
  /// boundary that closes them (see gather / arbitrary / broadcast / shuffle).
  PlanMatcherBuilder& output(StageType type);

  /// Builds and returns the constructed PlanMatcher.
  /// @throws VeloxUserError if matcher is empty.
  std::shared_ptr<PlanMatcher> build() const {
    VELOX_USER_CHECK_NOT_NULL(matcher_, "Cannot build an empty PlanMatcher.");
    return matcher_;
  }

 private:
  std::shared_ptr<PlanMatcher> matcher_;

  // When true, distributed helpers expect the local exchanges that
  // numDrivers > 1 inserts. Defaults to true to match the default multi-driver
  // plan config; set via multiThreaded(false) for single-driver plans.
  bool localExchanges_{true};
};

} // namespace facebook::velox::core
