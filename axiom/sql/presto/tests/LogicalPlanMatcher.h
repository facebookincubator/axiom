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

#include <optional>
#include <unordered_map>
#include "axiom/logical_plan/ExprApi.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "velox/parse/ExpressionsParser.h"

namespace facebook::axiom::logical_plan::test {

/// Verifies the structure of a logical plan tree. Each matcher matches a
/// specific node type and recursively verifies its inputs.
///
/// Symbol Rewriting:
/// -----------------
/// LogicalPlanMatcher supports symbol (alias) capture and rewriting to allow
/// verification of expressions that reference columns from child nodes.
///
/// When a matcher specifies an expression with an alias (e.g., "sum(a) OVER
/// (PARTITION BY b) AS w"), the alias is captured and mapped to the actual
/// column name in the plan. Subsequent matchers can then use the alias in their
/// expressions, and it will be rewritten to the actual column name before
/// comparison.
///
/// Example:
///   .project({"sum(a) OVER (PARTITION BY b) AS w"})  // Captures alias 'w'
///   .project({"w * 2"})  // 'w' is rewritten to actual column name
class LogicalPlanMatcher {
 public:
  virtual ~LogicalPlanMatcher() = default;

  struct MatchResult {
    const bool match;

    /// Mapping from an alias specified in the matcher to the actual symbol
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

  /// Matches the plan against this matcher. Sets gtest non-fatal failures on
  /// mismatch.
  bool match(const LogicalPlanNodePtr& plan) const {
    return match(plan, {}).match;
  }

  /// Matches the plan against this matcher with symbol rewriting support.
  /// @param plan The plan node to match.
  /// @param symbols Mapping from aliases to actual column names for expression
  /// rewriting.
  /// @return MatchResult with match status and updated symbol mappings.
  virtual MatchResult match(
      const LogicalPlanNodePtr& plan,
      const std::unordered_map<std::string, std::string>& symbols) const = 0;
};

/// Builds a LogicalPlanMatcher using a fluent API. Leaf nodes (tableScan,
/// values) must be added first, then intermediate nodes are chained on top.
///
/// For each plan node type, there is a method that matches the node by type
/// only. An optional callback can be used to capture or inspect the matched
/// node. Some node types also have overloads that verify specific properties
/// directly, e.g. limit(offset, count) and values(outputType).
///
/// Usage:
///   // Match: TableScan -> Filter -> Project
///   auto matcher = LogicalPlanMatcherBuilder()
///       .tableScan()
///       .filter()
///       .project();
///   testSelect("SELECT a + 1 FROM t WHERE a > 0", matcher);
///
///   // Match with property verification:
///   auto matcher = LogicalPlanMatcherBuilder()
///       .tableScan()
///       .limit(0, 10);
///
///   // Match with callback for custom inspection:
///   auto matcher = LogicalPlanMatcherBuilder()
///       .tableScan()
///       .project([&](const auto& node) {
///         auto project = std::dynamic_pointer_cast<const ProjectNode>(node);
///         ASSERT_EQ(1, project->expressions().size());
///       });
///
///   // Join with separately built right side:
///   auto right = LogicalPlanMatcherBuilder().tableScan().build();
///   auto matcher = LogicalPlanMatcherBuilder()
///       .tableScan()
///       .join(right)
///       .project();
///
/// Parse options:
/// -------------
/// Methods that take expression text parse it with DuckDB and accept
/// 'options'. Bare integer literals parse as BIGINT, which the constant
/// comparison tolerates against a plan's INTEGER. That tolerance does not
/// reach inside a complex constant, so pass '{.parseIntegerAsBigint = false}'
/// to compare against an INTEGER array.
class LogicalPlanMatcherBuilder {
 public:
  /// Callback invoked when a node matches. Use to capture or inspect the
  /// matched node.
  using OnMatchCallback = std::function<void(const LogicalPlanNodePtr&)>;

  /// Matches a TableWriteNode.
  LogicalPlanMatcherBuilder& tableWrite(OnMatchCallback onMatch = nullptr);

  /// Matches a TableScanNode. Must be the first node in the chain (leaf).
  LogicalPlanMatcherBuilder& tableScan(OnMatchCallback onMatch = nullptr);

  /// Matches a TableScanNode with the specified table name.
  LogicalPlanMatcherBuilder& tableScan(const std::string& tableName);

  /// Matches a GraphMatchNode. Must be the first node in the chain (leaf).
  LogicalPlanMatcherBuilder& graphMatch(OnMatchCallback onMatch = nullptr);

  /// Matches a GraphMatchNode with the specified outputs, each written as
  /// pattern.property or path_length(pattern). An output followed by
  /// ' AS alias' names its column for subsequent matchers.
  LogicalPlanMatcherBuilder& graphMatch(
      const std::vector<std::string>& outputs);

  /// Matches a ValuesNode. Must be the first node in the chain (leaf).
  LogicalPlanMatcherBuilder& values(OnMatchCallback onMatch = nullptr);

  /// Matches a ValuesNode whose columns have the types of 'outputType'. The
  /// node's column names are generated: matchers above refer to a column by
  /// its name in 'outputType'.
  LogicalPlanMatcherBuilder& values(
      velox::RowTypePtr outputType,
      OnMatchCallback onMatch = nullptr);

  /// Matches a FilterNode.
  LogicalPlanMatcherBuilder& filter(OnMatchCallback onMatch = nullptr);

  /// Matches a FilterNode with the specified expression. The expected
  /// expression is parsed with DuckDB and matched structurally against the
  /// filter expression, so `ExprMatcher` wildcards apply. Supports symbol
  /// rewriting.
  LogicalPlanMatcherBuilder& filter(
      const std::string& expression,
      const velox::parse::ParseOptions& options = {});

  /// Matches a ProjectNode.
  LogicalPlanMatcherBuilder& project(OnMatchCallback onMatch = nullptr);

  /// Matches a ProjectNode with the specified expressions. Each expected
  /// expression is parsed with DuckDB and matched structurally against
  /// expressionAt(i), so `ExprMatcher` wildcards apply.
  LogicalPlanMatcherBuilder& project(
      const std::vector<std::string>& expressions,
      const velox::parse::ParseOptions& options = {});

  /// Matches a ProjectNode with the specified ExprApi expressions. Each
  /// expected expression is compared directly against
  /// expressionAt(i)->toString() without DuckDB parsing. Use this when DuckDB
  /// parsing produces a different expression tree than Axiom (e.g. CASE WHEN
  /// becomes if() vs SWITCH()).
  LogicalPlanMatcherBuilder& project(
      std::initializer_list<ExprApi> expressions);

  /// Matches an AggregateNode.
  LogicalPlanMatcherBuilder& aggregate(OnMatchCallback onMatch = nullptr);

  /// Matches an AggregateNode with the specified grouping keys, aggregates,
  /// and optionally grouping sets (as vectors of key indices). A grouping key
  /// or an aggregate followed by ' AS alias' names its output column for
  /// subsequent matchers.
  LogicalPlanMatcherBuilder& aggregate(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates,
      const std::vector<std::vector<int32_t>>& groupingSets = {},
      const velox::parse::ParseOptions& options = {});

  /// Matches an AggregateNode used for deduplication (no aggregate functions,
  /// no grouping sets, all output columns are grouping keys).
  LogicalPlanMatcherBuilder& distinct();

  /// Matches an UnnestNode. Can be a leaf or intermediate node.
  LogicalPlanMatcherBuilder& unnest(OnMatchCallback onMatch = nullptr);

  /// Matches a JoinNode with the specified right-side matcher.
  LogicalPlanMatcherBuilder& join(
      const std::shared_ptr<LogicalPlanMatcher>& rightMatcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a JoinNode and captures aliases for all output columns.
  /// 'outputAliases' must have one entry per output column. Each alias is
  /// mapped to the actual column name at that position, so subsequent matchers
  /// can reference these aliases in expressions.
  LogicalPlanMatcherBuilder& join(
      const std::shared_ptr<LogicalPlanMatcher>& rightMatcher,
      const std::vector<std::string>& outputAliases);

  /// Matches a VectorSearchNode with the specified build-side matcher.
  LogicalPlanMatcherBuilder& vectorSearch(
      const std::shared_ptr<LogicalPlanMatcher>& buildMatcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a LateralJoinNode with the specified right-side matcher.
  LogicalPlanMatcherBuilder& lateralJoin(
      const std::shared_ptr<LogicalPlanMatcher>& rightMatcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a FixedPointNode. The prior chain matches the anchor; the
  /// given matcher matches the step.
  LogicalPlanMatcherBuilder& fixedPoint(
      const std::shared_ptr<LogicalPlanMatcher>& stepMatcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a FixedPointNode and captures aliases for all output columns.
  /// 'outputAliases' must have one entry per output column. Each alias is
  /// mapped to the actual column name at that position, so subsequent
  /// matchers can reference these aliases in expressions.
  LogicalPlanMatcherBuilder& fixedPoint(
      const std::shared_ptr<LogicalPlanMatcher>& stepMatcher,
      const std::vector<std::string>& outputAliases);

  /// Matches a RecursiveReferenceNode leaf; must be the first call in a
  /// chain.
  LogicalPlanMatcherBuilder& recursiveRef(OnMatchCallback onMatch = nullptr);

  /// Matches a RecursiveReferenceNode leaf and verifies its referenced
  /// FixedPointNode name.
  LogicalPlanMatcherBuilder& recursiveRef(const std::string& name);

  /// Matches a RecursiveReferenceNode leaf, verifies its referenced
  /// FixedPointNode name, and captures aliases for all output columns
  /// (see fixedPoint(stepMatcher, outputAliases) for the alias-capture
  /// convention).
  LogicalPlanMatcherBuilder& recursiveRef(
      const std::string& name,
      const std::vector<std::string>& outputAliases);

  /// Matches a SetNode with the specified operation and right-side matcher.
  LogicalPlanMatcherBuilder& setOperation(
      SetOperation op,
      const std::shared_ptr<LogicalPlanMatcher>& matcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a SetNode with kUnion operation. Named 'unionDistinct' because
  /// 'union' is a C++ reserved keyword.
  LogicalPlanMatcherBuilder& unionDistinct(
      const std::shared_ptr<LogicalPlanMatcher>& matcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a SetNode with kUnionAll operation.
  LogicalPlanMatcherBuilder& unionAll(
      const std::shared_ptr<LogicalPlanMatcher>& matcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a SetNode with kExcept operation.
  LogicalPlanMatcherBuilder& except(
      const std::shared_ptr<LogicalPlanMatcher>& matcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a SetNode with kExceptAll operation.
  LogicalPlanMatcherBuilder& exceptAll(
      const std::shared_ptr<LogicalPlanMatcher>& matcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a SetNode with kIntersect operation.
  LogicalPlanMatcherBuilder& intersect(
      const std::shared_ptr<LogicalPlanMatcher>& matcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a SetNode with kIntersectAll operation.
  LogicalPlanMatcherBuilder& intersectAll(
      const std::shared_ptr<LogicalPlanMatcher>& matcher,
      OnMatchCallback onMatch = nullptr);

  /// Matches a SortNode.
  LogicalPlanMatcherBuilder& sort(OnMatchCallback onMatch = nullptr);

  /// Matches a SortNode with the specified ordering. Each entry in 'ordering'
  /// is a sorting expression in DuckDB SQL syntax.
  LogicalPlanMatcherBuilder& sort(
      const std::vector<std::string>& ordering,
      OnMatchCallback onMatch = nullptr,
      const velox::parse::ParseOptions& options = {});

  /// Matches any LimitNode.
  LogicalPlanMatcherBuilder& limit(OnMatchCallback onMatch = nullptr);

  /// Matches a LimitNode with the specified offset and count.
  LogicalPlanMatcherBuilder& limit(int64_t offset, int64_t count);

  /// Matches a SampleNode.
  LogicalPlanMatcherBuilder& sample(OnMatchCallback onMatch = nullptr);

  /// Matches an OutputNode.
  LogicalPlanMatcherBuilder& output(OnMatchCallback onMatch = nullptr);

  /// Matches an OutputNode with the specified output column names.
  LogicalPlanMatcherBuilder& output(
      const std::vector<std::string>& expectedNames);

  /// Matches an OutputNode whose output column names and types are those of
  /// 'expectedType'.
  LogicalPlanMatcherBuilder& output(const velox::RowTypePtr& expectedType);

  /// Binds aliases to the previous matcher's output columns by position, so
  /// subsequent matchers can reference the columns by these names. For each i
  /// where aliases[i] is set, maps the alias to the i-th output column. nullopt
  /// entries are skipped. The match fails if there are more aliases than
  /// output columns.
  ///
  /// Use lowercase aliases. Expressions are parsed as DuckDB SQL, which
  /// lowercases unquoted identifiers.
  LogicalPlanMatcherBuilder& aliases(
      const std::vector<std::optional<std::string>>& aliases);

  /// Builds and returns the constructed LogicalPlanMatcher.
  std::shared_ptr<LogicalPlanMatcher> build();

 private:
  std::shared_ptr<LogicalPlanMatcher> matcher_;
};

} // namespace facebook::axiom::logical_plan::test

/// Asserts that 'plan' matches 'matcher', a LogicalPlanMatcher pointer, and
/// prints the plan if it does not.
#define AXIOM_ASSERT_LOGICAL_PLAN(plan, matcher)                             \
  {                                                                          \
    auto _axiom_plan_ = (plan);                                              \
    ASSERT_TRUE((matcher)->match(_axiom_plan_)) << _axiom_plan_->toString(); \
  }
