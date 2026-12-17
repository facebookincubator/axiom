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

#include <variant>

#include "axiom/connectors/ConnectorContext.h"
#include "axiom/logical_plan/ExprApi.h"
#include "axiom/logical_plan/ExprResolver.h"
#include "axiom/logical_plan/LogicalPlanNode.h"
#include "axiom/logical_plan/NameAllocator.h"
#include "velox/parse/ExpressionsParser.h"
#include "velox/parse/PlanNodeIdGenerator.h"

namespace facebook::axiom::logical_plan {

class NameMappings;
class PlanBuilder;
class TableFunctionRegistry;

/// A table function call as the caller writes it, before binding: the
/// function's name and the arguments, positional or named. PlanBuilder::
/// tableFunction() binds it to a function of Context::tableFunctions.
struct TableFunctionCall {
  /// An argument of the call: a table or a constant expression.
  struct Argument {
    /// Plans a table argument as a new subtree over the caller's context, each
    /// time it is called. The builder it returns may resolve columns by name
    /// or by ID (see Context::columnsById); the function's plans see it by
    /// name. PlanBuilder::tableFunction() calls it, and destroys it, before
    /// returning, so it may capture references that outlive that call.
    using TablePlanner = std::function<PlanBuilder()>;

    /// The parameter it binds to, or std::nullopt for a positional argument.
    std::optional<std::string> name;

    /// A table argument's planner or a constant argument's expression.
    std::variant<TablePlanner, ExprApi> value;
  };

  /// The function's name, as the call writes it.
  std::string name;

  /// Positional arguments first, then named ones.
  std::vector<Argument> arguments;
};

/// Placeholder SQL parser that always throws. Used as a fallback when SQL
/// parsing is not available.
class ThrowingSqlExpressionsParser : public velox::parse::SqlExpressionsParser {
 public:
  velox::core::ExprPtr parseExpr(const std::string& /*expr*/) override {
    VELOX_USER_FAIL("SQL parsing is not supported");
  }

  std::vector<velox::core::ExprPtr> parseExprs(
      const std::string& /*expr*/) override {
    VELOX_USER_FAIL("SQL parsing is not supported");
  }

  velox::parse::OrderByClause parseOrderByExpr(
      const std::string& /*expr*/) override {
    VELOX_USER_FAIL("SQL parsing is not supported");
  }

  velox::core::AggregateCallExprPtr parseAggregateExpr(
      const std::string& /*expr*/) override {
    VELOX_USER_FAIL("SQL parsing is not supported");
  }

  velox::core::WindowCallExprPtr parseWindowExpr(
      const std::string& /*expr*/) override {
    VELOX_USER_FAIL("SQL parsing is not supported");
  }

  velox::core::ExprPtr parseScalarOrWindowExpr(
      const std::string& /*expr*/) override {
    VELOX_USER_FAIL("SQL parsing is not supported");
  }
};

/// Builds logical plan trees using a fluent API. Supports table scans,
/// filters, projections, aggregations, joins, set operations, sorts, limits,
/// unnest, and table writes.
///
/// Most methods come in two flavors:
///
/// - **SQL-based** — accept SQL expression strings, e.g. "a + b AS c",
///   "sum(x) filter (where y > 0)". Parsed using DuckDB SQL dialect by
///   default. Callers can provide a custom SQL parser via Context.
/// - **ExprApi-based** — accept ExprApi objects built programmatically with
///   Col(), Lit(), DuckSql(), Subquery(), etc. Required for subqueries.
///
/// Example using SQL strings:
///
///   PlanBuilder(ctx)
///     .tableScan("orders")
///     .filter("o_totalprice > 100")
///     .aggregate({"o_custkey"}, {"sum(o_totalprice)"})
///     .build();
///
/// Equivalent using ExprApi:
///
///   PlanBuilder(ctx)
///     .tableScan("orders")
///     .filter(Col("o_totalprice") > 100)
///     .aggregate({Col("o_custkey")}, {DuckSql("sum(o_totalprice)")})
///     .build();
///
/// Share a Context across multiple PlanBuilder instances when building queries
/// with two or more table scans to ensure globally unique plan-node IDs and
/// column names. Set the default connector ID in Context to omit it from
/// individual tableScan calls:
///
///   PlanBuilder::Context ctx(connectorId);
///   auto plan = PlanBuilder(ctx)
///     .tableScan("orders")
///     .innerJoin(
///         PlanBuilder(ctx).tableScan("customers"), "o_custkey = c_custkey")
///     .build();
///
/// Set Context.coercer to a non-null TypeCoercer (e.g.
/// velox::TypeCoercer::defaults() or a dialect coercer) to automatically
/// insert implicit CASTs when expression types don't match
/// (e.g. INTEGER + BIGINT). Set Context.constantEvaluator to enable constant
/// folding, i.e. evaluating constant expressions at plan-build time
/// (e.g. 1 + 2 becomes 3).
///
/// Filter predicates and join conditions must be boolean. Without a coercer,
/// any other type is an error. With one, a type that coerces to boolean, i.e.
/// the UNKNOWN type of a NULL literal, is cast.
class PlanBuilder {
 public:
  /// Shared state across PlanBuilder instances. Pass the same Context to
  /// multiple builders to keep plan-node IDs and column names globally unique.
  struct Context {
    /// Identifies the connector to use when tableScan omits the catalog prefix.
    std::optional<std::string> defaultConnectorId;

    /// Schema to use when tableScan receives a plain table name string.
    std::optional<std::string> defaultSchema;

    /// Parses SQL expression strings. Defaults to DuckDB dialect.
    std::shared_ptr<velox::parse::SqlExpressionsParser> sqlParser;

    /// Generates unique plan-node IDs across all builders sharing this Context.
    std::shared_ptr<velox::core::PlanNodeIdGenerator> planNodeIdGenerator;

    /// Allocates unique internal column names across all builders sharing this
    /// Context.
    std::shared_ptr<NameAllocator> nameAllocator;

    /// Folds constant expressions at plan-build time, or nullptr to leave
    /// them unfolded. See ExprResolver::makeConstantEvaluator.
    ExprResolver::ConstantEvaluator constantEvaluator;

    /// Rewrites function calls during expression resolution, e.g. maps
    /// SQL function names to Velox runtime functions.
    ExprResolver::FunctionRewriteHook hook;

    /// Resolves SQL-invoked (inlined) functions from connectors during
    /// expression resolution. Optional; SQL frontends install it.
    ExprResolver::SqlFunctionResolver sqlFunctionResolver;

    /// Coercion rule set used during planning to resolve function overloads
    /// and special-form result types when argument types don't match
    /// exactly, or nullptr to disable implicit coercions. SQL parsers
    /// override this with their dialect's coercer.
    const velox::TypeCoercer* coercer{nullptr};

    /// Optional transform applied to user-facing column names before they
    /// are matched against the names a connector supplies. SQL dialects with
    /// case-insensitive identifiers set this to a lowercasing function so
    /// that a reference written in any case resolves. Defaults to identity,
    /// leaving names as-is.
    std::function<std::string(const std::string&)> identifierCanonicalizer;

    /// The query's connector context, used to look up tables. Required for
    /// tableScan and tableWrite; plans that reference no tables can leave it
    /// null.
    connector::ConnectorContextPtr connectorContext;

    /// The table functions tableFunction() calls. Null if the caller offers
    /// none. Calling one requires 'constantEvaluator', which folds its
    /// constant arguments.
    std::shared_ptr<const TableFunctionRegistry> tableFunctions;

    /// How a builder resolves an unqualified column reference, Col(x):
    ///  - By name (default): 'x' is a user-visible name, looked up in the
    ///    builder's names, then in the enclosing builder's scope. This is the
    ///    dataframe API.
    ///  - By ID (columnsById): 'x' is a column ID; the caller has bound names
    ///    itself. 'x' resolves to the input column with that ID, else to an
    ///    enclosing builder's column with that ID. A qualified reference is a
    ///    struct field access.
    /// Names are tracked in both modes. A builder's mode never changes; see
    /// byColumnName().
    bool columnsById{false};

    /// The dialect's names for StandardFunctions. The resolver replaces a
    /// StandardCallExpr with a call of the named function. kAnd and kOr take
    /// no name: they resolve to the AND and OR special forms. Without a name
    /// for kNotEqual, a != b resolves to not(equal(a, b)). joinUsing compares
    /// USING columns with kEqual. Nullptr when the dialect names none. Must
    /// outlive the PlanBuilders that use the context.
    const StandardFunctionNames* standardFunctionNames{nullptr};

    /// The dialect's fail function. See ExprResolver's 'failFunction'.
    std::string failFunction;

    explicit Context(
        const std::optional<std::string>& defaultConnectorId = std::nullopt,
        const std::optional<std::string>& defaultSchema = std::nullopt,
        ExprResolver::ConstantEvaluator constantEvaluator = nullptr,
        ExprResolver::FunctionRewriteHook hook = nullptr,
        std::shared_ptr<velox::parse::SqlExpressionsParser> sqlParser =
            std::make_shared<velox::parse::DuckSqlExpressionsParser>(
                velox::parse::ParseOptions{.parseInListAsArray = false}),
        const velox::TypeCoercer* coercer = nullptr)
        : defaultConnectorId{defaultConnectorId},
          defaultSchema{defaultSchema},
          sqlParser{std::move(sqlParser)},
          planNodeIdGenerator{
              std::make_shared<velox::core::PlanNodeIdGenerator>()},
          nameAllocator{std::make_shared<NameAllocator>()},
          constantEvaluator{std::move(constantEvaluator)},
          hook{std::move(hook)},
          coercer{coercer} {}
  };

  /// Resolves a column reference from an outer query scope. Used to support
  /// correlated subqueries where an inner query references columns from the
  /// outer query.
  using Scope = std::function<ExprPtr(
      const std::optional<std::string>& alias,
      const std::string& name)>;

  explicit PlanBuilder(Scope outerScope = nullptr)
      : PlanBuilder{
            Context{},
            /*allowAmbiguousOutputNames=*/false,
            std::move(outerScope)} {}

  /// @param context Shared state for plan-node IDs and column names. Set
  ///     context.coercer to a non-null TypeCoercer to enable implicit
  ///     CASTs for mismatched types.
  /// @param allowAmbiguousOutputNames When true, allows duplicate and empty
  ///     column names within a single operation (project, aggregate, unnest)
  ///     and creates an OutputNode in build() that preserves these ambiguous
  ///     output names. Columns with duplicate names become inaccessible by
  ///     name in subsequent operations, matching Presto semantics. When false,
  ///     duplicate and empty names are rejected and build() produces a
  ///     ProjectNode for renaming (or returns the plan as-is if no renaming
  ///     is needed).
  /// @param outerScope Resolves column references from the enclosing query for
  ///     correlated subqueries.
  explicit PlanBuilder(
      const Context& context,
      bool allowAmbiguousOutputNames = false,
      Scope outerScope = nullptr)
      : context_{context},
        outerScope_{std::move(outerScope)},
        allowAmbiguousOutputNames_{allowAmbiguousOutputNames},
        resolver_{
            context.constantEvaluator,
            context.coercer,
            context.hook,
            context.planNodeIdGenerator,
            context.nameAllocator,
            context.failFunction,
            context.standardFunctionNames,
            context.sqlFunctionResolver} {
    VELOX_CHECK_NOT_NULL(context_.planNodeIdGenerator);
    VELOX_CHECK_NOT_NULL(context_.nameAllocator);
  }

  /// Returns an empty PlanBuilder that shares this builder's context, to build
  /// another input of the same plan, e.g. a join's build side. The two
  /// builders' plans get distinct plan-node ids and column names.
  PlanBuilder newPlan() const {
    return PlanBuilder{context_, allowAmbiguousOutputNames_};
  }

  /// Starts the plan with 'call': binds it to a function of
  /// Context::tableFunctions (see TableFunctionArguments) and adds the plan
  /// the function expands to, with its output columns. Must be the first node
  /// in the plan.
  ///
  /// Folds each constant argument to a literal with Context::constantEvaluator.
  /// Throws a user error if an argument reads a column or does not fold, e.g.
  /// because it calls a non-deterministic function or its evaluation fails.
  PlanBuilder& tableFunction(TableFunctionCall call);

  /// Adds a leaf Values node producing literal rows. Must be the first node
  /// in the plan.
  PlanBuilder& values(
      const velox::RowTypePtr& rowType,
      std::vector<velox::Variant> rows);

  /// Adds a leaf Values node producing no rows. Must be the first node in the
  /// plan.
  PlanBuilder& emptyValues(const velox::RowTypePtr& rowType) {
    return values(rowType, std::vector<velox::Variant>{});
  }

  /// @overload Takes pre-built RowVectors.
  PlanBuilder& values(const std::vector<velox::RowVectorPtr>& values);

  /// @overload Takes one pre-built RowVector.
  PlanBuilder& values(const velox::RowVectorPtr& values) {
    return this->values(std::vector<velox::RowVectorPtr>{values});
  }

  /// @overload Takes column names and per-row expressions.
  PlanBuilder& values(
      const std::vector<std::string>& names,
      const std::vector<std::vector<ExprApi>>& values) {
    return addValues(&names, values);
  }

  /// @overload Takes per-row expressions. The columns have no names: a later
  /// node can read them only by position, e.g. after a rename.
  PlanBuilder& values(const std::vector<std::vector<ExprApi>>& values) {
    return addValues(nullptr, values);
  }

  /// @overload Takes column names and per-row SQL strings.
  PlanBuilder& values(
      const std::vector<std::string>& names,
      const std::vector<std::vector<std::string>>& values) {
    std::vector<std::vector<ExprApi>> exprs;
    exprs.reserve(values.size());
    for (const auto& expr : values) {
      exprs.emplace_back(parse(expr));
    }
    return this->values(names, exprs);
  }

  /// Equivalent to SELECT col1, col2,.. FROM <tableName>.
  /// Adds a leaf TableScan node reading specified columns from a table.
  PlanBuilder& tableScan(
      const std::string& connectorId,
      const std::string& schemaName,
      const std::string& tableName,
      const std::vector<std::string>& columnNames);

  /// @overload Uses the default connector ID from Context.
  PlanBuilder& tableScan(
      const std::string& schemaName,
      const std::string& tableName,
      const std::vector<std::string>& columnNames);

  /// @overload Uses the default connector ID and schema from Context.
  PlanBuilder& tableScan(
      const std::string& tableName,
      const std::vector<std::string>& columnNames);

  PlanBuilder& tableScan(
      const char* tableName,
      std::initializer_list<const char*> columnNames) {
    return tableScan(
        tableName,
        std::vector<std::string>{columnNames.begin(), columnNames.end()});
  }

  /// Equivalent to SELECT * FROM <tableName>.
  PlanBuilder& tableScan(
      const std::string& connectorId,
      const std::string& schemaName,
      const std::string& tableName,
      bool includeHiddenColumns = false);

  /// @overload Uses the default connector ID from Context.
  PlanBuilder& tableScan(
      const std::string& schemaName,
      const std::string& tableName,
      bool includeHiddenColumns = false);

  /// @overload Uses the default connector ID and schema from Context.
  PlanBuilder& tableScan(
      const std::string& tableName,
      bool includeHiddenColumns = false);

  class GraphMatchBuilder;

  /// Starts a leaf GraphMatch node that matches path patterns against
  /// 'graph'. Add patterns, a condition and outputs to the returned builder,
  /// then call its endGraphMatch() to continue with this builder. Must be the
  /// first node in the plan. Defined in GraphMatchBuilder.h.
  GraphMatchBuilder startGraphMatch(PropertyGraphPtr graph);

  /// Removes hidden columns (e.g. $row_id) from the output.
  PlanBuilder& dropHiddenColumns();

  /// Keeps the output columns at 'positions', in that order. The columns keep
  /// their names, and a name that resolves to no column, because it names
  /// several, still resolves to none.
  PlanBuilder& keepColumns(const std::vector<size_t>& positions);

  /// Equivalent to SELECT * FROM t1, t2, t3...
  ///
  /// Shortcut for
  ///
  ///   builder
  ///     .tableScan(t1)
  ///     .crossJoin(builder.newPlan().tableScan(t2))
  ///     .crossJoin(builder.newPlan().tableScan(t3))
  ///     ...
  ///     .build();
  PlanBuilder& from(const std::vector<std::string>& tableNames);

  /// Adds a Filter node that keeps only rows matching the predicate.
  PlanBuilder& filter(const std::string& predicate);

  /// @overload Takes an ExprApi predicate.
  PlanBuilder& filter(const ExprApi& predicate);

  /// Adds a Project node that computes new columns, replacing the current
  /// output, hidden columns included. Use 'with' to append columns instead.
  PlanBuilder& project(const std::vector<std::string>& projections) {
    return project(parse(projections));
  }

  PlanBuilder& project(std::initializer_list<std::string> projections) {
    return project(std::vector<std::string>{projections});
  }

  PlanBuilder& project(const std::vector<ExprApi>& projections);

  PlanBuilder& project(std::initializer_list<ExprApi> projections) {
    return project(std::vector<ExprApi>{projections});
  }

  /// Similar to 'project', but the output also has the input's hidden columns,
  /// after 'projections', so steps above can still refer to them by name. They
  /// stay hidden. A projection that reads a hidden column as is outputs it as
  /// a visible column instead. A projection whose name, qualified or not, is
  /// also a hidden column's name takes precedence: that hidden column is
  /// dropped. So is a hidden column with no name, such as one whose name two
  /// joined inputs share.
  PlanBuilder& projectWithHiddenColumns(
      const std::vector<ExprApi>& projections);

  /// An alias for 'project'.
  PlanBuilder& map(const std::vector<std::string>& projections) {
    return project(projections);
  }

  PlanBuilder& map(std::initializer_list<std::string> projections) {
    return map(std::vector<std::string>{projections});
  }

  PlanBuilder& map(const std::vector<ExprApi>& projections) {
    return project(projections);
  }

  PlanBuilder& map(std::initializer_list<ExprApi> projections) {
    return map(std::vector<ExprApi>{projections});
  }

  /// Similar to 'project', but appends 'projections' to the existing columns.
  PlanBuilder& with(const std::vector<std::string>& projections) {
    return with(parse(projections));
  }

  PlanBuilder& with(std::initializer_list<std::string> projections) {
    return with(std::vector<std::string>{projections});
  }

  PlanBuilder& with(const std::vector<ExprApi>& projections);

  PlanBuilder& with(std::initializer_list<ExprApi> projections) {
    return with(std::vector<ExprApi>{projections});
  }

  /// Adds an Aggregate node with the specified grouping keys and aggregate
  /// functions.
  PlanBuilder& aggregate(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates);

  PlanBuilder& aggregate(
      std::initializer_list<std::string> groupingKeys,
      std::initializer_list<std::string> aggregates) {
    return aggregate(
        std::vector<std::string>(groupingKeys),
        std::vector<std::string>(aggregates));
  }

  /// Aggregate expressions carry options (DISTINCT, FILTER, ORDER BY) via
  /// AggregateCallExpr in the IExpr tree.
  PlanBuilder& aggregate(
      const std::vector<ExprApi>& groupingKeys,
      const std::vector<ExprApi>& aggregates);

  /// Builds an aggregate node with SQL GROUPING SETS semantics.
  PlanBuilder& aggregate(
      const std::vector<ExprApi>& groupingKeys,
      const std::vector<std::vector<int32_t>>& groupingSets,
      const std::vector<ExprApi>& aggregates,
      const std::string& groupingSetIndexName);

  /// Aggregate with grouping sets, extracting unique keys from the sets.
  PlanBuilder& aggregate(
      const std::vector<std::vector<ExprApi>>& groupingSets,
      const std::vector<ExprApi>& aggregates,
      const std::string& groupingSetIndexName);

  /// Convenience overload that parses SQL strings.
  PlanBuilder& aggregate(
      const std::vector<std::vector<std::string>>& groupingSets,
      const std::vector<std::string>& aggregates,
      const std::string& groupingSetIndexName);

  /// Convenience overload with index-based grouping sets from SQL strings.
  PlanBuilder& aggregate(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::vector<int32_t>>& groupingSets,
      const std::vector<std::string>& aggregates,
      const std::string& groupingSetIndexName);

  /// ROLLUP convenience API. Expands ROLLUP(a, b, c) to grouping sets:
  /// [[0,1,2], [0,1], [0], []]
  PlanBuilder& rollup(
      const std::vector<ExprApi>& groupingKeys,
      const std::vector<ExprApi>& aggregates,
      const std::string& groupingSetIndexName);

  PlanBuilder& rollup(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates,
      const std::string& groupingSetIndexName);

  /// CUBE convenience API. Expands CUBE(a, b) to grouping sets:
  /// [[0,1], [0], [1], []]
  /// Supports at most 30 grouping keys (2^30 grouping sets).
  PlanBuilder& cube(
      const std::vector<ExprApi>& groupingKeys,
      const std::vector<ExprApi>& aggregates,
      const std::string& groupingSetIndexName);

  PlanBuilder& cube(
      const std::vector<std::string>& groupingKeys,
      const std::vector<std::string>& aggregates,
      const std::string& groupingSetIndexName);

  /// Adds an Aggregate node that deduplicates rows on all output columns.
  PlanBuilder& distinct();

  /// Starts or continues the plan with an Unnest node. Takes the expressions to
  /// unnest as SQL and uses auto-generated names for the unnested columns.
  ///
  /// Examples, where column 'a' of 't' is an array:
  ///
  ///     PlanBuilder().unnest({"array[1, 2, 3]"}).build();
  ///
  ///     PlanBuilder(context).tableScan("t").unnest({"a"}).build();
  ///
  /// @param unnestExprs Arrays or maps to unnest. An Unnest that starts the
  /// plan takes constant expressions; one that continues it may read the
  /// input's columns, which it replicates for each element.
  /// @param ordinality If set, adds an ordinality column. Must be created
  /// using the Ordinality() factory function. Use Ordinality().as("name") to
  /// specify a custom alias.
  PlanBuilder& unnest(
      const std::vector<std::string>& unnestExprs,
      const std::optional<ExprApi>& ordinality = std::nullopt) {
    return unnest(parse(unnestExprs), ordinality);
  }

  /// Same as the version above, but takes the expressions to unnest as
  /// ExprApi, where ExprApi::unnestAs names the unnested columns.
  ///
  /// Examples, where column 'a' of 't' is an array:
  ///
  ///     PlanBuilder()
  ///       .unnest({Lit(Variant::array({1, 2, 3})).unnestAs("x")})
  ///       .build();
  ///
  ///     PlanBuilder(context)
  ///       .tableScan("t")
  ///       .unnest({Col("a").unnestAs("x")}, Ordinality().as("i"))
  ///       .build();
  ///
  /// The second has the columns of 't', then 'x' and 'i'. Ordinality counts
  /// from 1. A row of 't' with a = [10, 20] becomes two rows:
  ///   - x = 10, i = 1
  ///   - x = 20, i = 2
  /// A row with an empty array produces no rows.
  PlanBuilder& unnest(
      const std::vector<ExprApi>& unnestExprs,
      const std::optional<ExprApi>& ordinality = std::nullopt) {
    return unnest(unnestExprs, ordinality, std::nullopt, {});
  }

  /// Mirrors SQL's UNNEST(...) AS u(c1, c2, ...): 'alias' names the relation
  /// (u), and 'unnestAliases' name the unnested columns (c1, c2, ...) in order
  /// across all expressions. How many columns an expression produces depends on
  /// its type (one for an array, two for a map), which a caller such as a SQL
  /// parser does not know before PlanBuilder resolves it. Callers that know it
  /// name each expression's columns with ExprApi::unnestAs instead.
  ///
  /// Examples, where column 'a' of 't' is an array and 'm' a map:
  ///
  ///     PlanBuilder(context)
  ///       .tableScan("t")
  ///       .unnest({Col("a"), Col("m")}, std::nullopt, "u", {"x", "k", "v"})
  ///       .build();
  ///
  ///     PlanBuilder(context)
  ///       .tableScan("t")
  ///       .unnest({Col("a")}, Ordinality(), "u", {"x", "n"})
  ///       .build();
  ///
  /// The first is SQL's `FROM t CROSS JOIN UNNEST(a, m) AS u(x, k, v)`: the
  /// array gives 'x', the map 'k' and 'v', each also readable as 'u.x', 'u.k'
  /// and 'u.v'. The second is `FROM t CROSS JOIN UNNEST(a) WITH ORDINALITY AS
  /// u(x, n)`: the list names the element 'x', then the ordinality column 'n'.
  ///
  /// @param unnestExprs Arrays or maps to unnest. With 'unnestAliases', none
  /// may name its columns with ExprApi::unnestAs.
  /// @param ordinality If set, adds an ordinality column. Must be created
  /// using the Ordinality() factory function.
  /// @param alias Optional alias for the relation produced by unnest. Required
  /// with 'unnestAliases'.
  /// @param unnestAliases Names of the unnested columns, then of the
  /// ordinality column if there is one, which then must not have its own
  /// alias; or empty to generate the names.
  PlanBuilder& unnest(
      const std::vector<ExprApi>& unnestExprs,
      const std::optional<ExprApi>& ordinality,
      const std::optional<std::string>& alias,
      const std::vector<std::string>& unnestAliases);

  /// Joins the current plan (left) with the 'right' plan on the given
  /// condition. Pass a separate PlanBuilder for the right side. 'hints' say how
  /// the join moves rows (see JoinNode).
  PlanBuilder& join(
      const PlanBuilder& right,
      const std::string& condition,
      JoinType joinType,
      std::vector<std::pair<std::string, std::string>> hints = {});

  /// @overload Takes an optional ExprApi condition. Pass std::nullopt for
  /// cross joins.
  PlanBuilder& join(
      const PlanBuilder& right,
      const std::optional<ExprApi>& condition,
      JoinType joinType,
      std::vector<std::pair<std::string, std::string>> hints = {});

  /// Joins the current plan with 'right' on 'condition', as join() with
  /// JoinType::kInner.
  PlanBuilder& innerJoin(
      const PlanBuilder& right,
      const std::string& condition,
      std::vector<std::pair<std::string, std::string>> hints = {}) {
    return join(right, condition, JoinType::kInner, std::move(hints));
  }

  /// @overload Takes the condition as an expression.
  PlanBuilder& innerJoin(
      const PlanBuilder& right,
      const ExprApi& condition,
      std::vector<std::pair<std::string, std::string>> hints = {}) {
    return join(right, condition, JoinType::kInner, std::move(hints));
  }

  /// Joins the current plan with 'right' on 'condition', as join() with
  /// JoinType::kLeft.
  PlanBuilder& leftJoin(
      const PlanBuilder& right,
      const std::string& condition,
      std::vector<std::pair<std::string, std::string>> hints = {}) {
    return join(right, condition, JoinType::kLeft, std::move(hints));
  }

  /// @overload Takes the condition as an expression.
  PlanBuilder& leftJoin(
      const PlanBuilder& right,
      const ExprApi& condition,
      std::vector<std::pair<std::string, std::string>> hints = {}) {
    return join(right, condition, JoinType::kLeft, std::move(hints));
  }

  /// Lateral (dependent) join: the 'right' plan may reference the left's
  /// columns. Build 'right' with this builder's scope as its outer scope (see
  /// the 'outerScope' constructor argument). Only kInner and kLeft are allowed.
  PlanBuilder& lateralJoin(
      const PlanBuilder& right,
      const std::string& condition,
      JoinType joinType);

  /// @overload Takes an optional ExprApi condition. Pass std::nullopt for
  /// CROSS JOIN LATERAL.
  PlanBuilder& lateralJoin(
      const PlanBuilder& right,
      const std::optional<ExprApi>& condition,
      JoinType joinType);

  /// Joins using named columns (SQL JOIN USING semantics). Produces a single
  /// copy of each USING column in the output followed by non-USING columns from
  /// both sides in their original order. For FULL OUTER joins, USING columns
  /// are coalesced. 'columns' must be non-empty, must not repeat a name, and
  /// each name must be an output of both inputs.
  PlanBuilder& joinUsing(
      const PlanBuilder& right,
      const std::vector<std::string>& columns,
      JoinType joinType);

  /// Specifies a vector search join (see VectorSearchNode). Column names are
  /// the user-facing names of the input they belong to.
  struct VectorSearch {
    /// The probe's ARRAY(REAL) embedding column.
    std::string probeEmbedding;

    /// The build's ARRAY(REAL) embedding column.
    std::string buildEmbedding;

    /// How the search compares embeddings.
    velox::common::vectorindex::VectorIndexMetric metric{
        velox::common::vectorindex::VectorIndexMetric::kCosine};

    /// The number of build rows to find for each probe row.
    int64_t k{1};

    /// Names the output column with each match's score. Unset: the output has
    /// no score.
    std::optional<std::string> scoreName;

    /// How much of the index the search reads (see VectorSearchNode).
    std::vector<std::pair<std::string, std::string>> hints;
  };

  /// Adds a vector search join of the current plan, the probe side, with
  /// 'build', the build side. The output has the probe columns, the build
  /// columns, then the score column.
  /// @param condition The condition a build row must satisfy to match a probe
  /// row, over the columns of both, as SQL. Empty: every build row satisfies
  /// it.
  /// @param joinType kInner or kLeft.
  PlanBuilder& vectorSearch(
      const PlanBuilder& build,
      const std::string& condition,
      JoinType joinType,
      const VectorSearch& search);

  /// Like the above, with the condition as an expression.
  PlanBuilder& vectorSearch(
      const PlanBuilder& build,
      const std::optional<ExprApi>& condition,
      JoinType joinType,
      const VectorSearch& search);

  /// Adds a cross join (cartesian product) with the 'right' plan.
  PlanBuilder& crossJoin(const PlanBuilder& right) {
    return join(right, /* condition */ std::nullopt, JoinType::kInner);
  }

  /// Adds a UNION ALL set operation combining this plan with 'other'.
  PlanBuilder& unionAll(const PlanBuilder& other);

  /// Adds an INTERSECT set operation.
  PlanBuilder& intersect(const PlanBuilder& other);

  /// Adds an EXCEPT set operation.
  PlanBuilder& except(const PlanBuilder& other);

  /// Adds a set operation of the given type with a single other input.
  PlanBuilder& setOperation(SetOperation op, const PlanBuilder& other);

  /// @overload Combines multiple inputs.
  PlanBuilder& setOperation(
      SetOperation op,
      const std::vector<PlanBuilder>& inputs);

  /// Adds a Sort node ordering rows by the given keys.
  PlanBuilder& sort(const std::vector<std::string>& sortingKeys);

  /// @overload Takes typed SortKey objects for explicit sort direction.
  PlanBuilder& sort(const std::vector<SortKey>& sortingKeys);

  /// An alias for 'sort'.
  PlanBuilder& orderBy(const std::vector<std::string>& sortingKeys) {
    return sort(sortingKeys);
  }

  /// Adds a Limit node returning at most 'count' rows.
  PlanBuilder& limit(int64_t count) {
    return limit(0, count);
  }

  /// @overload Skips 'offset' rows, then returns at most 'count' rows.
  PlanBuilder& limit(int64_t offset, int64_t count);

  /// Adds an Offset node that skips the first 'offset' rows.
  PlanBuilder& offset(int64_t offset);

  /// Adds a TableWrite node that writes the current plan's output into the
  /// specified table.
  PlanBuilder& tableWrite(
      std::string connectorId,
      std::string schemaName,
      std::string tableName,
      WriteKind kind,
      std::vector<std::string> columnNames,
      const std::vector<ExprApi>& columnExprs,
      folly::F14FastMap<std::string, std::string> options = {});

  // A convenience method taking std::initializer_list<std::string> for
  // 'columnExprs'.
  PlanBuilder& tableWrite(
      std::string connectorId,
      std::string schemaName,
      std::string tableName,
      WriteKind kind,
      std::vector<std::string> columnNames,
      std::initializer_list<std::string> columnExprs,
      folly::F14FastMap<std::string, std::string> options = {}) {
    return tableWrite(
        std::move(connectorId),
        std::move(schemaName),
        std::move(tableName),
        kind,
        std::move(columnNames),
        std::vector<std::string>{columnExprs},
        std::move(options));
  }

  // A convenience method taking std::vector<std::string> for 'columnExprs'.
  PlanBuilder& tableWrite(
      std::string connectorId,
      std::string schemaName,
      std::string tableName,
      WriteKind kind,
      std::vector<std::string> columnNames,
      const std::vector<std::string>& columnExprs,
      folly::F14FastMap<std::string, std::string> options = {}) {
    return tableWrite(
        std::move(connectorId),
        std::move(schemaName),
        std::move(tableName),
        kind,
        std::move(columnNames),
        parse(columnExprs),
        std::move(options));
  }

  // A shortcut for calling tableWrite with the default connector ID and schema.
  PlanBuilder& tableWrite(
      std::string tableName,
      WriteKind kind,
      std::vector<std::string> columnNames,
      const std::initializer_list<std::string>& columnExprs,
      folly::F14FastMap<std::string, std::string> options = {}) {
    VELOX_USER_CHECK(context_.defaultConnectorId.has_value());
    VELOX_USER_CHECK(context_.defaultSchema.has_value());
    return tableWrite(
        context_.defaultConnectorId.value(),
        context_.defaultSchema.value(),
        std::move(tableName),
        kind,
        std::move(columnNames),
        std::vector<std::string>{columnExprs},
        std::move(options));
  }

  // A shortcut for calling tableWrite with the default connector ID and schema.
  PlanBuilder& tableWrite(
      std::string tableName,
      WriteKind kind,
      std::vector<std::string> columnNames,
      const std::vector<std::string>& columnExprs,
      folly::F14FastMap<std::string, std::string> options = {}) {
    VELOX_USER_CHECK(context_.defaultConnectorId.has_value());
    VELOX_USER_CHECK(context_.defaultSchema.has_value());
    return tableWrite(
        context_.defaultConnectorId.value(),
        context_.defaultSchema.value(),
        std::move(tableName),
        kind,
        std::move(columnNames),
        parse(columnExprs),
        std::move(options));
  }

  /// A shortcut for calling tableWrite with the default connector ID and
  /// schema. 'columnExprs' are simple references to the input columns. The
  /// number of 'columnNames' must match the number of input columns.
  PlanBuilder& tableWrite(
      std::string tableName,
      WriteKind kind,
      std::vector<std::string> columnNames,
      folly::F14FastMap<std::string, std::string> options = {});

  /// Adds a TableWrite node that deletes the rows produced by the input from
  /// 'tableName'.
  PlanBuilder& tableDelete(
      std::string connectorId,
      std::string schemaName,
      std::string tableName);

  /// @overload Uses the default connector ID and schema.
  PlanBuilder& tableDelete(std::string tableName);

  /// Adds a Sample node that passes each row with the given probability.
  PlanBuilder& sample(double percentage, SampleNode::SampleMethod sampleMethod);

  /// @overload Takes a dynamic percentage expression.
  PlanBuilder& sample(
      const ExprApi& percentage,
      SampleNode::SampleMethod sampleMethod);

  /// Adds an Observe node named 'name' that computes 'aggregates' over the
  /// input and 'values' over the aggregates' results, which the values read
  /// by the aggregates' aliases. Each value must have an alias. For example,
  /// observe("stats", {"sum(x) AS total", "count(1) AS n"}, {"total / n AS
  /// average"}).
  PlanBuilder& observe(
      std::string_view name,
      const std::vector<std::string>& aggregates,
      const std::vector<std::string>& values);

  /// @overload
  PlanBuilder& observe(
      std::string_view name,
      std::initializer_list<std::string> aggregates,
      std::initializer_list<std::string> values) {
    return observe(
        name,
        std::vector<std::string>(aggregates),
        std::vector<std::string>(values));
  }

  /// @overload
  PlanBuilder& observe(
      std::string_view name,
      const std::vector<ExprApi>& aggregates,
      const std::vector<ExprApi>& values);

  /// Assigns a relation alias, enabling qualified column references like
  /// "alias.column" in subsequent operations.
  PlanBuilder& as(std::string_view alias);

  /// Drops the relation aliases of this builder's own columns, so
  /// "alias.column" no longer resolves against them. An enclosing query's
  /// aliases still resolve through the outer scope. A column that was
  /// reachable only through an alias, because its unqualified name was
  /// ambiguous, becomes unreferenceable.
  PlanBuilder& clearAliases();

  /// Captures the current name-resolution scope into 'scope' so it can be
  /// passed to an inner PlanBuilder for correlated subqueries.
  ///
  /// Example:
  ///
  ///   PlanBuilder::Scope scope;
  ///   auto plan = PlanBuilder(ctx)
  ///     .tableScan("orders")
  ///     .as("o")
  ///     .captureScope(scope)
  ///     .filter(Col("totalprice") >
  ///       Subquery(PlanBuilder(ctx, false, scope)
  ///         .tableScan("thresholds")
  ///         .as("t")
  ///         .filter("o.custkey = t.custkey")
  ///         .aggregate({}, {"max(threshold)"})
  ///         .build()))
  ///     .build();
  PlanBuilder& captureScope(Scope& scope) {
    scope = [this](const auto& alias, const auto& name) {
      return resolveInputName(alias, name);
    };

    return *this;
  }

  /// Returns true if the builder resolves column references by ID (see
  /// Context::columnsById).
  bool columnsById() const {
    return context_.columnsById;
  }

  /// Returns a Scope that resolves column names against this builder's output.
  Scope scope() const {
    return [this](const auto& alias, const auto& name) {
      return resolveInputName(alias, name);
    };
  }

  /// Returns the names of this builder's output columns, or nullptr before
  /// the first node.
  const NameMappings* outputMapping() const {
    return outputMapping_.get();
  }

  /// Returns a builder over the same plan and names that resolves column
  /// references by name (see Context::columnsById), to hand a plan built by
  /// ID to code that composes plans by name. This builder is unchanged.
  PlanBuilder byColumnName() const;

  /// Returns a builder over the same plan and names that resolves column
  /// references by ID. Takes back a plan that code composing by name returned.
  /// This builder is unchanged.
  PlanBuilder byColumnId() const;

  /// Returns the number of output columns.
  size_t numOutput() const;

  /// Returns the names of the output columns. Returns std::nullopt for
  /// anonymous columns.
  /// @param includeHiddenColumns Whether to include hidden columns.
  std::vector<std::optional<std::string>> outputNames(
      bool includeHiddenColumns = true) const;

  /// Returns the types of the output columns. 1:1 with outputNames().
  std::vector<velox::TypePtr> outputTypes() const;

  /// Represents a resolvable output column name.
  struct OutputColumnName {
    /// Table alias for disambiguation. Nullopt if the column is unambiguously
    /// resolvable by name alone.
    std::optional<std::string> alias;

    /// Name used to resolve the column.
    std::string name;

    /// User-visible output name when it differs from 'name'.
    std::optional<std::string> userName;

    /// Returns the user-visible output name.
    const std::string& outputName() const {
      return userName.has_value() ? *userName : name;
    }

    /// Returns a column reference expression that resolves unambiguously.
    ExprApi toCol() const;

    bool operator==(const OutputColumnName&) const = default;
  };

  /// Returns resolvable names for the output columns. Assigns unique names for
  /// anonymous columns and for ambiguous columns without relation aliases.
  /// Uses fully qualified names for ambiguous columns with relation aliases.
  /// @param includeHiddenColumns Whether to include hidden columns.
  /// @param alias Optional alias to filter output columns. If specified,
  /// returns a subset of columns accessible with the specified alias.
  std::vector<OutputColumnName> findOrAssignOutputNames(
      bool includeHiddenColumns = false,
      const std::optional<std::string>& alias = std::nullopt) const;

  /// Returns the resolvable name of the output column at the given index.
  /// Assigns a unique name if the column is anonymous or ambiguous without a
  /// relation alias. Includes the relation alias when available.
  OutputColumnName findOrAssignOutputNameAt(size_t index) const;

  /// Returns the current plan node as-is.
  LogicalPlanNodePtr planNode() const {
    VELOX_USER_CHECK_NOT_NULL(node_);
    return node_;
  }

  /// Captures the current plan node into 'node' so a test can grab a
  /// pointer to a specific node at the point it is built, instead of
  /// reaching it later by walking inputs() by index. The captured
  /// pointer remains valid as long as the resulting plan does.
  ///
  /// Example:
  ///
  ///   const lp::LogicalPlanNode* filter = nullptr;
  ///   auto plan = PlanBuilder(ctx)
  ///     .tableScan("orders")
  ///     .filter("a > 0")
  ///     .capturePlanNode(&filter)
  ///     .aggregate({"a"}, {"sum(b)"})
  ///     .build();
  PlanBuilder& capturePlanNode(const LogicalPlanNode** node) {
    VELOX_USER_CHECK_NOT_NULL(node);
    VELOX_USER_CHECK_NOT_NULL(node_);
    *node = node_.get();
    return *this;
  }

  /// Wraps the current plan (treated as the anchor) and the provided step
  /// plan in a FixedPointNode named `name` that runs as a recursive CTE (see
  /// FixedPointNode::recursiveCte). The step must contain at least one
  /// RecursiveReferenceNode named `name`, and anchor and step must produce
  /// equivalent schemas.
  PlanBuilder& recursiveCte(std::string_view name, const PlanBuilder& step);

  /// Wraps the current plan (treated as the anchor) and the step in a
  /// FixedPointNode named `name` that replaces its state `numIterations` times
  /// (see FixedPointNode::iterate). `keyColumns` name the anchor's columns that
  /// form a key of the state, or are empty. The step must give the same result
  /// whatever order it reads the state's rows in (see FixedPointNode).
  PlanBuilder& iterate(
      std::string_view name,
      const PlanBuilder& step,
      int32_t numIterations,
      const std::vector<std::string>& keyColumns);

  /// Wraps the current plan (treated as the anchor), the step and the
  /// convergence plans in a FixedPointNode named `name` that replaces its state
  /// each iteration until the convergence is true (see
  /// FixedPointNode::iterateUntil). `keyColumns` name the anchor's columns that
  /// form a key of the state, or are empty. The step and the convergence must
  /// give the same result whatever order they read the state's rows in (see
  /// FixedPointNode).
  PlanBuilder& iterateUntil(
      std::string_view name,
      const PlanBuilder& step,
      const PlanBuilder& convergence,
      int32_t maxIterations,
      bool failAtBound,
      const std::vector<std::string>& keyColumns);

  /// Reads the state of the enclosing FixedPointNode named `name`: the
  /// anchor's rows on the first iteration, the previous iteration's result
  /// after that. Creates a RecursiveReferenceNode leaf. `anchor` supplies only
  /// the state's schema and name resolution; each column id is reallocated so
  /// multiple reads within one plan compare as distinct. Must be the first
  /// call on a fresh builder.
  PlanBuilder& fixedPointState(
      const std::string& name,
      const PlanBuilder& anchor);

  /// Builds the plan using user-specified names for output columns.
  /// When allowAmbiguousOutputNames is true, creates an OutputNode at the root
  /// that supports duplicate and empty names. Otherwise, creates a ProjectNode
  /// for renaming (or returns the plan as-is if no renaming is needed).
  ///
  /// 'displayNames[i]', when set, overrides the default name of the i-th
  /// output column in the root OutputNode. 'std::nullopt' entries and entries
  /// past the end of the vector fall back to the default naming. Only
  /// permitted when build produces an OutputNode.
  LogicalPlanNodePtr build(
      const std::vector<std::optional<std::string>>& displayNames = {});

 private:
  // Builds an OutputNode that preserves duplicate and empty output names.
  LogicalPlanNodePtr buildOutputNode(
      const std::vector<std::optional<std::string>>& displayNames);

  // Builds a ProjectNode to rename output columns to user-specified names.
  // Returns the plan as-is if no renaming is needed.
  LogicalPlanNodePtr buildRenameProject();

  // Stores resolved internal IDs for a USING column from both sides of the
  // join.
  struct UsingColumn {
    std::string name;
    std::string leftId;
    std::string rightId;

    // Returns true if the given internal ID matches either side of any USING
    // column.
    static bool containsId(
        const std::vector<UsingColumn>& usingColumns,
        const std::string& id) {
      for (const auto& column : usingColumns) {
        if (id == column.leftId || id == column.rightId) {
          return true;
        }
      }
      return false;
    }
  };

  // Computes the common supertype for each pair of USING columns from the left
  // and right sides of a join. Returns nullptr for columns that already match.
  std::vector<velox::TypePtr> computeCommonTypes(
      const std::vector<UsingColumn>& usingColumns,
      const velox::RowTypePtr& leftType,
      const velox::RowTypePtr& rightType);

  // Adds a projection to deduplicate USING columns after a join. Emits a
  // single copy of each USING column followed by all non-USING columns.
  void addJoinUsingProjection(
      const std::vector<UsingColumn>& usingColumns,
      JoinType joinType,
      const std::vector<velox::TypePtr>& commonTypes);

  // Shared implementation for both setOperation overloads. Applies type
  // coercions if enabled, creates the SetNode, and builds the output mapping
  // from 'firstBranchMapping' (the left branch's, whose names the set operation
  // adopts).
  void setOperationImpl(
      SetOperation op,
      std::vector<LogicalPlanNodePtr> nodes,
      const std::shared_ptr<NameMappings>& firstBranchMapping);

  // Adds a cast projection to each set-operation branch whose column types
  // differ from the common target type. A coerced column gets a fresh id so no
  // id denotes two types.
  void coerceSetInputs(std::vector<LogicalPlanNodePtr>& nodes);

  std::string nextId() {
    return context_.planNodeIdGenerator->next();
  }

  std::string newName(const std::string& hint);

  ExprPtr resolveInputName(
      const std::optional<std::string>& alias,
      const std::string& name) const;

  ExprPtr resolveScalarTypes(const velox::core::ExprPtr& expr) const;

  AggregateExprPtr resolveAggregateTypes(
      const velox::core::ExprPtr& expr) const;

  WindowExprPtr resolveWindowTypes(
      const velox::core::WindowCallExpr& windowCallExpr) const;

  std::vector<ExprApi> parse(const std::vector<std::string>& exprs);

  // Adds a Values node. 'names' is nullptr for columns without names.
  PlanBuilder& addValues(
      const std::vector<std::string>* names,
      const std::vector<std::vector<ExprApi>>& values);

  void resolveProjections(
      const std::vector<ExprApi>& projections,
      std::vector<std::string>& outputNames,
      std::vector<ExprPtr>& exprs,
      NameMappings& mappings);

  // Adds a Project node computing 'projections', followed by the input's
  // hidden columns if 'keepHiddenColumns'. See projectWithHiddenColumns.
  PlanBuilder& addProject(
      const std::vector<ExprApi>& projections,
      bool keepHiddenColumns);

  void resolveAggregates(
      const std::vector<ExprApi>& aggregates,
      std::vector<std::string>& outputNames,
      std::vector<AggregateExprPtr>& exprs,
      NameMappings& mappings);

  // Returns the metadata of 'connectorId' from the connector context. Throws if
  // there is no context.
  std::shared_ptr<connector::ConnectorMetadata> findMetadata(
      const std::string& connectorId) const;

  // Returns a builder over the same plan and names that resolves column
  // references by ID if 'columnsById', else by name.
  PlanBuilder withColumnsById(bool columnsById) const;

  // Returns the name that resolves the output column at 'index', assigning
  // one if the column has none or an ambiguous one.
  OutputColumnName findOrAssignResolutionNameAt(size_t index) const;

  // Shared state this builder was created with. See Context.
  const Context context_;

  // Resolves column references from the enclosing query for correlated
  // subqueries. Null for top-level queries.
  Scope outerScope_;

  const bool allowAmbiguousOutputNames_;

  // Root of the plan tree built so far. Null before the first leaf node
  // (values or tableScan) is added.
  LogicalPlanNodePtr node_;

  // Maps user-visible column names to auto-generated internal IDs.
  std::shared_ptr<NameMappings> outputMapping_;

  // Resolves and type-checks scalar and aggregate expressions.
  ExprResolver resolver_;
};

} // namespace facebook::axiom::logical_plan
