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

#include <folly/container/F14Map.h>
#include "axiom/connectors/ConnectorSession.h"
#include "axiom/logical_plan/DdlStatement.h"
#include "axiom/logical_plan/PlanBuilder.h"
#include "axiom/spark_connect/SparkPlanVisitor.h"
#include "axiom/spark_connect/third-party/protos/relations.grpc.pb.h" // @manual=fbcode//axiom/spark_connect/third-party/protos:spark_connect_proto-cpp

namespace facebook::axiom::logical_plan {
class AggregateCalls;
} // namespace facebook::axiom::logical_plan

namespace axiom::spark_connect {

/// Converts a Spark Connect plan into an Axiom logical plan.
///
/// Builds the plan with a PlanBuilder that resolves columns by ID, and binds
/// Spark column references to column IDs itself:
///  - col("x") names a column of the current input.
///  - df["x"] carries the plan ID of 'df'. It names the column 'df' output as
///    'x', which must still be in the current input.
///  - col("t.x") names the column 't' output as 'x', where 't' is a
///    DataFrame alias or a table name.
///
/// Usage:
///
///   SparkToAxiom converter(
///       catalog, schema, pool, pythonEnvironmentUri, ansiEnabled,
///       tableFunctions, constantEvaluator);
///   SparkPlanVisitorContext context;
///   converter.visit(plan, context);
///   auto logicalPlan = converter.planNode();
class SparkToAxiom : public SparkPlanVisitor {
 public:
  using LogicalPlanNodePtr =
      ::facebook::axiom::logical_plan::LogicalPlanNodePtr;
  using MemoryPool = ::facebook::velox::memory::MemoryPool;

  /// @param catalog Connector to read and write tables in.
  /// @param schema Schema to read and write tables in.
  /// @param pool Memory pool for local relation and range data.
  /// @param pythonEnvironmentUri URI of the Python environment Python UDFs run
  /// in, such as file:///usr/bin/python3. Empty if Python UDFs are not
  /// supported.
  /// @param ansiEnabled Selects Spark's ANSI coercion rules over its legacy
  /// ones.
  /// @param tableFunctions Table functions a relation extension can call, or
  /// null for none.
  /// @param constantEvaluator Folds constant expressions, such as a table
  /// function's arguments, with the query's QueryCtx.
  SparkToAxiom(
      std::string catalog,
      std::string schema,
      MemoryPool* pool,
      std::string pythonEnvironmentUri,
      bool ansiEnabled,
      std::shared_ptr<
          const facebook::axiom::logical_plan::TableFunctionRegistry>
          tableFunctions,
      facebook::axiom::logical_plan::ExprResolver::ConstantEvaluator
          constantEvaluator);

  /// Returns the connector session properties that 'plan' sets, resolving
  /// table names against 'catalog' and 'schema'. A write that replaces the
  /// partitions it writes sets one for its Hive connector.
  ///
  /// The query's QueryCtx is built with these properties, and the converter
  /// folds constants with that QueryCtx. Call this before converting the plan.
  static facebook::axiom::connector::ConnectorProperties connectorProperties(
      const spark::connect::Plan& plan,
      std::string_view catalog,
      std::string_view schema);

  void visit(
      const spark::connect::Read_NamedTable& namedTable,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::LocalRelation& localRelation,
      SparkPlanVisitorContext& context) override;

  void visit(const spark::connect::Join& join, SparkPlanVisitorContext& context)
      override;

  void visit(
      const spark::connect::Project& project,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Filter& filter,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Aggregate& aggregate,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Limit& limit,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Offset& offset,
      SparkPlanVisitorContext& context) override;

  // Each metric is an expression over aggregate calls, such as sum(a) * 2.
  // The observation's values are the metrics, in their order.
  void visit(
      const spark::connect::CollectMetrics& collectMetrics,
      SparkPlanVisitorContext& context) override;

  void visit(const spark::connect::ToDF& toDF, SparkPlanVisitorContext& context)
      override;

  /// Translates the input of DataFrame.show() as its first num_rows + 1 rows,
  /// each column cast to VARCHAR as Spark does before formatting. A VARBINARY
  /// column stays as is; ShowStringFormatter renders it.
  void visit(
      const spark::connect::ShowString& showString,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::SubqueryAlias& subqueryAlias,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression& expression,
      SparkPlanVisitorContext& context) override {
    SparkPlanVisitor::visit(expression, context);
  }

  /// Translates df.write.
  void visit(
      const spark::connect::WriteOperation& writeOperation,
      SparkPlanVisitorContext& context) override;

  /// Translates df.writeTo.
  void visit(
      const spark::connect::WriteOperationV2& writeOperation,
      SparkPlanVisitorContext& context) override;

  void visit(const spark::connect::Sort& sort, SparkPlanVisitorContext& context)
      override;

  void visit(
      const spark::connect::Range& range,
      SparkPlanVisitorContext& context) override;

  /// Translates a TableFunctionCall (table_function.proto) into the plan the
  /// function expands to. Fails on any other extension.
  void visitExtension(
      const google::protobuf::Any& extension,
      SparkPlanVisitorContext& context) override;

  void visit(const spark::connect::Plan& plan, SparkPlanVisitorContext& context)
      override {
    SparkPlanVisitor::visit(plan, context);
  }

  void visit(
      const spark::connect::Relation& relation,
      SparkPlanVisitorContext& context) override {
    SparkPlanVisitor::visit(relation, context);
  }

  void visit(
      const spark::connect::Expression::Literal& literal,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::UnresolvedAttribute&
          unresolvedAttribute,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::UnresolvedFunction& unresolvedFunction,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::Alias& alias,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::UnresolvedStar& unresolvedStar,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::UnresolvedExtractValue&
          unresolvedExtractValue,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::LambdaFunction& lambdaFunction,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::UnresolvedNamedLambdaVariable&
          unresolvedNamedLambdaVariable,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::Cast& cast,
      SparkPlanVisitorContext& context) override;

  /// Translates 'function.over(window)'. A frame offset is a signed literal:
  /// negative for PRECEDING, positive for FOLLOWING, 0 for CURRENT ROW. A
  /// RANGE frame's offset becomes a boundary on its one ORDER BY key, such as
  /// 'day - 1' for 1 PRECEDING over an ascending 'day'.
  void visit(
      const spark::connect::Expression::Window& window,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::Expression::ExpressionString& expressionString,
      SparkPlanVisitorContext& context) override;

  /// Translates a plain Python UDF, as F.udf makes, into a Python call. Other
  /// UDFs, such as pandas UDFs, are not supported.
  void visit(
      const spark::connect::CommonInlineUserDefinedFunction& function,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::SetOperation& setOperation,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::WithColumnsRenamed& withColumnsRenamed,
      SparkPlanVisitorContext& context) override;

  /// Translates DataFrame.drop() as a projection of the remaining columns. A
  /// name drops every column with that name. A column reference drops the
  /// column it resolves to; a reference to a struct field drops nothing. A
  /// name or reference that matches no column of the input is ignored, as in
  /// Spark.
  void visit(const spark::connect::Drop& drop, SparkPlanVisitorContext& context)
      override;

  /// Translates DataFrame.distinct() and dropDuplicates(). Without a subset of
  /// columns, keeps one of each distinct row. With one, keeps one whole row,
  /// any of them, for each combination of the subset's values.
  void visit(
      const spark::connect::Deduplicate& deduplicate,
      SparkPlanVisitorContext& context) override;

  void visit(
      const spark::connect::WithColumns& withColumns,
      SparkPlanVisitorContext& context) override;

  /// Returns the logical plan of the visited relation or command. A query plan
  /// ends in an OutputNode carrying the user-visible column names.
  LogicalPlanNodePtr planNode();

  /// Returns the statement of a visited write that creates its table: the
  /// plan planNode() returns and the table's properties, such as its partition
  /// columns, in the Hive connector's terms. Nullptr for anything else.
  std::shared_ptr<const facebook::axiom::logical_plan::CreateTableAsStatement>
  createTableAs();

 private:
  using PlanBuilder = ::facebook::axiom::logical_plan::PlanBuilder;
  using ExprApi = ::facebook::axiom::logical_plan::ExprApi;

  // An output column: the user-visible name, the column ID and the type.
  struct Column {
    std::string name;
    std::string id;
    facebook::velox::TypePtr type;
  };

  using Columns = std::vector<Column>;

  // Returns a builder with no plan that shares IDs and names with the others.
  PlanBuilder newBuilder() const;

  // A table's catalog, schema and name, as its connector spells them.
  struct TableName {
    std::string catalog;
    std::string schema;
    std::string table;
  };

  // Resolves a table name, such as "t", "schema.t" or "catalog.schema.t",
  // against 'catalog' and 'schema'.
  static TableName resolveTableName(
      std::string_view name,
      std::string_view catalog,
      std::string_view schema);

  // The columns a table is bucketed by, its number of buckets, and the columns
  // each bucket is sorted by, ascending.
  struct Bucketing {
    std::vector<std::string> columns;
    int32_t numBuckets{0};
    std::vector<std::string> sortColumns;
  };

  // Writes the current relation to 'table' with 'kind', with
  // 'partitionColumns' last, as a Hive table has them. A create records
  // 'options', 'partitionColumns', 'bucketing' and 'format' as the properties
  // of the table it creates. Only a create may set 'bucketing'.
  void write(
      const TableName& table,
      facebook::axiom::logical_plan::WriteKind kind,
      const std::vector<std::string>& partitionColumns,
      const std::optional<Bucketing>& bucketing,
      std::optional<std::string_view> format,
      const google::protobuf::Map<std::string, std::string>& options);

  // Makes the output of 'builder_' the scope of later expressions, and records
  // it as the output of the relation with the context's plan ID.
  void finishRelation(const SparkPlanVisitorContext& context);

  // Returns a reference to 'column'. The reference carries the column's name,
  // which PlanBuilder reads as a reference rather than a rename.
  static ExprApi toCol(const Column& column);

  // Returns each of 'columns' as toCol returns it.
  static std::vector<ExprApi> toCols(const Columns& columns);

  // Returns the columns of 'scope_', each as toCol returns it.
  std::vector<ExprApi> visibleColumns() const;

  // Returns the columns '*' stands for in a select list or a function's
  // arguments:
  //   - '*': the columns of 'scope_'.
  //   - 't.*', 's.t.*' or 'c.s.t.*': the columns of 'scope_' that
  //     DataFrame alias or table 't' produced.
  //   - 'x.*': a column per field of struct 'x', named after the field.
  // A name that is both an alias with columns in 'scope_' and a struct reads
  // the alias, as Spark does.
  std::vector<ExprApi> expandStar(
      const spark::connect::Expression::UnresolvedStar& star) const;

  // Returns a column per field of the struct that 'nameParts' name, each
  // named after its field.
  std::vector<ExprApi> expandStruct(
      std::span<const std::string> nameParts) const;

  // Translates an item of a select list or of a function's arguments: a '*'
  // to the columns expandStar returns, anything else as toExpr does.
  std::vector<ExprApi> translateListItem(
      const spark::connect::Expression& expression,
      SparkPlanVisitorContext& context);

  // Translates the items of a select list or of a function's arguments, as
  // translateListItem does.
  std::vector<ExprApi> translateList(
      const google::protobuf::RepeatedPtrField<spark::connect::Expression>&
          expressions,
      SparkPlanVisitorContext& context);

  // Returns the hidden output columns of 'builder' if 'hidden', else the
  // others.
  static Columns columnsOf(const PlanBuilder& builder, bool hidden);

  // Aggregates the plan in 'builder_' by 'groupingKeys' and computes
  // 'expressions' over the result. Each expression may read the grouping keys
  // and the aggregate calls in 'calls', which were collected from
  // 'expressions', such as max(x) + 1.
  void addAggregation(
      const std::vector<ExprApi>& groupingKeys,
      const std::vector<ExprApi>& expressions,
      const facebook::axiom::logical_plan::AggregateCalls& calls,
      SparkPlanVisitorContext& context);

  // Records in 'columnNames_' the name of each of 'columns' that has one.
  void recordNames(std::span<const Column> columns);

  // Returns the names of the visible columns of 'builder_' for a query's
  // result. A column without a name takes the last name its ID had, or
  // '<anonymous>' if it never had one, such as the column of an expression
  // without an alias.
  std::vector<std::optional<std::string>> resultNames() const;

  // Visits 'relation' and returns the builder holding its plan.
  PlanBuilder visitInput(
      const spark::connect::Relation& relation,
      SparkPlanVisitorContext& context);

  // Translates 'sortOrders' into sort keys over the current scope.
  std::vector<facebook::axiom::logical_plan::SortKey> toSortKeys(
      const google::protobuf::RepeatedPtrField<
          spark::connect::Expression::SortOrder>& sortOrders,
      SparkPlanVisitorContext& context);

  // Visits 'expression' and returns it with the name it was given, if any.
  ExprApi toExpr(
      const spark::connect::Expression& expression,
      SparkPlanVisitorContext& context);

  // Returns the column of 'scope_' with the given name, or else the hidden
  // column of 'hiddenScope_' with that name, such as $bucket.
  const Column& bindColumn(std::string_view name) const;

  // Returns the column of 'scope_' that one of 'outputs' named 'name'.
  // 'reference' describes the reference in error messages.
  const Column& bindColumn(
      std::string_view name,
      const std::vector<Columns>& outputs,
      std::string_view reference) const;

  // Returns true if 'attribute', split into 'nameParts', refers to a column of
  // the current input, directly or through a DataFrame alias or table name.
  bool referencesInput(
      const spark::connect::Expression::UnresolvedAttribute& attribute,
      const std::vector<std::string>& nameParts) const;

  // Returns the outputs of the relation with plan ID 'planId'.
  const std::vector<Columns>& planOutputs(int64_t planId) const;

  // Returns the column of 'scope' that one of 'outputs' named 'name', or
  // nullptr if none of 'outputs' has a column of that name. 'reference'
  // describes the reference in error messages.
  const Column* findColumn(
      std::string_view name,
      const std::vector<Columns>& outputs,
      std::string_view reference,
      const Columns& scope) const;

  // Returns the outputs of the DataFrame alias or table that 'qualifier', t,
  // s.t or c.s.t, names, or nullptr. s.t names a table by its schema, c.s.t by
  // its catalog and schema.
  const std::vector<Columns>* findAlias(
      std::span<const std::string> qualifier) const;

  // Returns the outputs of the alias or table that the longest qualifier of
  // 'nameParts' names, and the number of parts in that qualifier. At least one
  // part is left for the column. Returns {nullptr, 0} when no prefix of
  // 'nameParts' is an alias or table name. 'nameParts' is not empty.
  std::pair<const std::vector<Columns>*, size_t> findQualifier(
      std::span<const std::string> nameParts) const;

  // The column a name binds to, and how many of the name's parts the binding
  // used. The parts after them read struct fields of the column.
  struct BoundColumn {
    // A reference to the column, named as the name names it.
    ExprApi expr;
    facebook::velox::TypePtr type;
    size_t numBound;
  };

  // Returns the column a name binds to: a, a column of a DataFrame alias or
  // table, t.a, s.t.a or c.s.t.a, or a field of '_metadata'.
  BoundColumn bindColumnOf(std::span<const std::string> nameParts) const;

  // Returns the column a name refers to: a, a column of a DataFrame alias or
  // table, t.a, s.t.a or c.s.t.a, or a struct field, a.f or t.a.f.
  ExprApi bindName(std::span<const std::string> nameParts) const;

  // Returns the column holding Spark's '_metadata.<field>', one of the hidden
  // columns in 'candidates' that 'hiddenScope_' has. Supports file_path and
  // file_size.
  Column bindMetadataField(
      const std::string& field,
      const std::vector<Columns>& candidates) const;

  // Translates a Project that has a generator (explode, posexplode) into an
  // Unnest followed by a Project. Spark allows one generator per Project. The
  // Project outputs the non-generator expressions, then for posexplode the
  // 0-based position, named 'pos' unless aliased, then the unnested columns,
  // named 'col' (array) or 'key' and 'value' (map) unless aliased.
  void visitProjectWithGenerator(
      const spark::connect::Project& project,
      SparkPlanVisitorContext& context);

  // A Python UDF and the type its calls return.
  struct PythonUdf {
    facebook::axiom::logical_plan::PythonFunctionPtr function;
    facebook::velox::TypePtr resultType;
  };

  const std::string catalog_;
  const std::string schema_;
  MemoryPool* const pool_;
  // URI of the Python environment Python UDFs run in, or empty.
  const std::string pythonEnvironmentUri_;

  // The Python UDFs the plan calls, by the name the calls use. Shared with
  // the resolver hook of 'builderContext_', which turns a call into a Python
  // call, so it is declared before 'builderContext_'.
  const std::shared_ptr<folly::F14FastMap<std::string, PythonUdf>> pythonUdfs_{
      std::make_shared<folly::F14FastMap<std::string, PythonUdf>>()};

  // Shared by all builders, so column IDs are unique across the plan.
  PlanBuilder::Context builderContext_;

  // Plan of the relation being translated.
  std::optional<PlanBuilder> builder_;

  // Columns that expressions being translated can reference.
  Columns scope_;

  // Hidden columns of the relation 'scope_' comes from, such as a table's
  // $path. Expressions reach them by name, such as $bucket, when no column of
  // 'scope_' has that name, and through '_metadata'.
  Columns hiddenScope_;

  // Translated expression, set by the expression visit methods.
  std::optional<ExprApi> expr_;

  // Output columns of each relation with a plan ID. A plan ID appears more
  // than once when the client reuses a DataFrame, as in a self-join.
  folly::F14FastMap<int64_t, std::vector<Columns>> planIdOutputs_;

  // Hidden columns of each relation with a plan ID, as 'planIdOutputs_'.
  folly::F14FastMap<int64_t, std::vector<Columns>> planIdHiddenOutputs_;

  // Output columns of each DataFrame alias and table, by alias, table name t
  // and qualified table names s.t and c.s.t.
  folly::F14FastMap<std::string, std::vector<Columns>> aliasOutputs_;

  // The last name each column ID had. Names a result column that has no name
  // of its own.
  folly::F14FastMap<std::string, std::string> columnNames_;

  // Lambda variables in scope, innermost last: the name in the Spark plan and
  // the parameter name allocated for it, which differs from every column ID.
  std::vector<std::pair<std::string, std::string>> lambdaVariables_;

  // True if the plan is a table write, which has no OutputNode.
  bool isWrite_{false};

  // The properties of the table a visited write creates. Nullopt unless the
  // write creates its table.
  std::optional<facebook::axiom::logical_plan::DdlProperties> createProperties_;

  // Plan returned by planNode(), built on first use.
  LogicalPlanNodePtr plan_;
};

} // namespace axiom::spark_connect
