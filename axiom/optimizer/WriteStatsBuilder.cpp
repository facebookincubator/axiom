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

#include "axiom/optimizer/WriteStatsBuilder.h"
#include "axiom/optimizer/FunctionRegistry.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/AggregateFunctionRegistry.h"
#include "velox/expression/SignatureBinder.h"

namespace facebook::axiom::optimizer {
namespace {

using AggregateSignatures =
    std::vector<velox::exec::AggregateFunctionSignaturePtr>;

AggregateSignatures getAggregateSignatures(const std::string& functionName) {
  auto signatures = velox::exec::getAggregateFunctionSignatures(functionName);
  VELOX_CHECK(
      signatures.has_value(),
      "Aggregate function is not registered: {}",
      functionName);
  return std::move(*signatures);
}

// A varchar column gets a min and max only when no value is longer, in bytes.
constexpr int64_t kShortStringLimit{20};

// An aggregate the dialect registers for statistics, with the signatures that
// tell which column types it accepts.
struct StatsFunction {
  explicit StatsFunction(std::string_view functionName)
      : name{functionName}, signatures{getAggregateSignatures(name)} {}

  bool accepts(const velox::TypePtr& type) const {
    const std::vector<velox::TypePtr> inputTypes{type};
    for (const auto& signature : signatures) {
      velox::exec::SignatureBinder binder(
          *signature, inputTypes, velox::TypeCoercer::defaults());
      if (binder.tryBind() &&
          binder.tryResolveType(signature->intermediateType()) != nullptr) {
        return true;
      }
    }
    return false;
  }

  const std::string name;
  const AggregateSignatures signatures;
};

// The aggregates that compute write statistics.
struct StatsFunctions {
  std::string count;
  StatsFunction min;
  StatsFunction max;
  StatsFunction countIf;
  StatsFunction approxDistinct;
  StatsFunction sumDataSize;
  StatsFunction vectorCount;
  // Internal functions, taking the column and kShortStringLimit.
  std::string minShortString;
  std::string maxShortString;
};

// One statistic of a column: the field it fills and the aggregate call that
// computes it.
struct ColumnStat {
  ColumnStatField field;
  velox::core::CallTypedExprPtr call;
};

// Returns the statistics of 'column', in the order of their channels.
std::vector<ColumnStat> columnStats(
    const StatsFunctions& functions,
    const velox::core::FieldAccessTypedExprPtr& column) {
  const auto& type = column->type();
  std::vector<ColumnStat> stats;
  auto add = [&](ColumnStatField field,
                 std::string_view functionName,
                 const velox::TypePtr& returnType,
                 std::vector<velox::core::TypedExprPtr> inputs) {
    stats.push_back(
        {field,
         std::make_shared<velox::core::CallTypedExpr>(
             returnType, std::move(inputs), std::string(functionName))});
  };
  auto addIfAccepted = [&](const StatsFunction& function,
                           ColumnStatField field,
                           const velox::TypePtr& returnType) {
    if (function.accepts(type)) {
      add(field, function.name, returnType, {column});
    }
  };

  add(ColumnStatField::kCount, functions.count, velox::BIGINT(), {column});

  // Min, max and distinct count mean nothing for a vector index.
  if (type->equivalent(*velox::VECTOR_INDEX())) {
    addIfAccepted(
        functions.vectorCount, ColumnStatField::kVectorCount, velox::BIGINT());
  } else {
    switch (type->kind()) {
      case velox::TypeKind::BOOLEAN:
        addIfAccepted(
            functions.countIf, ColumnStatField::kCountIf, velox::BIGINT());
        break;

      case velox::TypeKind::TINYINT:
      case velox::TypeKind::SMALLINT:
      case velox::TypeKind::INTEGER:
      case velox::TypeKind::BIGINT:
      case velox::TypeKind::REAL:
      case velox::TypeKind::DOUBLE:
      case velox::TypeKind::TIMESTAMP:
        addIfAccepted(functions.min, ColumnStatField::kMin, type);
        addIfAccepted(functions.max, ColumnStatField::kMax, type);
        addIfAccepted(
            functions.approxDistinct,
            ColumnStatField::kApproxDistinct,
            velox::BIGINT());
        break;

      case velox::TypeKind::VARCHAR: {
        // Only plain varchar: custom types stored as varchar, such as JSON,
        // get no min or max.
        if (type == velox::VARCHAR()) {
          const auto limit = std::make_shared<velox::core::ConstantTypedExpr>(
              velox::BIGINT(), velox::Variant(kShortStringLimit));
          add(ColumnStatField::kMin,
              functions.minShortString,
              type,
              {column, limit});
          add(ColumnStatField::kMax,
              functions.maxShortString,
              type,
              {column, limit});
        }
        addIfAccepted(
            functions.approxDistinct,
            ColumnStatField::kApproxDistinct,
            velox::BIGINT());
        break;
      }

      // No min or max: one binary value, such as an HTML page, can be
      // megabytes, and the write's stats carry each extremum whole.
      case velox::TypeKind::VARBINARY:
        addIfAccepted(
            functions.approxDistinct,
            ColumnStatField::kApproxDistinct,
            velox::BIGINT());
        break;

      default:
        break;
    }
  }

  if (!type->isFixedWidth()) {
    addIfAccepted(
        functions.sumDataSize, ColumnStatField::kSumDataSize, velox::BIGINT());
  }
  return stats;
}

// Returns the aggregate that runs 'call' on raw input.
velox::core::AggregationNode::Aggregate makeAggregate(
    velox::core::CallTypedExprPtr call) {
  velox::core::AggregationNode::Aggregate aggregate;
  for (const auto& input : call->inputs()) {
    aggregate.rawInputTypes.push_back(input->type());
  }
  aggregate.call = std::move(call);
  return aggregate;
}

} // namespace

WriteStatsBuilder::WriteStatsBuilder(
    const connector::Table& table,
    const velox::RowTypePtr& inputType,
    const connector::ConnectorWriteHandle& writeHandle,
    int32_t numDrivers,
    int32_t numWorkers)
    : needsLocalMerge_{numDrivers > 1}, needsFinalMerge_{numWorkers > 1} {
  // Statistics are read positionally, so the input's columns are the table's.
  VELOX_CHECK_EQ(
      inputType->size(),
      table.type()->size(),
      "A write's input is the table's columns, in order");

  const auto& registry = queryCtx()->functionRegistry();
  const auto& statsAggs = registry.statsAggregates();
  const auto& countName = registry.count();
  if (!statsAggs.has_value() || !countName.has_value()) {
    return;
  }

  const auto& internalPrefix = registry.internalPrefix();
  VELOX_CHECK(
      internalPrefix.has_value(),
      "Write statistics need the internal function prefix");
  const StatsFunctions functions{
      .count = *countName,
      .min = StatsFunction(statsAggs->min),
      .max = StatsFunction(statsAggs->max),
      .countIf = StatsFunction(statsAggs->countIf),
      .approxDistinct = StatsFunction(statsAggs->approxDistinct),
      .sumDataSize = StatsFunction(statsAggs->sumDataSize),
      .vectorCount = StatsFunction(statsAggs->vectorCount),
      .minShortString = *internalPrefix + "min_short_string",
      .maxShortString = *internalPrefix + "max_short_string",
  };

  // When there are grouping keys, add a count(*) aggregate (no input
  // columns) as the first stats channel to provide exact per-group row
  // counts.
  const bool hasGroupingKeys = !writeHandle.statsGroupingKeys().empty();
  if (hasGroupingKeys) {
    aggregates_.push_back(makeAggregate(
        std::make_shared<velox::core::CallTypedExpr>(
            velox::BIGINT(), *countName)));
    aggregateNames_.emplace_back("$row_count");
  }

  for (velox::column_index_t i = 0; i < inputType->size(); ++i) {
    const auto& columnName = table.type()->nameOf(i);
    ColumnStatMapping mapping{.columnName = columnName};
    for (auto& stat : columnStats(
             functions,
             std::make_shared<velox::core::FieldAccessTypedExpr>(
                 inputType->childAt(i), inputType->nameOf(i)))) {
      mapping.fields.push_back(stat.field);
      aggregateNames_.push_back(
          fmt::format("{}.{}", columnName, stat.call->name()));
      aggregates_.push_back(makeAggregate(std::move(stat.call)));
    }
    statsMapping_.columns.push_back(std::move(mapping));
  }

  if (aggregates_.empty() || (hasGroupingKeys && aggregates_.size() == 1)) {
    // No per-column stats (or only $row_count with no column stats).
    aggregates_.clear();
    aggregateNames_.clear();
    statsMapping_.columns.clear();
    return;
  }

  // Build grouping keys. The write handle specifies which table columns to
  // group by (e.g. partition columns). Column names come from the table
  // schema (e.g. "pk") but inputType uses write input names from the query
  // output (e.g. "expr_0"). Look up by position in the table schema to
  // find the matching input column.
  const auto& groupingKeyNames = writeHandle.statsGroupingKeys();
  for (const auto& keyName : groupingKeyNames) {
    auto idx = table.type()->getChildIdx(keyName);
    groupingKeys_.push_back(
        std::make_shared<velox::core::FieldAccessTypedExpr>(
            inputType->childAt(idx), inputType->nameOf(idx)));
  }

  statsMapping_.numGroupingKeys =
      static_cast<uint32_t>(groupingKeyNames.size());
  statsMapping_.groupingKeyNames = groupingKeyNames;

  hasStats_ = true;
}

velox::core::ColumnStatsSpec WriteStatsBuilder::writeSpec() const {
  VELOX_CHECK(hasStats_);
  const bool needsMerge = needsLocalMerge_ || needsFinalMerge_;

  auto aggregates = aggregates_;
  if (needsMerge) {
    for (auto& aggregate : aggregates) {
      auto intermediateType = velox::exec::resolveIntermediateType(
          aggregate.call->name(), aggregate.rawInputTypes);
      aggregate.call = std::make_shared<velox::core::CallTypedExpr>(
          intermediateType, aggregate.call->inputs(), aggregate.call->name());
    }
  }

  auto step = needsMerge ? velox::core::AggregationNode::Step::kPartial
                         : velox::core::AggregationNode::Step::kSingle;
  return {groupingKeys_, step, aggregateNames_, std::move(aggregates)};
}

velox::core::ColumnStatsSpec WriteStatsBuilder::localMergeSpec(
    const velox::RowTypePtr& sourceType) const {
  VELOX_CHECK(needsLocalMerge());
  if (needsFinalMerge_) {
    return buildMergeSpec(
        velox::core::AggregationNode::Step::kIntermediate,
        sourceType,
        writeSpec().aggregates);
  }

  return buildMergeSpec(
      velox::core::AggregationNode::Step::kFinal, sourceType, aggregates_);
}

velox::core::ColumnStatsSpec WriteStatsBuilder::finalMergeSpec(
    const velox::RowTypePtr& sourceType) const {
  VELOX_CHECK(needsFinalMerge());
  return buildMergeSpec(
      velox::core::AggregationNode::Step::kFinal, sourceType, aggregates_);
}

velox::core::ColumnStatsSpec WriteStatsBuilder::buildMergeSpec(
    velox::core::AggregationNode::Step step,
    const velox::RowTypePtr& sourceType,
    const std::vector<velox::core::AggregationNode::Aggregate>&
        outputAggregates) const {
  std::vector<velox::core::AggregationNode::Aggregate> aggregates;
  for (size_t i = 0; i < aggregates_.size(); ++i) {
    auto aggregate = aggregates_[i];
    aggregate.call = std::make_shared<velox::core::CallTypedExpr>(
        outputAggregates[i].call->type(),
        aggregate.call->name(),
        std::make_shared<velox::core::FieldAccessTypedExpr>(
            sourceType->findChild(aggregateNames_[i]), aggregateNames_[i]));
    aggregates.push_back(std::move(aggregate));
  }

  return {groupingKeys_, step, aggregateNames_, std::move(aggregates)};
}

} // namespace facebook::axiom::optimizer
