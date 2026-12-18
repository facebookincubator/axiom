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

#include "axiom/connectors/tests/TestConnector.h"
#include "axiom/optimizer/Builder.h"
#include "axiom/optimizer/tests/UnitTestBase.h"
#include "velox/common/base/RuntimeMetrics.h"

namespace facebook::axiom::optimizer::test {
namespace {

using velox::core::JoinType;

// Supplies scan-order metadata without an executable access path.
class ScanOrderLayout : public connector::TableLayout {
 public:
  ScanOrderLayout(
      const connector::Table& table,
      velox::connector::Connector& connector,
      bool ordered)
      : TableLayout(
            "ordered",
            &table,
            &connector,
            table.allColumns(),
            {},
            table.allColumns(),
            {{true, true}, {true, false}, {false, true}, {false, false}},
            {},
            true),
        ordered_{ordered} {}

  bool scanOutputOrdered() const override {
    return ordered_;
  }

  velox::connector::ColumnHandlePtr createColumnHandle(
      const connector::ConnectorSessionPtr&,
      const std::string&,
      std::vector<velox::common::Subfield>,
      std::optional<velox::TypePtr>,
      connector::SubfieldMapping) const override {
    VELOX_UNSUPPORTED();
  }

  connector::ConnectorReadHandlePtr createReadHandle(
      const connector::ConnectorSessionPtr&,
      int32_t,
      std::vector<velox::connector::ColumnHandlePtr>,
      velox::core::ExpressionEvaluator&,
      std::vector<velox::core::TypedExprPtr>,
      std::vector<int32_t>&,
      velox::RowTypePtr,
      std::optional<connector::LookupKeys>) const override {
    VELOX_UNSUPPORTED();
  }

 private:
  bool ordered_;
};

// Holds a four-column ordered layout with no statistical estimates.
class ScanOrderTable : public connector::Table {
 public:
  ScanOrderTable(velox::connector::Connector& connector, bool ordered)
      : Table(
            {"default", "t"},
            makeColumns(velox::ROW({"a", "b", "c", "d"}, velox::BIGINT()))),
        layout_{*this, connector, ordered},
        layouts_{&layout_} {}

  const std::vector<const connector::TableLayout*>& layouts() const override {
    return layouts_;
  }

  std::optional<uint64_t> numRows() const override {
    return std::nullopt;
  }

 private:
  ScanOrderLayout layout_;
  std::vector<const connector::TableLayout*> layouts_;
};

// Verifies per-driver order through scans, sorts and joins with placed inputs.
class LocalOrderTest : public UnitTestBase {
 protected:
  NodeCP sortedLeaf(std::string_view name) {
    auto* values = builder_->make<Values>(Values::Key{
        .source = nullptr,
        .rows = nullptr,
        .outputColumns = {makeColumn(name, velox::BIGINT())},
        .channels = {0},
        .placement = Placement::kSingleThread,
    });
    return builder_->make<Sort>(Sort::Key{
        .input = values,
        .orderKeys = {values->outputColumns().front()},
        .orderTypes = {OrderType::kAscNullsFirst},
    });
  }

  NodeCP join(JoinType joinType) {
    auto left = sortedLeaf("l");
    auto right = sortedLeaf("r");
    auto sourceColumns = left->outputColumns();
    // Semi and anti joins output only the probe side's columns.
    if (joinType != JoinType::kLeftSemiFilter && joinType != JoinType::kAnti) {
      sourceColumns.insert(
          sourceColumns.end(),
          right->outputColumns().begin(),
          right->outputColumns().end());
    }
    auto outputColumns = sourceColumns;
    const auto leftColumns = PlanObjectSet::fromObjects(left->outputColumns());
    const auto rightColumns =
        PlanObjectSet::fromObjects(right->outputColumns());
    for (auto& column : outputColumns) {
      if (!Join::preservesSource(joinType, column, leftColumns, rightColumns)) {
        column = Column::createForNullExtendedValue(column);
      }
    }
    return builder_->make<Join>(Join::Key{
        .left = left,
        .right = right,
        .joinType = joinType,
        .leftKeys = {left->outputColumns().front()},
        .rightKeys = {right->outputColumns().front()},
        .outputColumns = std::move(outputColumns),
        .sourceColumns = std::move(sourceColumns),
    });
  }
};

TEST_F(LocalOrderTest, scanOrderRequiresWholeDriverGuarantee) {
  connector::TestConnector testConnector{"scan-order"};
  auto registry = connector::ConnectorMetadataRegistry::create();
  connector::SchemaResolver resolver{*registry};
  velox::NoopRuntimeStatWriter statsWriter;

  for (const bool ordered : {false, true}) {
    SCOPED_TRACE(ordered);
    Schema schema{resolver, statsWriter};
    const auto* schemaTable = schema.adoptConnectorTable(
        std::make_shared<ScanOrderTable>(testConnector, ordered));
    const auto* baseTable = make<BaseTable>(toName("t"), schemaTable);
    const auto outputColumn = [&](BaseTableCP relation,
                                  std::string_view name,
                                  std::string_view alias) {
      const auto* column = schemaTable->findColumn(toName(name));
      return make<Column>(
          toName(name), relation, column->value(), toName(alias), toName(name));
    };
    const auto* a = outputColumn(baseTable, "a", "out_a");
    const auto* b = outputColumn(baseTable, "b", "out_b");
    const auto* c = outputColumn(baseTable, "c", "out_c");
    const auto* d = outputColumn(baseTable, "d", "out_d");
    const auto scan = [&](ColumnVector columns, Placement placement) {
      return builder_->make<Scan>(Scan::Key{
          .baseTable = baseTable,
          .outputColumns = std::move(columns),
          .placement = placement,
      });
    };

    EXPECT_FALSE(scan({d, b, a, c}, Placement::kUnplaced)->placed());
    for (const auto placement : {
             Placement::kDistributed,
             Placement::kSingleTask,
             Placement::kOneDriverPerTask,
             Placement::kSingleThread,
         }) {
      const auto& properties =
          scan({d, b, a, c}, placement)->physicalProperties();
      const auto& driverOrder = properties.driverOrder;
      if (!ordered) {
        EXPECT_TRUE(driverOrder.empty());
        continue;
      }
      ASSERT_EQ(driverOrder.size(), 1);
      EXPECT_EQ(driverOrder.front().kind, DriverOrderKind::kSorted);
      EXPECT_EQ(driverOrder.front().columns, (ColumnVector{a, b, c, d}));
      EXPECT_EQ(
          driverOrder.front().orders,
          (OrderTypeVector{
              OrderType::kAscNullsFirst,
              OrderType::kAscNullsLast,
              OrderType::kDescNullsFirst,
              OrderType::kDescNullsLast}));
      EXPECT_EQ(
          properties.globalPartition.is(PartitionKind::kGather),
          placement == Placement::kSingleTask ||
              placement == Placement::kSingleThread);
      EXPECT_EQ(
          properties.driverPartition.is(PartitionKind::kGather),
          placement == Placement::kOneDriverPerTask ||
              placement == Placement::kSingleThread);
    }
    if (!ordered) {
      continue;
    }
    const auto& prefix = scan({a, c}, Placement::kSingleThread)
                             ->physicalProperties()
                             .driverOrder;
    ASSERT_EQ(prefix.size(), 1);
    EXPECT_EQ(prefix.front().columns, ColumnVector{a});
    EXPECT_TRUE(scan({b, c}, Placement::kSingleThread)
                    ->physicalProperties()
                    .driverOrder.empty());

    const auto* otherTable = make<BaseTable>(toName("other"), schemaTable);
    const auto* otherA = outputColumn(otherTable, "a", "other_a");
    EXPECT_TRUE(scan({otherA, b}, Placement::kSingleThread)
                    ->physicalProperties()
                    .driverOrder.empty());
  }
}

TEST_F(LocalOrderTest, sortIsDriverSorted) {
  auto node = sortedLeaf("a");
  const auto& driverOrder = node->physicalProperties().driverOrder;
  ASSERT_EQ(driverOrder.size(), 1);
  EXPECT_EQ(driverOrder.front().kind, DriverOrderKind::kSorted);
  EXPECT_EQ(driverOrder.front().columns, node->outputColumns());
  EXPECT_EQ(
      driverOrder.front().orders, OrderTypeVector{OrderType::kAscNullsFirst});
}

TEST_F(LocalOrderTest, probeOrderSurvivesInnerAndLeftJoins) {
  for (auto joinType : {JoinType::kInner, JoinType::kLeft}) {
    SCOPED_TRACE(velox::core::JoinTypeName::toName(joinType));
    auto node = join(joinType);
    const auto& driverOrder = node->physicalProperties().driverOrder;
    ASSERT_FALSE(driverOrder.empty());
    EXPECT_EQ(driverOrder.front().kind, DriverOrderKind::kSorted);
    EXPECT_EQ(
        driverOrder.front().columns,
        ColumnVector{node->outputColumns().front()});
  }
}

TEST_F(LocalOrderTest, semiAndAntiJoinsPreserveProbeOrder) {
  for (auto joinType : {JoinType::kLeftSemiFilter, JoinType::kAnti}) {
    SCOPED_TRACE(velox::core::JoinTypeName::toName(joinType));
    auto node = join(joinType);
    const auto& driverOrder = node->physicalProperties().driverOrder;
    ASSERT_FALSE(driverOrder.empty());
    EXPECT_EQ(driverOrder.front().kind, DriverOrderKind::kSorted);
    EXPECT_EQ(driverOrder.front().columns, node->outputColumns());
  }
}

TEST_F(LocalOrderTest, buildEmittingJoinsKeepNoOrder) {
  for (auto joinType : {JoinType::kRight, JoinType::kFull}) {
    SCOPED_TRACE(velox::core::JoinTypeName::toName(joinType));
    EXPECT_TRUE(join(joinType)->physicalProperties().driverOrder.empty());
  }
}

} // namespace
} // namespace facebook::axiom::optimizer::test
