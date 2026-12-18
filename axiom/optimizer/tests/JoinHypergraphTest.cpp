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

#include "axiom/optimizer/JoinHypergraph.h"

#include <array>

#include "axiom/optimizer/Builder.h"
#include "axiom/optimizer/CostModel.h"
#include "axiom/optimizer/EstimateProvider.h"
#include "axiom/optimizer/HypergraphBuilder.h"
#include "axiom/optimizer/tests/UnitTestBase.h"
#include "velox/common/base/tests/GTestUtils.h"

namespace facebook::axiom::optimizer::test {
namespace {

class JoinHypergraphTest : public UnitTestBase {
 protected:
  NodeCP makeLeaf() {
    return makeLeaf("a");
  }

  ExprCP makePredicate() {
    return builder_->makeBoolean(true);
  }

  NodeCP makeLeaf(std::string_view name) {
    optimizer::ColumnVector columns{makeColumn(name, velox::BIGINT())};
    return builder_->makeEmptyValues(std::move(columns));
  }

  JoinCP
  makeEquiJoin(NodeCP left, NodeCP right, velox::core::JoinType joinType) {
    using velox::core::JoinType;
    ColumnVector sourceColumns;
    switch (joinType) {
      case JoinType::kRightSemiFilter:
        sourceColumns = right->outputColumns();
        break;
      case JoinType::kRightSemiProject:
        sourceColumns = right->outputColumns();
        sourceColumns.push_back(makeColumn("mark", velox::BOOLEAN()));
        break;
      default:
        sourceColumns = left->outputColumns();
        sourceColumns.insert(
            sourceColumns.end(),
            right->outputColumns().begin(),
            right->outputColumns().end());
    }
    ColumnVector outputColumns = sourceColumns;
    const PlanObjectSet leftColumns =
        PlanObjectSet::fromObjects(left->outputColumns());
    const PlanObjectSet rightColumns =
        PlanObjectSet::fromObjects(right->outputColumns());
    for (size_t i = 0; i < sourceColumns.size(); ++i) {
      ColumnCP source = sourceColumns[i];
      const bool sourcePreserved =
          Join::preservesSource(joinType, source, leftColumns, rightColumns);
      if (!sourcePreserved &&
          (leftColumns.contains(source) || rightColumns.contains(source))) {
        outputColumns[i] = Column::createForNullExtendedValue(source);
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

  Cost costOfEqualityJoin(NodeCP left, NodeCP right) {
    EstimateProvider estimateProvider;
    JoinHypergraph graph;
    const auto leftId = graph.addRelation(
        left,
        estimateProvider.estimate(left).cardinality,
        PlanObjectSet::fromObjects(left->outputColumns()));
    const auto rightId = graph.addRelation(
        right,
        estimateProvider.estimate(right).cardinality,
        PlanObjectSet::fromObjects(right->outputColumns()));
    const auto leftSet = RelationSet::singleton(leftId);
    const auto rightSet = RelationSet::singleton(rightId);
    graph.addEdge(
        JoinEdge{
            leftSet,
            rightSet,
            leftSet,
            rightSet,
            ExprVector{left->outputColumns().front()},
            ExprVector{right->outputColumns().front()},
            ExprVector{},
            velox::core::JoinType::kInner,
            /*nullAware=*/false,
            /*nullAsValue=*/false,
            /*markColumn=*/nullptr,
            /*outputColumns=*/{},
            /*sourceColumns=*/{},
            /*keyShippingEndpoints=*/RelationSet{}});
    DefaultCostModel model(estimateProvider);
    LeafOp leftLeaf(Cost{}, leftId);
    LeafOp rightLeaf(Cost{}, rightId);
    leftLeaf.cost = model.cost(&leftLeaf, graph);
    rightLeaf.cost = model.cost(&rightLeaf, graph);
    JoinOp join(
        Cost{}, &leftLeaf, &rightLeaf, 0, velox::core::JoinType::kInner);
    return model.cost(&join, graph);
  }
};

TEST_F(JoinHypergraphTest, uniqueSideCostPropertyDomains) {
  using velox::Variant;
  for (const auto placement :
       {Placement::kUnplaced, Placement::kSingleThread}) {
    SCOPED_TRACE(placement == Placement::kUnplaced ? "logical" : "physical");
    const auto makeValues = [&](ColumnCP column, std::vector<Variant> rows) {
      const auto* values = builder_->makeValues(std::move(rows), {column});
      return builder_->make<Values>(Values::Key{
          .source = nullptr,
          .rows = values->rows(),
          .outputColumns = values->outputColumns(),
          .channels = values->channels(),
          .placement = placement});
    };
    Value leftValue(optimizer::queryCtx()->toType(velox::BIGINT()));
    leftValue.cardinality = 1;
    auto* leftKey = Column::create("left", leftValue);
    auto* rightKey = makeColumn("right", velox::BIGINT());
    const auto* left = makeValues(
        leftKey,
        {Variant::row({Variant(int64_t{1})}),
         Variant::row({Variant(int64_t{1})})});
    const auto* right = makeValues(
        rightKey,
        {Variant::row({Variant(int64_t{2})}),
         Variant::row({Variant(int64_t{2})})});
    EXPECT_EQ(costOfEqualityJoin(left, right).cardinality, std::nullopt);

    const auto* grouped = builder_->make<Aggregation>(Aggregation::Key{
        .input = left, .groupingKeys = {leftKey}, .outputColumns = {leftKey}});
    EXPECT_EQ(costOfEqualityJoin(grouped, right).cardinality, 2);

    auto* countOutput = makeColumn("count", velox::BIGINT());
    const auto* count = builder_->makeAggregate(
        optimizer::queryCtx()->toName("count"),
        countOutput->value(),
        {},
        {},
        false,
        nullptr,
        countOutput->value().type,
        {},
        {});
    const auto* global = builder_->make<Aggregation>(Aggregation::Key{
        .input = left, .aggregates = {count}, .outputColumns = {countOutput}});
    const auto& unique = global->placed()
        ? global->physicalProperties().globalUnique
        : global->relationalProperties().unique;
    ASSERT_EQ(unique.size(), 1);
    EXPECT_TRUE(unique.front().empty());
    EXPECT_EQ(costOfEqualityJoin(global, right).cardinality, 2);

    auto* array = makeColumn("array", velox::ARRAY(velox::BIGINT()));
    auto* element = makeColumn("element", velox::BIGINT());
    const auto* arrays = makeValues(
        array,
        {Variant::row({Variant::array({Variant(int64_t{1})})}),
         Variant::row({Variant::array({Variant(int64_t{2})})})});
    const auto* unnest = builder_->make<Unnest>(Unnest::Key{
        .input = arrays,
        .unnestExpressions = {array},
        .unnestColumns = {{element}},
        .outputColumns = {element}});
    EXPECT_EQ(costOfEqualityJoin(unnest, right).cardinality, std::nullopt);
  }
}

// Builds a 3-relation hypergraph and verifies that checkConsistency
// rejects it until enough edges connect every relation.
TEST_F(JoinHypergraphTest, connectivity) {
  JoinHypergraph graph;
  const int8_t aId = graph.addRelation(makeLeaf(), 100, {});
  const int8_t bId = graph.addRelation(makeLeaf(), 200, {});
  const int8_t cId = graph.addRelation(makeLeaf(), 300, {});

  VELOX_ASSERT_THROW(graph.checkConsistency(), "not connected");

  RelationSet aSet;
  aSet.add(aId);
  RelationSet bSet;
  bSet.add(bId);
  graph.addEdge(
      JoinEdge{
          aSet,
          bSet,
          aSet,
          bSet,
          ExprVector{makePredicate()},
          ExprVector{makePredicate()},
          ExprVector{},
          velox::core::JoinType::kInner,
          /*nullAware=*/false,
          /*nullAsValue=*/false,
          /*markColumn=*/nullptr,
          /*outputColumns=*/{},
          /*sourceColumns=*/{},
          /*keyShippingEndpoints=*/{}});
  VELOX_ASSERT_THROW(graph.checkConsistency(), "not connected");

  RelationSet cSet;
  cSet.add(cId);
  graph.addEdge(
      JoinEdge{
          bSet,
          cSet,
          bSet,
          cSet,
          ExprVector{makePredicate()},
          ExprVector{makePredicate()},
          ExprVector{},
          velox::core::JoinType::kInner,
          /*nullAware=*/false,
          /*nullAsValue=*/false,
          /*markColumn=*/nullptr,
          /*outputColumns=*/{},
          /*sourceColumns=*/{},
          /*keyShippingEndpoints=*/{}});
  ASSERT_NO_THROW(graph.checkConsistency());
}

// An equality that holds within a relation participates in the transitive
// closure used to validate a plan's join equalities.
TEST_F(JoinHypergraphTest, inputEquality) {
  ColumnCP leftKey = makeColumn("left_key", velox::BIGINT());
  ColumnCP rightKey = makeColumn("right_key", velox::BIGINT());
  ColumnCP firstInputKey = makeColumn("first_input_key", velox::BIGINT());
  ColumnCP secondInputKey = makeColumn("second_input_key", velox::BIGINT());

  JoinHypergraph graph;
  const auto addRelation = [&](const ColumnVector& columns) {
    NodeCP leaf = builder_->makeEmptyValues(columns);
    return RelationSet::singleton(graph.addRelation(
        leaf, 100, PlanObjectSet::fromObjects(leaf->outputColumns())));
  };
  const RelationSet left = addRelation({leftKey});
  const RelationSet right = addRelation({rightKey});
  const RelationSet input = addRelation({firstInputKey, secondInputKey});
  const auto addEdge = [&](RelationSet first,
                           RelationSet second,
                           ExprCP firstKey,
                           ExprCP secondKey) {
    graph.addEdge(
        JoinEdge{
            first,
            second,
            first,
            second,
            ExprVector{firstKey},
            ExprVector{secondKey},
            ExprVector{},
            velox::core::JoinType::kInner,
            /*nullAware=*/false,
            /*nullAsValue=*/false,
            /*markColumn=*/nullptr,
            /*outputColumns=*/{},
            /*sourceColumns=*/{},
            /*keyShippingEndpoints=*/{}});
  };
  addEdge(left, input, leftKey, firstInputKey);
  addEdge(right, input, rightKey, secondInputKey);
  graph.addEquality({firstInputKey, secondInputKey, input});

  VELOX_ASSERT_THROW(
      graph.checkEdgesEnforced({0}), "Plan does not enforce a join equality");

  addEdge(left, right, leftKey, rightKey);
  ASSERT_NO_THROW(graph.checkEdgesEnforced({0, 2}));
}

// A non-inner join remains pinned to its complete normalized operands even
// when its keys reference only one relation on each side.
TEST_F(JoinHypergraphTest, nonInnerEligibility) {
  using velox::core::JoinType;
  struct TestCase {
    JoinType inputType;
    JoinType normalizedType;
    bool rightForm;
  };
  const std::array<TestCase, 4> testCases{{
      {JoinType::kLeft, JoinType::kLeft, false},
      {JoinType::kRight, JoinType::kLeft, true},
      {JoinType::kRightSemiFilter, JoinType::kLeftSemiFilter, true},
      {JoinType::kRightSemiProject, JoinType::kLeftSemiProject, true},
  }};

  for (const auto& testCase : testCases) {
    SCOPED_TRACE(velox::core::JoinTypeName::toName(testCase.inputType));
    NodeCP a = makeLeaf("a");
    NodeCP b = makeLeaf("b");
    NodeCP x = makeLeaf("x");
    JoinCP bx = makeEquiJoin(b, x, JoinType::kInner);
    JoinCP root = testCase.rightForm ? makeEquiJoin(bx, a, testCase.inputType)
                                     : makeEquiJoin(a, bx, testCase.inputType);

    JoinCluster cluster{
        .root = root,
        .leaves = {a, b, x},
        .joins = {root, bx},
    };
    EstimateProvider estimateProvider;
    const JoinHypergraph graph = HypergraphBuilder::build(
        cluster, cluster.leaves, estimateProvider, *builder_);

    const JoinEdge* rootEdge = nullptr;
    for (const auto& edge : graph.edges()) {
      if (edge.joinType() == testCase.normalizedType) {
        rootEdge = &edge;
        break;
      }
    }
    ASSERT_NE(rootEdge, nullptr);

    const RelationSet aSet = RelationSet::singleton(0);
    const RelationSet bSet = RelationSet::singleton(1);
    RelationSet bxSet{bSet};
    bxSet.add(2);
    EXPECT_EQ(rootEdge->leftEndpoints(), aSet);
    EXPECT_EQ(rootEdge->rightEndpoints(), bSet);
    EXPECT_EQ(rootEdge->leftEligibility(), aSet);
    EXPECT_EQ(rootEdge->rightEligibility(), bxSet);
  }
}

TEST_F(JoinHypergraphTest, unsupportedJoinType) {
  NodeCP left = makeLeaf("left_key");
  NodeCP right = makeLeaf("right_key");
  JoinCP root = builder_->make<Join>(Join::Key{
      .left = left,
      .right = right,
      .joinType = velox::core::JoinType::kCountingAnti,
      .leftKeys = {left->outputColumns().front()},
      .rightKeys = {right->outputColumns().front()},
      .outputColumns = left->outputColumns(),
  });
  JoinCluster cluster{
      .root = root,
      .leaves = {left, right},
      .joins = {root},
  };
  EstimateProvider estimateProvider;

  VELOX_ASSERT_THROW(
      HypergraphBuilder::build(
          cluster, cluster.leaves, estimateProvider, *builder_),
      "Unsupported join type in join cluster");
}

// A relation required only for eligibility still belongs to the edge's
// connected component.
TEST_F(JoinHypergraphTest, connectedViaEligibility) {
  JoinHypergraph graph;
  const RelationSet aSet =
      RelationSet::singleton(graph.addRelation(makeLeaf(), 100, {}));
  const RelationSet bSet =
      RelationSet::singleton(graph.addRelation(makeLeaf(), 200, {}));
  const RelationSet xSet =
      RelationSet::singleton(graph.addRelation(makeLeaf(), 300, {}));
  RelationSet rightEligibility{bSet};
  rightEligibility.unionSet(xSet);
  graph.addEdge(
      JoinEdge{
          aSet,
          bSet,
          aSet,
          rightEligibility,
          ExprVector{makePredicate()},
          ExprVector{makePredicate()},
          ExprVector{},
          velox::core::JoinType::kInner,
          /*nullAware=*/false,
          /*nullAsValue=*/false,
          /*markColumn=*/nullptr,
          /*outputColumns=*/{},
          /*sourceColumns=*/{},
          /*keyShippingEndpoints=*/{}});

  RelationSet allRelations{aSet};
  allRelations.unionSet(rightEligibility);
  EXPECT_EQ(graph.connectedComponent(aSet, allRelations), allRelations);
}

// Relation ids are bounded by `RelationSet::kMaxRelations`. The
// 65th addRelation must fail.
TEST_F(JoinHypergraphTest, maxRelations) {
  JoinHypergraph graph;
  for (int i = 0; i < RelationSet::kMaxRelations; ++i) {
    graph.addRelation(makeLeaf(), 100, {});
  }
  VELOX_ASSERT_THROW(
      graph.addRelation(makeLeaf(), 100, {}),
      "exceeds the per-hypergraph relation cap");
}

} // namespace
} // namespace facebook::axiom::optimizer::test
