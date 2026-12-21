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

#include "axiom/optimizer/MemoOp.h"

#include <folly/container/F14Map.h>

#include "axiom/optimizer/Node.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::axiom::optimizer {

namespace {

const folly::F14FastMap<MemoOpKind, std::string_view>& memoOpKindNames() {
  static const folly::F14FastMap<MemoOpKind, std::string_view> kNames = {
      {MemoOpKind::kLeaf, "Leaf"},
      {MemoOpKind::kJoin, "Join"},
      {MemoOpKind::kUnnest, "Unnest"},
      {MemoOpKind::kExchange, "Exchange"},
      {MemoOpKind::kKeyShippingJoin, "KeyShippingJoin"},
  };
  return kNames;
}

RelationSet combinedCover(MemoOpCP left, MemoOpCP right) {
  RelationSet result{left->cover()};
  result.unionSet(right->cover());
  return result;
}

// A join keeps its probe input's order when it keeps that input's rows. A
// key-shipping join lowers to several joins and exchanges and keeps none.
DriverOrderVector joinOutputDriverOrder(
    MemoOpKind kind,
    MemoOpCP left,
    velox::core::JoinType joinType,
    bool reversedAnti) {
  if (kind == MemoOpKind::kJoin &&
      Join::preservedSides(JoinOp::emittedJoinType(joinType, reversedAnti))
          .left) {
    return left->outputDriverOrder();
  }
  return {};
}

RelationSet expandedCover(MemoOpCP input, RelationSet unnestRelation) {
  RelationSet result{input->cover()};
  result.unionSet(unnestRelation);
  return result;
}

} // namespace

AXIOM_DEFINE_ENUM_NAME(MemoOpKind, memoOpKindNames);

JoinOp::JoinOp(
    Cost cost,
    MemoOpCP leftChild,
    MemoOpCP rightChild,
    size_t edge,
    velox::core::JoinType type,
    bool reversedAnti,
    std::vector<size_t> keyEdges,
    std::vector<size_t> filterEdges,
    Partitioning outputPartitioning)
    : JoinOp{
          MemoOpKind::kJoin,
          cost,
          leftChild,
          rightChild,
          edge,
          type,
          reversedAnti,
          std::move(keyEdges),
          std::move(filterEdges),
          std::move(outputPartitioning)} {}

JoinOp::JoinOp(
    MemoOpKind kind,
    Cost cost,
    MemoOpCP leftChild,
    MemoOpCP rightChild,
    size_t edge,
    velox::core::JoinType type,
    bool reversedAnti,
    std::vector<size_t> keyEdges,
    std::vector<size_t> filterEdges,
    Partitioning outputPartitioning)
    : MemoOp{cost, kind, std::move(outputPartitioning), joinOutputDriverOrder(kind, leftChild, type, reversedAnti)},
      left{leftChild},
      right{rightChild},
      edgeIndex{edge},
      joinType{type},
      reversedAnti{reversedAnti},
      keyEdges{std::move(keyEdges)},
      filterEdges{std::move(filterEdges)},
      cover_{combinedCover(leftChild, rightChild)} {}

KeyShippingJoinOp::KeyShippingJoinOp(
    Cost cost,
    MemoOpCP probe,
    MemoOpCP build,
    size_t edge,
    velox::core::JoinType type,
    std::vector<uint32_t> keyPositions,
    uint32_t returnPosition,
    ExprVector buildKeys,
    int32_t numProbeTasks)
    : JoinOp{
          MemoOpKind::kKeyShippingJoin,
          cost,
          probe,
          build,
          edge,
          type,
          /*reversedAnti=*/false,
          /*keyEdges=*/{},
          /*filterEdges=*/{},
          probe->outputPartitioning()},
      keyPositions{std::move(keyPositions)},
      returnPosition{returnPosition},
      buildKeys{std::move(buildKeys)},
      numProbeTasks{numProbeTasks} {
  VELOX_CHECK(
      type == velox::core::JoinType::kInner ||
          type == velox::core::JoinType::kLeft,
      "Key-shipping join must be inner or left: {}",
      velox::core::JoinTypeName::toName(type));
  VELOX_CHECK(
      probe->is(MemoOpKind::kLeaf) && build->is(MemoOpKind::kLeaf),
      "Key-shipping join inputs must be leaves");
  VELOX_CHECK_EQ(
      this->keyPositions.size(),
      this->buildKeys.size(),
      "Key-shipping join must have one build key per probe key");
  VELOX_CHECK_GE(numProbeTasks, 1);
}

velox::core::JoinType JoinOp::emittedJoinType(
    velox::core::JoinType joinType,
    bool reversedAnti) {
  if (!reversedAnti) {
    return joinType;
  }
  VELOX_CHECK_EQ(joinType, velox::core::JoinType::kAnti);
  return velox::core::JoinType::kRightSemiProject;
}

UnnestOp::UnnestOp(
    Cost cost,
    MemoOpCP inputChild,
    size_t edge,
    RelationSet unnestRelation,
    std::vector<size_t> filterEdges)
    // Unnest expands each row in place, so the input's partitioning and order
    // survive.
    : MemoOp{
          cost,
          MemoOpKind::kUnnest,
          inputChild->outputPartitioning(),
          inputChild->outputDriverOrder()},
      input{inputChild},
      edgeIndex{edge},
      filterEdges{std::move(filterEdges)},
      cover_{expandedCover(inputChild, unnestRelation)} {}

} // namespace facebook::axiom::optimizer
