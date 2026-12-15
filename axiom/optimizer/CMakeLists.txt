# Copyright (c) Meta Platforms, Inc. and its affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

if(AXIOM_BUILD_TESTING OR AXIOM_BUILD_TEST_UTILS)
  add_subdirectory(tests)
endif()

add_library(
  axiom_optimizer_multifragment_plan
  MultiFragmentPlan.cpp
  MultiFragmentPlanPrinter.cpp
  NodePrediction.cpp
)

target_link_libraries(
  axiom_optimizer_multifragment_plan
  velox_common_base
  velox_memory
  velox_core
  Folly::folly
  fmt::fmt
)

add_library(
  axiom_optimizer_core
  BitSet.cpp
  ConstantExprEvaluator.cpp
  ConstantFold.cpp
  Cost.cpp
  Domain.cpp
  ExplainIo.cpp
  ExprEstimator.cpp
  Filters.cpp
  FunctionRegistry.cpp
  JoinConstraints.cpp
  OptimizerOptions.cpp
  PlanAndStats.cpp
  PlanObject.cpp
  PlanUtils.cpp
  QueryGraph.cpp
  QueryGraphContext.cpp
  Schema.cpp
  SelectivityEngine.cpp
  StatsFilterSelectivityEstimator.cpp
  ToSubfield.cpp
  UnionConstraints.cpp
  WriteStatsBuilder.cpp
)

target_link_libraries(
  axiom_optimizer_core
  velox_core
  velox_exec
  axiom_common
  axiom_connectors
  axiom_logical_plan
  axiom_optimizer_multifragment_plan
  velox_async_rpc_function_registry
  velox_connector
  velox_function_registry
)

add_library(
  axiom_optimizer
  AggregateRecovery.cpp
  AlgebraicProperties.cpp
  Builder.cpp
  ColumnAccess.cpp
  ConnectorPushdownPass.cpp
  CostModel.cpp
  DecorrelatePass.cpp
  DPhyp.cpp
  EmitPass.cpp
  EstimateLeafStatsPass.cpp
  EstimateProvider.cpp
  ExprEmitter.cpp
  ExprFactory.cpp
  ExprSimplifier.cpp
  FoldMetadataAggregatePass.cpp
  GroupedRead.cpp
  HypergraphBuilder.cpp
  ImpliedFilters.cpp
  JoinCluster.cpp
  JoinCondition.cpp
  JoinFanout.cpp
  JoinHypergraph.cpp
  JoinPartitioning.cpp
  JoinPredicatePlacement.cpp
  JoinSimplifier.cpp
  JoinTreeEmitter.cpp
  LimitAndOrderPass.cpp
  LowerRepeatPass.cpp
  MarkFilterFusion.cpp
  MemoOp.cpp
  Node.cpp
  NodePrinter.cpp
  NodeSimplifier.cpp
  NonNullOutput.cpp
  Optimize.cpp
  OuterJoinReduction.cpp
  PhysicalJoin.cpp
  PhysicalPlanAndEmit.cpp
  PhysicalProperties.cpp
  PlanPhysicalPass.cpp
  PlanSet.cpp
  PlanSubstitutions.cpp
  PrecomputeProjections.cpp
  ProjectionPlacement.cpp
  ProjectionPushdown.cpp
  PushdownAndPrunePass.cpp
  RedundantKeys.cpp
  RelationalProperties.cpp
  TableAccessHandle.cpp
  GraphMatchLowering.cpp
  TranslatePass.cpp
  Translator.cpp
  VectorIndexSearch.cpp
  VeloxExprImporter.cpp
)

target_link_libraries(
  axiom_optimizer
  axiom_common
  axiom_connectors
  axiom_logical_plan
  axiom_optimizer_core
  velox_common_base
  velox_core
  velox_exec
  velox_expression
  velox_type
  velox_vector
  velox_vector_index
)

add_subdirectory(v1)
