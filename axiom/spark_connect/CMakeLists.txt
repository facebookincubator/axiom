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

add_subdirectory(third-party/protos)

if(AXIOM_BUILD_TESTING)
  add_subdirectory(tests)
endif()

add_library(
  axiom_spark_connect
  ArrowIpc.cpp
  ShowStringFormatter.cpp
  SparkConf.cpp
  SparkToAxiom.cpp
  SparkVeloxConverter.cpp
)

target_link_libraries(
  axiom_spark_connect
  axiom_spark_connect_proto
  axiom_common
  axiom_connectors
  axiom_hive_connector_metadata
  axiom_logical_plan
  axiom_logical_plan_builder
  axiom_sql_spark
  velox_hive_config
  velox_arrow_bridge
  velox_presto_coercions
  velox_memory
  velox_type
  velox_vector
  arrow
  fmt::fmt
  Folly::folly
  velox_core
  velox_spark_query_config
)
