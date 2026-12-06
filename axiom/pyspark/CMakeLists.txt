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

add_subdirectory(runners)

file(RELATIVE_PATH EXPLAIN_PROTO_DIR ${PROJECT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR})
set(EXPLAIN_PROTO_SRC "${PROJECT_BINARY_DIR}/${EXPLAIN_PROTO_DIR}/explain.pb.cc")
set(EXPLAIN_PROTO_HDR "${PROJECT_BINARY_DIR}/${EXPLAIN_PROTO_DIR}/explain.pb.h")

find_program(PROTOC_EXECUTABLE protoc REQUIRED)

add_custom_command(
  OUTPUT ${EXPLAIN_PROTO_SRC} ${EXPLAIN_PROTO_HDR}
  COMMAND
    ${PROTOC_EXECUTABLE} --proto_path=${PROJECT_SOURCE_DIR} --cpp_out=${PROJECT_BINARY_DIR}
    ${EXPLAIN_PROTO_DIR}/explain.proto
  WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
  DEPENDS explain.proto
  COMMENT "Generating the AxiomExplain protobuf C++ sources"
)

add_library(collagen_explain_proto ${EXPLAIN_PROTO_SRC})

target_include_directories(collagen_explain_proto PUBLIC ${PROJECT_BINARY_DIR})

target_link_libraries(collagen_explain_proto protobuf::libprotobuf)

add_library(query_planner QueryPlanner.cpp)

target_link_libraries(
  query_planner
  axiom_application
  axiom_common
  axiom_connectors
  axiom_logical_plan
  axiom_optimizer_core
  axiom_optimizer
  velox_memory
  Folly::folly
)

add_library(collagen_service CollagenService.cpp)

target_link_libraries(
  collagen_service
  query_planner
  axiom_application
  collagen_explain_proto
  velox_connector_registry
  velox_query_config_provider
  velox_spark_query_config
  axiom_spark_connect
  axiom_spark_connect_proto
  axiom_sql_spark
  collagen_runners
  axiom_optimizer_core
  axiom_optimizer_multifragment_plan
  velox_memory
  Folly::folly
  gRPC::grpc++
)

add_library(collagen_main CollagenMain.cpp)

target_link_libraries(
  collagen_main
  collagen_service
  collagen_runners
  axiom_cli
  axiom_connectors
  axiom_optimizer_core
  axiom_functions_sparksql
  velox_connector_registry
  velox_file
  velox_functions_spark
  velox_functions_spark_aggregates
  velox_functions_spark_window
  velox_aggregates
  velox_window
  velox_presto_serializer
  velox_memory
  Folly::folly
  gRPC::grpc++
  gflags
)

add_executable(collagen_server CollagenServer.cpp)

target_link_libraries(collagen_server collagen_main Folly::folly)

if(AXIOM_BUILD_TESTING)
  add_executable(collagen_test_server tests/CollagenTestServer.cpp)

  target_link_libraries(
    collagen_test_server
    collagen_main
    axiom_logical_plan_test_table_functions
    Folly::folly
  )
endif()
