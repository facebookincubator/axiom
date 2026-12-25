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

file(RELATIVE_PATH PROTO_DIR ${PROJECT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR})
set(TABLE_FUNCTION_PROTO_SRC "${PROJECT_BINARY_DIR}/${PROTO_DIR}/table_function.pb.cc")
set(TABLE_FUNCTION_PROTO_HDR "${PROJECT_BINARY_DIR}/${PROTO_DIR}/table_function.pb.h")

find_program(PROTOC_EXECUTABLE protoc REQUIRED)

add_custom_command(
  OUTPUT ${TABLE_FUNCTION_PROTO_SRC} ${TABLE_FUNCTION_PROTO_HDR}
  COMMAND
    ${PROTOC_EXECUTABLE} --proto_path=${PROJECT_SOURCE_DIR} --cpp_out=${PROJECT_BINARY_DIR}
    ${PROTO_DIR}/table_function.proto
  WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
  DEPENDS table_function.proto
  COMMENT "Generating the TableFunctionCall protobuf C++ sources"
)

add_library(axiom_spark_connect_table_function_proto ${TABLE_FUNCTION_PROTO_SRC})

target_include_directories(axiom_spark_connect_table_function_proto PUBLIC ${PROJECT_BINARY_DIR})

target_link_libraries(axiom_spark_connect_table_function_proto protobuf::libprotobuf)

set(EXPLAIN_PROTO_SRC "${PROJECT_BINARY_DIR}/${PROTO_DIR}/explain.pb.cc")
set(EXPLAIN_PROTO_HDR "${PROJECT_BINARY_DIR}/${PROTO_DIR}/explain.pb.h")

add_custom_command(
  OUTPUT ${EXPLAIN_PROTO_SRC} ${EXPLAIN_PROTO_HDR}
  COMMAND
    ${PROTOC_EXECUTABLE} --proto_path=${PROJECT_SOURCE_DIR} --cpp_out=${PROJECT_BINARY_DIR}
    ${PROTO_DIR}/explain.proto
  WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
  DEPENDS explain.proto
  COMMENT "Generating the AxiomExplain protobuf C++ sources"
)

add_library(axiom_spark_connect_explain_proto ${EXPLAIN_PROTO_SRC})

target_include_directories(axiom_spark_connect_explain_proto PUBLIC ${PROJECT_BINARY_DIR})

target_link_libraries(axiom_spark_connect_explain_proto protobuf::libprotobuf)

add_library(axiom_spark_connect_explain_request ExplainRequest.cpp)

target_link_libraries(
  axiom_spark_connect_explain_request
  axiom_spark_connect_explain_proto
  axiom_spark_connect_proto
  axiom_common
  velox_exception
  fmt::fmt
)

add_library(
  axiom_spark_connect
  ArrowIpc.cpp
  ShowStringFormatter.cpp
  SparkConf.cpp
  SparkToAxiom.cpp
  SparkTypes.cpp
)

target_link_libraries(
  axiom_spark_connect
  axiom_spark_connect_proto
  axiom_spark_connect_table_function_proto
  axiom_common
  axiom_connectors
  axiom_hive_connector_metadata
  axiom_logical_plan
  axiom_logical_plan_builder
  axiom_sql_spark
  velox_hive_config
  velox_arrow_bridge
  velox_spark_coercions
  velox_memory
  velox_type
  velox_vector
  arrow
  fmt::fmt
  Folly::folly
  velox_core
  velox_spark_query_config
)
