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

add_executable(axiom_arrow_ipc_test ArrowIpcTest.cpp)

target_link_libraries(
  axiom_arrow_ipc_test
  axiom_spark_connect
  velox_vector_test_lib
  GTest::gtest
  GTest::gtest_main
)

add_test(NAME axiom_arrow_ipc_test COMMAND axiom_arrow_ipc_test)

add_executable(axiom_spark_types_test SparkTypesTest.cpp)

target_link_libraries(
  axiom_spark_types_test
  axiom_spark_connect
  velox_type
  GTest::gtest
  GTest::gtest_main
)

add_test(NAME axiom_spark_types_test COMMAND axiom_spark_types_test)

add_executable(axiom_spark_conf_test SparkConfTest.cpp)

target_link_libraries(
  axiom_spark_conf_test
  axiom_spark_connect
  axiom_application
  axiom_optimizer_core
  velox_query_config_provider
  velox_exception
  GTest::gmock
  GTest::gtest
  GTest::gtest_main
)

add_test(NAME axiom_spark_conf_test COMMAND axiom_spark_conf_test)
