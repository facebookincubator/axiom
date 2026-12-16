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

add_executable(axiom_iceberg_avro_reader_test IcebergAvroReaderTest.cpp)
target_compile_definitions(
  axiom_iceberg_avro_reader_test
  PRIVATE AXIOM_ICEBERG_FIXTURE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/fixtures"
)
target_link_libraries(
  axiom_iceberg_avro_reader_test
  PRIVATE axiom_iceberg_avro axiom_iceberg_cpp avrocpp_s GTest::gtest_main
)
add_test(NAME axiom_iceberg_avro_reader_test COMMAND axiom_iceberg_avro_reader_test)
