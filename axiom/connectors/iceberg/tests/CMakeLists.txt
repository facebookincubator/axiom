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

if(CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
  cmake_minimum_required(VERSION 3.28)
  project(axiom_iceberg_tests LANGUAGES C CXX)

  enable_testing()
  find_package(GTest CONFIG REQUIRED)

  get_filename_component(axiom_source_dir "${CMAKE_CURRENT_SOURCE_DIR}/../../../.." ABSOLUTE)
  list(PREPEND CMAKE_MODULE_PATH "${axiom_source_dir}/CMake/resolve_dependency_modules")
  set(
    AXIOM_ICEBERG_CPP_PREFIX
    "${axiom_source_dir}/deps-install/iceberg-cpp"
    CACHE PATH
    "Prefix containing the Iceberg C++ package."
  )
  # The standalone project adds the test target below.
  set(AXIOM_BUILD_TESTING OFF)
  add_subdirectory(.. iceberg)
endif()

add_executable(axiom_iceberg_avro_reader_test IcebergAvroReaderTest.cpp)
target_compile_features(axiom_iceberg_avro_reader_test PRIVATE cxx_std_20)
target_include_directories(
  axiom_iceberg_avro_reader_test
  PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../../../.."
)
target_link_libraries(
  axiom_iceberg_avro_reader_test
  PRIVATE axiom_iceberg_cpp avrocpp_s GTest::gtest_main
)
add_test(NAME axiom_iceberg_avro_reader_test COMMAND axiom_iceberg_avro_reader_test)
