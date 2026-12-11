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

include(iceberg-cpp)

# Keep exactly one Iceberg reader registry for the connector and its consumers.
add_library(axiom_iceberg_cpp SHARED IcebergAvroReader.cpp)
target_include_directories(axiom_iceberg_cpp PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../../..")
target_compile_features(axiom_iceberg_cpp PRIVATE cxx_std_20)
# Put both dependents before core so CMake links the whole core archive once.
target_link_libraries(
  axiom_iceberg_cpp
  PRIVATE
    iceberg::iceberg_data_static
    iceberg::iceberg_rest_static
    iceberg::iceberg_static
    avrocpp_s
  INTERFACE
    "$<COMPILE_ONLY:iceberg::iceberg_rest_static>"
    "$<COMPILE_ONLY:iceberg::iceberg_data_static>"
)
foreach(
  _target
  IN
  ITEMS iceberg::iceberg_static iceberg::iceberg_data_static iceberg::iceberg_rest_static
)
  set_property(TARGET axiom_iceberg_cpp PROPERTY LINK_LIBRARY_OVERRIDE_${_target} WHOLE_ARCHIVE)
endforeach()

if(AXIOM_BUILD_TESTING)
  add_subdirectory(tests)
endif()
