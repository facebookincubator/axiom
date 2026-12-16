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

include(FetchContent)

find_package(Git REQUIRED)
find_package(BZip2 REQUIRED)
find_package(LibLZMA REQUIRED)
find_package(Snappy CONFIG REQUIRED)
find_package(zstd CONFIG REQUIRED)

set(AVRO_BUILD_STATIC ON)
set(AVRO_BUILD_SHARED OFF)
set(AVRO_BUILD_TESTS OFF)
set(AVRO_BUILD_EXECUTABLES OFF)
set(AVRO_USE_BOOST OFF)

if(CMAKE_VERSION VERSION_GREATER_EQUAL 3.28)
  set(avro_fetch_options EXCLUDE_FROM_ALL)
endif()
# Match the avro-cpp revision pinned by Iceberg C++.
FetchContent_Declare(
  iceberg-avro-cpp
  GIT_REPOSITORY https://github.com/apache/avro.git
  GIT_TAG 3a207fa6e87c535b95eafca4cf5a6ef524d77df2
  SOURCE_SUBDIR
  lang/c++
  PATCH_COMMAND
    ${CMAKE_COMMAND} "-DGIT_EXECUTABLE=${GIT_EXECUTABLE}"
    "-DPATCH_FILE=${CMAKE_CURRENT_LIST_DIR}/avro-manifest-codecs.patch" -P
    "${CMAKE_CURRENT_LIST_DIR}/apply-avro-patch.cmake" ${avro_fetch_options}
)
FetchContent_MakeAvailable(iceberg-avro-cpp)
target_link_libraries(avrocpp_s PRIVATE BZip2::BZip2 LibLZMA::LibLZMA)

add_library(axiom_iceberg_avro STATIC IcebergAvroReader.cpp)
target_link_libraries(axiom_iceberg_avro PRIVATE axiom_iceberg_cpp avrocpp_s)

if(AXIOM_BUILD_TESTING)
  add_subdirectory(tests)
endif()
