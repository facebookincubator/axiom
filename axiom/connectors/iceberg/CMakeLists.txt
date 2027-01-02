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
  # Keep the stock checkout separate from previously patched sources.
  SOURCE_DIR
  "${FETCHCONTENT_BASE_DIR}/iceberg-avro-cpp-stock-src"
  SOURCE_SUBDIR
  lang/c++
  ${avro_fetch_options}
)
FetchContent_MakeAvailable(iceberg-avro-cpp)

add_library(axiom_iceberg_avro STATIC IcebergAvroReader.cpp)
target_link_libraries(axiom_iceberg_avro PRIVATE axiom_iceberg_cpp avrocpp_s)

if(AXIOM_BUILD_TESTING)
  add_subdirectory(tests)
endif()
