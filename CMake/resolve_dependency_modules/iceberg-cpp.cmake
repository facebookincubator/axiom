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

include_guard(GLOBAL)

set(
  AXIOM_ICEBERG_CPP_PREFIX
  "${PROJECT_SOURCE_DIR}/deps-install/iceberg-cpp"
  CACHE PATH
  "Prefix containing the Iceberg C++ package."
)

set(iceberg_DIR "${AXIOM_ICEBERG_CPP_PREFIX}/lib/cmake/iceberg")
if(NOT EXISTS "${iceberg_DIR}/iceberg-config.cmake")
  message(
    FATAL_ERROR
    "Iceberg C++ package not found at ${iceberg_DIR}/iceberg-config.cmake. "
    "Run scripts/setup-iceberg-cpp.sh or set AXIOM_ICEBERG_CPP_PREFIX to its install prefix."
  )
endif()
set(nanoarrow_DIR "${AXIOM_ICEBERG_CPP_PREFIX}/lib/cmake/nanoarrow")
if(NOT EXISTS "${nanoarrow_DIR}/nanoarrow-config.cmake")
  message(
    FATAL_ERROR
    "nanoarrow package not found at ${nanoarrow_DIR}/nanoarrow-config.cmake. "
    "Run scripts/setup-iceberg-cpp.sh to install it alongside Iceberg C++."
  )
endif()
find_package(nanoarrow 0.9.0 EXACT CONFIG REQUIRED NO_DEFAULT_PATH)
set(ICEBERG_CXX20_COMPAT OFF)
find_package(iceberg CONFIG REQUIRED COMPONENTS REST NO_DEFAULT_PATH)

if(TARGET iceberg::nanoarrow_static)
  message(
    FATAL_ERROR
    "Iceberg C++ was built with vendored nanoarrow. "
    "Run scripts/setup-iceberg-cpp.sh so Axiom and Iceberg share the installed nanoarrow."
  )
endif()

if(
  NOT ICEBERG_CXX20_COMPAT
  OR NOT TARGET iceberg::iceberg_rest_static
  OR NOT TARGET iceberg::iceberg_data_static
  OR NOT TARGET iceberg::iceberg_static
  OR TARGET iceberg::iceberg_bundle_static
  OR TARGET iceberg::iceberg_bundle_shared
)
  message(
    FATAL_ERROR
    "Axiom requires the Iceberg C++20-compatible static core, data and REST "
    "libraries built with ICEBERG_BUILD_BUNDLE=OFF. Run scripts/setup-iceberg-cpp.sh."
  )
endif()

include(FetchContent)

block(SCOPE_FOR VARIABLES)
  set(CMAKE_POSITION_INDEPENDENT_CODE ON)
  set(AVRO_BUILD_STATIC ON)
  set(AVRO_BUILD_SHARED OFF)
  set(AVRO_BUILD_TESTS OFF)
  set(AVRO_BUILD_EXECUTABLES OFF)
  set(AVRO_USE_BOOST OFF)

  if(CMAKE_VERSION VERSION_GREATER_EQUAL 3.28)
    set(_fetch_options EXCLUDE_FROM_ALL)
  endif()
  # Match the avro-cpp commit pinned by the Iceberg C++ bundle.
  FetchContent_Declare(
    iceberg-avro-cpp
    GIT_REPOSITORY https://github.com/apache/avro.git
    GIT_TAG 3a207fa6e87c535b95eafca4cf5a6ef524d77df2
    SOURCE_SUBDIR
    lang/c++
    ${_fetch_options}
  )
  FetchContent_MakeAvailable(iceberg-avro-cpp)
endblock()

message(STATUS "Using iceberg-cpp from ${AXIOM_ICEBERG_CPP_PREFIX}")
