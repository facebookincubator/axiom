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

add_library(
  axiom_connectors
  ConnectorContext.cpp
  ConnectorMetadata.cpp
  ConnectorMetadataRegistry.cpp
  SchemaResolver.cpp
  TableDefinition.cpp
  VectorIndex.cpp
)

target_link_libraries(
  axiom_connectors
  axiom_common
  velox_common_base
  velox_memory
  velox_connector
  velox_core
  velox_file
  velox_vector_index_settings
  Folly::folly
)

add_subdirectory(file)
add_subdirectory(system)

if(VELOX_ENABLE_HIVE_CONNECTOR)
  add_subdirectory(hive)
endif()

if(AXIOM_ENABLE_ICEBERG_CPP)
  add_subdirectory(iceberg)
endif()

if(VELOX_ENABLE_TPCH_CONNECTOR)
  add_subdirectory(tpch)
endif()

if(AXIOM_BUILD_TESTING OR AXIOM_BUILD_TEST_UTILS)
  add_subdirectory(tests)
endif()
