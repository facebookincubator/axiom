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

add_library(axiom_functions_prestosql ApproxPercentileCombiner.cpp PrestoFunctions.cpp)

target_link_libraries(
  axiom_functions_prestosql
  axiom_optimizer
  axiom_optimizer_core
  velox_aggregates
  velox_core
  velox_functions_prestosql
  velox_overriding_config_provider
  velox_presto_query_config
  velox_vector_index
  velox_window
  fmt::fmt
)

if(AXIOM_BUILD_TESTING)
  add_subdirectory(tests)
endif()
