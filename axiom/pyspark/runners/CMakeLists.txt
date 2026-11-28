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

add_library(collagen_runners Runner.cpp LocalRunner.cpp)

target_link_libraries(
  collagen_runners
  axiom_application
  axiom_runner_local_runner
  axiom_optimizer_multifragment_plan
  velox_exec_python
  velox_local_exchange_source
  velox_presto_serializer
  velox_memory
  velox_vector
  Folly::folly
)
