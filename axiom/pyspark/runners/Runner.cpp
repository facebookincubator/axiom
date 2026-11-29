/*
 * Copyright (c) Meta Platforms, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "axiom/pyspark/runners/Runner.h"
#include "velox/common/base/Exceptions.h"

namespace axiom::collagen::runner {

Runner::Runner(
    ::facebook::axiom::connector::ConnectorContextPtr connectorContext,
    ::facebook::axiom::connector::ConnectorProperties connectorProperties,
    std::shared_ptr<::facebook::velox::memory::MemoryPool> pool)
    : connectorContext_(std::move(connectorContext)),
      connectorProperties_(std::move(connectorProperties)),
      rootPool_(std::move(pool)) {
  VELOX_CHECK_NOT_NULL(connectorContext_);
  VELOX_CHECK_NOT_NULL(rootPool_, "Memory pool cannot be null");
}

} // namespace axiom::collagen::runner
