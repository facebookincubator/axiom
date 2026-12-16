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
#pragma once

#include <memory>
#include <string>
#include <type_traits>
#include "velox/common/Casts.h"
#include "velox/connectors/Connector.h"

namespace facebook::axiom::connector {

/// Axiom's handle for a table read. Wraps the Velox table handle Velox
/// execution uses and may carry coordinator-only information that must not
/// be serialized to Velox, such as a partition filter.
///
/// A connector with no coordinator-only information constructs this class
/// directly. A connector that needs coordinator-only information subclasses
/// it and adds its own accessors:
///
///   class PartitionFilterReadHandle : public ConnectorReadHandle {
///    public:
///     PartitionFilterReadHandle(
///         velox::connector::ConnectorTableHandlePtr veloxHandle,
///         velox::core::TypedExprPtr partitionFilter)
///         : ConnectorReadHandle(std::move(veloxHandle)),
///           partitionFilter_(std::move(partitionFilter)) {}
///
///     const velox::core::TypedExprPtr& partitionFilter() const {
///       return partitionFilter_;
///     }
///
///     std::string toString() const override {
///       return fmt::format(
///           "{} partition filter: {}",
///           veloxHandle()->toString(),
///           partitionFilter_->toString());
///     }
///
///    private:
///     const velox::core::TypedExprPtr partitionFilter_;
///   };
///
/// The connector's split manager then reads the filter from the handle it
/// receives:
///
///   const auto& filter =
///       readHandle->asChecked<PartitionFilterReadHandle>()->partitionFilter();
class ConnectorReadHandle {
 public:
  explicit ConnectorReadHandle(
      velox::connector::ConnectorTableHandlePtr veloxHandle)
      : veloxHandle_{std::move(veloxHandle)} {
    VELOX_CHECK_NOT_NULL(veloxHandle_);
  }

  virtual ~ConnectorReadHandle() = default;

  /// Not copyable: a copy through the base class would drop a subclass's
  /// coordinator-only information.
  ConnectorReadHandle(const ConnectorReadHandle&) = delete;
  ConnectorReadHandle& operator=(const ConnectorReadHandle&) = delete;

  /// Returns the Velox table handle Velox execution reads with.
  const velox::connector::ConnectorTableHandlePtr& veloxHandle() const {
    return veloxHandle_;
  }

  /// Returns a human-readable description of this handle. Plan printing
  /// shows it, and the v1 optimizer keys its sampled selectivity history by
  /// it. Returns the Velox handle's description. Subclasses carrying
  /// coordinator-only information include that information in addition to
  /// the wrapped handle's description.
  virtual std::string toString() const {
    return veloxHandle_->toString();
  }

  /// Returns this object as type 'T', or nullptr if it is not of that type.
  template <typename T>
  const T* as() const {
    static_assert(
        std::is_base_of_v<ConnectorReadHandle, T>,
        "T must derive from ConnectorReadHandle");
    return dynamic_cast<const T*>(this);
  }

  /// Returns this object as type 'T'. Throws if it is not of that type.
  template <typename T>
  const T* asChecked() const {
    static_assert(
        std::is_base_of_v<ConnectorReadHandle, T>,
        "T must derive from ConnectorReadHandle");
    return velox::checkedPointerCast<const T>(this);
  }

 private:
  const velox::connector::ConnectorTableHandlePtr veloxHandle_;
};

using ConnectorReadHandlePtr = std::shared_ptr<const ConnectorReadHandle>;

} // namespace facebook::axiom::connector
