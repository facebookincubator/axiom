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

#include <array>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/container/F14Map.h>

#include "axiom/common/ConfigRegistry.h"
#include "axiom/common/SessionConfig.h"
#include "axiom/spark_connect/third-party/protos/base.pb.h" // @manual=fbcode//axiom/spark_connect/third-party/protos:spark_connect_proto-cpp

namespace axiom::spark_connect {

/// The settings of one Spark session, as spark.conf sets and reads them. Spark
/// settings that name an Axiom session property set it:
///
/// | Spark setting                             | Axiom session property   |
/// | ----------------------------------------- | ------------------------ |
/// | spark.axiom.optimizer.<property>          | <optimizer>.<property>   |
/// | spark.velox.<property>                    | <execution>.<property>   |
/// | spark.sql.catalog.<connector>.<property>  | <connector>.<property>   |
/// | spark.<application>.<property>            | <application>.<property> |
/// | spark.sql.ansi.enabled                    | <spark>.ansi_enabled     |
///
/// <application> is the server that hosts the session, such as Collagen or
/// Axel.
///
/// The property must exist and the value must be valid for it, or the setting
/// fails. A spark.sql.catalog setting for a catalog that is not a connector
/// names no property.
///
/// spark.pyspark.python names the interpreter that runs the session's Python
/// UDFs on workers; pythonInterpreter() returns it. spark.archives lists
/// archives for workers to unpack; archives() returns them.
///
/// A setting in kUnimplementedSettings fails unless it has the value listed
/// there, which is also what it reads back as when not set. The session time
/// zone is UTC, whichever setting names it.
///
/// Any other setting is kept and read back, with a warning that it has no
/// effect. A Spark SQL config the session didn't set reads back as Spark's
/// default (SparkConfDefaults.h).
///
///   SparkConf conf{registry, "optimizer", "execution", "spark", "collagen"};
///   conf.apply(request.operation(), response);  // spark.conf.set(...)
///   const auto& session = conf.session();
class SparkConf {
 public:
  /// A Spark setting that changes Spark's results in a way Collagen does not
  /// implement yet.
  struct UnimplementedSetting {
    /// The Spark setting.
    std::string_view key;
    /// The value that matches what Collagen does. Any other fails.
    std::string_view supportedValue;
    /// The error for any other value.
    std::string_view error;
  };

  // TODO: Honor the session time zone, and resolve column names without
  // regard to case, as Spark does by default.
  static constexpr UnimplementedSetting kSessionTimeZone{
      "spark.sql.session.timeZone",
      "UTC",
      "Session time zones other than UTC are not supported"};
  static constexpr UnimplementedSetting kCaseSensitive{
      "spark.sql.caseSensitive",
      "true",
      "Resolving column names without regard to case is not supported"};
  static constexpr std::array<UnimplementedSetting, 2> kUnimplementedSettings{
      kSessionTimeZone,
      kCaseSensitive,
  };

  /// The interpreter that runs the session's Python UDFs on workers.
  static constexpr std::string_view kPythonInterpreter{"spark.pyspark.python"};

  /// Comma-separated archives for workers to unpack, each <uri> or
  /// <uri>#<directory>.
  static constexpr std::string_view kArchives{"spark.archives"};

  /// @param registry The session properties: those of the prefixes below, and
  /// each connector's under its id.
  /// @param optimizerPrefix The prefix of the optimizer's properties.
  /// @param executionPrefix The prefix of Velox's query properties.
  /// @param sparkFunctionsPrefix The prefix of Velox's Spark function
  /// properties.
  /// @param applicationPrefix The prefix of the properties of the server that
  /// hosts the session, such as Collagen or Axel. The registry may have none.
  SparkConf(
      std::shared_ptr<const facebook::axiom::ConfigRegistry> registry,
      std::string_view optimizerPrefix,
      std::string_view executionPrefix,
      std::string_view sparkFunctionsPrefix,
      std::string_view applicationPrefix);

  /// Applies a spark.conf operation, adding what it reads and any warnings to
  /// 'response'.
  void apply(
      const spark::connect::ConfigRequest::Operation& operation,
      spark::connect::ConfigResponse& response);

  /// Returns the Axiom session the settings make up.
  const facebook::axiom::SessionConfig& session() const {
    return session_;
  }

  /// Returns whether spark.sql.ansi.enabled is true.
  bool ansiEnabled() const;

  /// Returns the interpreter spark.pyspark.python names, if the session set it.
  std::optional<std::string> pythonInterpreter() const;

  /// Returns the entries of spark.archives, trimmed, with empty entries
  /// skipped. Empty if the session didn't set it.
  std::vector<std::string> archives() const;

 private:
  // Returns the Axiom session property Spark setting 'key' names, if any.
  std::optional<std::string> axiomName(std::string_view key) const;

  // Returns the value of 'key': as set, else the value an unimplemented
  // setting has, else the default of the session property it names.
  std::optional<std::string> value(const std::string& key) const;

  // Sets 'key' to 'value', adding a warning to 'response' if it has no effect.
  void set(
      const std::string& key,
      const std::string& value,
      spark::connect::ConfigResponse& response);

  // Unsets 'key', returning the session property it names to its default.
  void unset(const std::string& key);

  // The session properties of the prefixes the constructor names, and of the
  // connectors.
  const std::shared_ptr<const facebook::axiom::ConfigRegistry> registry_;
  // The start of each Spark setting that names a session property, and the
  // start of the property: the optimizer's, Velox's and the application's.
  const std::vector<std::pair<std::string, std::string>> prefixes_;
  // The registry's prefixes that are not connectors: the optimizer's, Velox's,
  // Velox's Spark functions' and the application's.
  const std::vector<std::string> componentPrefixes_;
  // The session property spark.sql.ansi.enabled names.
  const std::string ansiEnabledProperty_;
  // The session property of the session time zone.
  const std::string timeZoneProperty_;
  // The session properties the settings set.
  facebook::axiom::SessionConfig session_;
  // The settings as spark.conf set them, by Spark key.
  folly::F14FastMap<std::string, std::string> settings_;
};

} // namespace axiom::spark_connect
