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

"""Prints SparkConfDefaults.h: each public Spark SQL config with its default,
as SET -v lists them on a local Spark session of the PySpark version this
binary links. A default that refers to a config SET -v doesn't list is
replaced with that config's value. Configs without a default, and the two whose
default depends on the environment, are listed commented out, with the reason.

    buck run fbcode//axiom/spark_connect:generate_spark_conf_defaults \\
        > axiom/spark_connect/SparkConfDefaults.h
"""

import json
import sys

from pyspark.sql import SparkSession

_HEADER = """\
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

// {generated} by generate_spark_conf_defaults.py from Spark {version}.

#pragma once

#include <array>
#include <string_view>
#include <utility>

namespace axiom::spark_connect {{

/// Each public Spark SQL config with its default, as SET -v lists them. A
/// default of the form "<value of KEY>" is the value of config KEY.
// clang-format off
inline constexpr std::array<std::pair<std::string_view, std::string_view>, {size}>
    kSparkConfDefaults{{{{
"""

_FOOTER = """\
}};
// clang-format on

} // namespace axiom::spark_connect
"""

# What SET -v shows for a config without a default.
_UNDEFINED = "<undefined>"

# Configs whose default depends on the environment Spark runs in: the JVM's time
# zone and the working directory.
_MACHINE_DEFAULTS = {"spark.sql.session.timeZone", "spark.sql.warehouse.dir"}

_REFERENCE_PREFIX = "<value of "


def main() -> None:
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    try:
        listed = {row.key: row.value for row in spark.sql("SET -v").collect()}
        # Each config's default, or None with the reason it has none here.
        defaults: dict[str, tuple[str | None, str]] = {}
        for key, value in listed.items():
            if key in _MACHINE_DEFAULTS:
                defaults[key] = (None, "Default depends on the environment")
            elif value is None or value == _UNDEFINED:
                defaults[key] = (None, "No default")
            elif (
                value.startswith(_REFERENCE_PREFIX)
                and value[len(_REFERENCE_PREFIX) : -1] not in listed
            ):
                resolved = spark.conf.get(key)
                defaults[key] = (
                    (resolved, "")
                    if resolved is not None
                    else (None, f"No default: {value}")
                )
            else:
                defaults[key] = (value, "")
        version = spark.version
    finally:
        spark.stop()
    size = sum(1 for value, _ in defaults.values() if value is not None)
    sys.stdout.write(
        _HEADER.format(generated="@" + "generated", version=version, size=size)
    )
    group = None
    for key, (value, reason) in sorted(defaults.items()):
        # Groups configs by the first three parts of the key, such as
        # spark.sql.adaptive, with a blank line between groups.
        key_group = ".".join(key.split(".")[:3])
        if group is not None and key_group != group:
            sys.stdout.write("\n")
        group = key_group
        if value is None:
            sys.stdout.write(f"    // {json.dumps(key)}: {reason}.\n")
        else:
            sys.stdout.write(f"    {{{json.dumps(key)}, {json.dumps(value)}}},\n")
    sys.stdout.write(_FOOTER)
