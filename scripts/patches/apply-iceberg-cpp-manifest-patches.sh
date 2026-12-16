#!/usr/bin/env bash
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

set -euo pipefail

SOURCE_DIR=$1
PATCH_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

apply_manifest_patch() {
  local patch_file=$1
  if patch --dry-run -f -d "${SOURCE_DIR}" -p1 < "${patch_file}" >/dev/null 2>&1; then
    patch -f -d "${SOURCE_DIR}" -p1 < "${patch_file}"
  elif patch --dry-run -f -R -d "${SOURCE_DIR}" -p1 < "${patch_file}" >/dev/null 2>&1; then
    echo "Patch already applied: ${patch_file}"
  else
    echo "Cannot apply required Iceberg patch: ${patch_file}" >&2
    return 1
  fi
}

apply_manifest_patch "${PATCH_DIR}/iceberg-cpp-fixed-partition-values.patch"
apply_manifest_patch "${PATCH_DIR}/iceberg-cpp-manifest-reader.patch"
