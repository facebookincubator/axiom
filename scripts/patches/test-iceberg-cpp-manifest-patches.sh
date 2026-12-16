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

# Copy the patched files from the setup build so this test never alters the
# dependency checkout. Verify that both pristine and prepatched local sources
# produce the same result.
PATCHED_SOURCE=$1
PATCH_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
TEST_DIR=$(mktemp -d)
trap 'rm -rf "${TEST_DIR}"' EXIT

FILES=$(awk '/^--- a\// {print substr($2, 3)}' "${PATCH_DIR}"/iceberg-cpp-*.patch | sort -u)
while IFS= read -r file; do
  mkdir -p "${TEST_DIR}/$(dirname "$file")"
  cp "${PATCHED_SOURCE}/${file}" "${TEST_DIR}/${file}"
done <<< "${FILES}"

patch -f -R -d "${TEST_DIR}" -p1 < "${PATCH_DIR}/iceberg-cpp-manifest-reader.patch"
patch -f -R -d "${TEST_DIR}" -p1 < "${PATCH_DIR}/iceberg-cpp-fixed-partition-values.patch"

for attempt in pristine prepatched; do
  echo "Testing manifest patches on ${attempt} local sources"
  bash "${PATCH_DIR}/apply-iceberg-cpp-manifest-patches.sh" "${TEST_DIR}"
  while IFS= read -r file; do
    cmp "${PATCHED_SOURCE}/${file}" "${TEST_DIR}/${file}"
  done <<< "${FILES}"
done
