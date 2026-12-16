#!/usr/bin/env bash
#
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

ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
DEPENDENCY_DIR=${DEPENDENCY_DIR:-"${ROOT_DIR}/deps-download"}
INSTALL_PREFIX=${INSTALL_PREFIX:-"${ROOT_DIR}/deps-install"}
mkdir -p "${INSTALL_PREFIX}"
INSTALL_PREFIX=$(cd "${INSTALL_PREFIX}" && pwd -P)

source "${ROOT_DIR}/velox/scripts/setup-helper-functions.sh"
CURL_OPTIONS="${CURL_OPTIONS} --fail"

ICEBERG_CPP_VERSION=0.5.0
ICEBERG_CPP_SHA256=2232a9737fef778dfe3dc48fe06c9415eed169a5c10fd99f20b7f8391ea6476a
# Match the nanoarrow source pinned by Iceberg C++.
NANOARROW_RELEASE=apache-arrow-nanoarrow-0.9.0
NANOARROW_SHA256=801200a0e95e869d5c4bdeb5b535dba58551482bb782b7dc8bd599c8b6e8cacf

wget_and_untar \
  "https://github.com/apache/iceberg-cpp/releases/download/v${ICEBERG_CPP_VERSION}/apache-iceberg-cpp-${ICEBERG_CPP_VERSION}.tar.gz" \
  iceberg-cpp
printf '%s  %s\n' "${ICEBERG_CPP_SHA256}" "${DEPENDENCY_DIR}/iceberg-cpp/iceberg-cpp.tar.gz" |
  shasum -a 256 --check
bash "${ROOT_DIR}/scripts/patches/apply-iceberg-cpp-manifest-patches.sh" \
  "${DEPENDENCY_DIR}/iceberg-cpp"

wget_and_untar \
  "https://archive.apache.org/dist/arrow/${NANOARROW_RELEASE}/${NANOARROW_RELEASE}.tar.gz" \
  "${NANOARROW_RELEASE}"
printf '%s  %s\n' "${NANOARROW_SHA256}" "${DEPENDENCY_DIR}/${NANOARROW_RELEASE}/${NANOARROW_RELEASE}.tar.gz" |
  shasum -a 256 --check
cmake_install_dir "${NANOARROW_RELEASE}" \
  -DBUILD_SHARED_LIBS=OFF \
  -DNANOARROW_INSTALL_SHARED=OFF

# Iceberg's sources build as C++23, but Axiom includes its public headers as C++20.
cmake_install_dir iceberg-cpp \
  -DICEBERG_CXX20_COMPAT=ON \
  -DICEBERG_BUILD_STATIC=ON \
  -DICEBERG_BUILD_SHARED=OFF \
  -DICEBERG_BUILD_TESTS=OFF \
  -DICEBERG_BUILD_REST=ON \
  -DICEBERG_BUILD_BUNDLE=OFF \
  -DICEBERG_ENCRYPTION=ON
