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
INSTALL_PREFIX=${INSTALL_PREFIX:-"${ICEBERG_CPP_INSTALL_PREFIX:-${ROOT_DIR}/deps-install}"}
BUILD_THREADS=${BUILD_THREADS:-${NUM_THREADS:-}}
mkdir -p "${INSTALL_PREFIX}"
INSTALL_PREFIX=$(cd "${INSTALL_PREFIX}" && pwd -P)

source "${ROOT_DIR}/velox/scripts/setup-helper-functions.sh"
CURL_OPTIONS="${CURL_OPTIONS} --fail"

ICEBERG_CPP_REVISION=${ICEBERG_CPP_REVISION:-8d812906663a33bfd30a4abee4b951678a3ea263}
ICEBERG_CPP_SHA256=${ICEBERG_CPP_SHA256:-ed36a1f6df4228767f68d8661343aad4f90e2b92539ba29ce4d6f92770faa05d}
ICEBERG_CPP_URL=${ICEBERG_CPP_URL:-"https://github.com/apache/iceberg-cpp/archive/${ICEBERG_CPP_REVISION}.tar.gz"}
# Match the nanoarrow source pinned by Iceberg C++.
NANOARROW_RELEASE=apache-arrow-nanoarrow-0.9.0
NANOARROW_SHA256=801200a0e95e869d5c4bdeb5b535dba58551482bb782b7dc8bd599c8b6e8cacf

ICEBERG_DIR=iceberg-cpp
if [[ -n "${ICEBERG_CPP_SOURCE_DIR:-}" ]]; then
  ICEBERG_DIR=iceberg-cpp-local
  LOCAL_SOURCE=$(cd "${ICEBERG_CPP_SOURCE_DIR}" && pwd -P)
  mkdir -p "${DEPENDENCY_DIR}/${ICEBERG_DIR}"
  STAGING_DIR=$(cd "${DEPENDENCY_DIR}/${ICEBERG_DIR}" && pwd -P)
  if [[ "${LOCAL_SOURCE%/}/" == "${STAGING_DIR%/}/"* ||
        "${STAGING_DIR%/}/" == "${LOCAL_SOURCE%/}/"* ]]; then
    echo "ICEBERG_CPP_SOURCE_DIR (${LOCAL_SOURCE}) overlaps the staging directory (${STAGING_DIR})" >&2
    exit 1
  fi
  rsync -a --delete --exclude .git --exclude _build/ "${LOCAL_SOURCE}/" "${STAGING_DIR}/"
else
  wget_and_untar "${ICEBERG_CPP_URL}" "${ICEBERG_DIR}"
  printf '%s  %s\n' "${ICEBERG_CPP_SHA256}" "${DEPENDENCY_DIR}/${ICEBERG_DIR}/${ICEBERG_DIR}.tar.gz" |
    shasum -a 256 --check
fi

wget_and_untar \
  "https://archive.apache.org/dist/arrow/${NANOARROW_RELEASE}/${NANOARROW_RELEASE}.tar.gz" \
  "${NANOARROW_RELEASE}"
printf '%s  %s\n' "${NANOARROW_SHA256}" "${DEPENDENCY_DIR}/${NANOARROW_RELEASE}/${NANOARROW_RELEASE}.tar.gz" |
  shasum -a 256 --check
cmake_install_dir "${NANOARROW_RELEASE}" \
  -DBUILD_SHARED_LIBS=OFF \
  -DNANOARROW_INSTALL_SHARED=OFF \
  -DNANOARROW_NAMESPACE=AxiomNanoarrow

# Iceberg's sources build as C++23, but Axiom includes its public headers as C++20.
ICEBERG_CMAKE_ARGS=(
  -DICEBERG_CXX20_COMPAT=ON
  -DICEBERG_BUILD_STATIC=ON
  -DICEBERG_BUILD_SHARED=OFF
  -DICEBERG_BUILD_TESTS=OFF
  -DICEBERG_BUILD_BENCHMARKS=OFF
  -DICEBERG_BUILD_REST=ON
  -DICEBERG_BUILD_REST_INTEGRATION_TESTS=OFF
  -DICEBERG_BUILD_HIVE=OFF
  -DICEBERG_BUILD_SQL_CATALOG=OFF
  -DICEBERG_BUILD_BUNDLE=OFF
  -DICEBERG_BUNDLE_AWSSDK=OFF
  -DICEBERG_BUNDLE_THRIFT=OFF
  -DICEBERG_S3=OFF
  -DICEBERG_SIGV4=OFF
  -DFETCHCONTENT_TRY_FIND_PACKAGE_MODE=ALWAYS
  -DCMAKE_FIND_PACKAGE_PREFER_CONFIG=ON
)
if [[ -n "${EXTRA_CMAKE_FLAGS:-}" ]]; then
  read -r -a EXTRA_ARGS <<<"${EXTRA_CMAKE_FLAGS}"
  ICEBERG_CMAKE_ARGS+=("${EXTRA_ARGS[@]}")
fi

EXTRA_PKG_CXXFLAGS="${EXTRA_PKG_CXXFLAGS} ${CMAKE_CXX_FLAGS:-} -Wno-deprecated-declarations" \
  cmake_install_dir "${ICEBERG_DIR}" "${ICEBERG_CMAKE_ARGS[@]}"
