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

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT_DIR=$(cd "${SCRIPT_DIR}/.." && pwd)

ICEBERG_CPP_REVISION=${ICEBERG_CPP_REVISION:-8d812906663a33bfd30a4abee4b951678a3ea263}
ICEBERG_CPP_SHA256=${ICEBERG_CPP_SHA256:-ed36a1f6df4228767f68d8661343aad4f90e2b92539ba29ce4d6f92770faa05d}
ICEBERG_CPP_URL=${ICEBERG_CPP_URL:-"https://github.com/apache/iceberg-cpp/archive/${ICEBERG_CPP_REVISION}.tar.gz"}
# Match the nanoarrow source pinned by the Iceberg C++ revision above.
NANOARROW_VERSION=0.9.0
NANOARROW_SHA256=801200a0e95e869d5c4bdeb5b535dba58551482bb782b7dc8bd599c8b6e8cacf
DEPENDENCY_DIR=${DEPENDENCY_DIR:-"${ROOT_DIR}/deps-download"}
INSTALL_PREFIX=${ICEBERG_CPP_INSTALL_PREFIX:-"${ROOT_DIR}/deps-install/iceberg-cpp"}
SOURCE_DIR="${DEPENDENCY_DIR}/iceberg-cpp"
BUILD_DIR="${SOURCE_DIR}/_build"
ARCHIVE_PATH="${SOURCE_DIR}/iceberg-cpp.tar.gz"
NUM_THREADS=${NUM_THREADS:-$(getconf _NPROCESSORS_CONF 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 1)}

# Re-extract the sources on every run, keeping the build directory so its CMake
# and FetchContent caches survive.
clean_source_dir() {
  local source_dir=$1
  mkdir -p "${source_dir}"
  find "${source_dir}" -mindepth 1 -maxdepth 1 -not -name _build -exec rm -rf {} +
}

copy_local_iceberg_source() {
  local local_source_dir staging_dir
  local_source_dir=$(cd "${ICEBERG_CPP_SOURCE_DIR}" && pwd -P)
  mkdir -p "${SOURCE_DIR}"
  staging_dir=$(cd "${SOURCE_DIR}" && pwd -P)
  if [[ "${local_source_dir%/}/" == "${staging_dir%/}/"* ||
        "${staging_dir%/}/" == "${local_source_dir%/}/"* ]]; then
    echo "ICEBERG_CPP_SOURCE_DIR (${local_source_dir}) overlaps the staging directory (${staging_dir})" >&2
    exit 1
  fi

  clean_source_dir "${SOURCE_DIR}"
  rsync -a --delete --exclude .git --exclude _build/ \
    "${local_source_dir}/" "${SOURCE_DIR}/"
}

build_nanoarrow() {
  local release="apache-arrow-nanoarrow-${NANOARROW_VERSION}"
  local archive="${BUILD_DIR}/${release}.tar.gz"
  local source_dir="${BUILD_DIR}/${release}"
  local build_dir="${BUILD_DIR}/axiom-nanoarrow-build"
  mkdir -p "${source_dir}"

  if [[ ! -f "${archive}" ]] ||
    [[ "$(shasum -a 256 "${archive}" | awk '{print $1}')" != "${NANOARROW_SHA256}" ]]; then
    curl --fail --location --silent --show-error \
      "https://archive.apache.org/dist/arrow/${release}/${release}.tar.gz" \
      --output "${archive}"
    if [[ "$(shasum -a 256 "${archive}" | awk '{print $1}')" != "${NANOARROW_SHA256}" ]]; then
      echo "nanoarrow archive checksum does not match the pinned release" >&2
      return 1
    fi
  fi
  tar -xzf "${archive}" --strip-components=1 -C "${source_dir}"

  cmake -S "${source_dir}" -B "${build_dir}" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_LIBDIR=lib \
    -DCMAKE_INSTALL_PREFIX="${INSTALL_PREFIX}" \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
    -DBUILD_SHARED_LIBS=OFF \
    -DNANOARROW_INSTALL_SHARED=OFF \
    -DNANOARROW_NAMESPACE=AxiomNanoarrow
  cmake --build "${build_dir}" --target nanoarrow_static -j "${NUM_THREADS}"
  cmake --install "${build_dir}"
}

if [[ -n "${ICEBERG_CPP_SOURCE_DIR:-}" ]]; then
  copy_local_iceberg_source
else
  clean_source_dir "${SOURCE_DIR}"
  curl --fail --location --silent --show-error "${ICEBERG_CPP_URL}" --output "${ARCHIVE_PATH}"

  ACTUAL_SHA256=$(shasum -a 256 "${ARCHIVE_PATH}" | awk '{print $1}')
  if [[ "${ACTUAL_SHA256}" != "${ICEBERG_CPP_SHA256}" ]]; then
    echo "iceberg-cpp archive checksum does not match the pinned revision" >&2
    exit 1
  fi

  tar -xzf "${ARCHIVE_PATH}" --strip-components=1 -C "${SOURCE_DIR}"
fi

build_nanoarrow

# Axiom compiles as C++20. ICEBERG_CXX20_COMPAT makes the installed public
# headers usable from C++20; iceberg-cpp's own sources still build as C++23.
# Axiom links the static libraries into one shared library.
CONFIGURE_ARGS=(
  -S "${SOURCE_DIR}"
  -B "${BUILD_DIR}"
  -DICEBERG_CXX20_COMPAT=ON
  -DICEBERG_BUILD_STATIC=ON
  -DICEBERG_BUILD_SHARED=OFF
  -DCMAKE_POSITION_INDEPENDENT_CODE=ON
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
  -DCMAKE_PREFIX_PATH="${ROOT_DIR}/deps-install"
  -DCMAKE_POLICY_VERSION_MINIMUM=3.5
  -DCMAKE_CXX_FLAGS="${CMAKE_CXX_FLAGS:-} -Wno-deprecated-declarations"
  -DCMAKE_BUILD_TYPE=Release
  -DCMAKE_INSTALL_LIBDIR=lib
  -DCMAKE_INSTALL_PREFIX="${INSTALL_PREFIX}"
)

if [[ -n "${EXTRA_CMAKE_FLAGS:-}" ]]; then
  read -r -a EXTRA_ARGS <<<"${EXTRA_CMAKE_FLAGS}"
  CONFIGURE_ARGS+=("${EXTRA_ARGS[@]}")
fi

# Clear any vendored nanoarrow source left in an existing Iceberg CMake cache.
CONFIGURE_ARGS+=(
  -Dnanoarrow_SOURCE_DIR:INTERNAL=
  -DFETCHCONTENT_SOURCE_DIR_NANOARROW:PATH=
  -Dnanoarrow_DIR:PATH="${INSTALL_PREFIX}/lib/cmake/nanoarrow"
)

cmake "${CONFIGURE_ARGS[@]}"
cmake --build "${BUILD_DIR}" -j "${NUM_THREADS}"

# Installing over an earlier revision would keep the files it no longer ships,
# such as headers removed upstream. Clear the Iceberg package after the build succeeds.
rm -rf "${INSTALL_PREFIX}/include/iceberg" \
  "${INSTALL_PREFIX}/lib/cmake/iceberg" \
  "${INSTALL_PREFIX}/share/doc/iceberg"
rm -f "${INSTALL_PREFIX}"/lib/libiceberg*
cmake --install "${BUILD_DIR}"

echo "iceberg-cpp built in ${BUILD_DIR}"
echo "iceberg-cpp installed to ${INSTALL_PREFIX}"
echo "Headers are available under ${INSTALL_PREFIX}/include/iceberg"
