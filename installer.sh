#!/usr/bin/env bash
# Activate the spack-stack environment, install Python deps, build, and run tests.
#
# Usage:
#   ./installer.sh <SITE>/<ARCH>
#
# Examples:
#   ./installer.sh persee/xeon
#   ./installer.sh adastra/mi250
#
# The environment must already be installed, see spack-stack/README.md.

set -eo pipefail

MACHINE="${1:-${GYSELA_MACHINE:-}}"
if [[ -z "${MACHINE}" ]]; then
  host="$(hostname -s 2>/dev/null || hostname)"
  case "${host}" in
    persee*) MACHINE="persee/xeon" ;;
  esac
fi

if [[ -z "${MACHINE}" || "${MACHINE}" != */* ]]; then
  echo "Usage: $0 <SITE>/<ARCH>" >&2
  echo "Example: $0 adastra/mi250" >&2
  echo "Or set GYSELA_MACHINE=adastra/mi250" >&2
  echo "Platforms: spack-stack/platforms/" >&2
  exit 1
fi
PLATFORM="${MACHINE%%/*}"
ARCH="${MACHINE#*/}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${REPO_ROOT}"

TOOLCHAIN_CMAKE="${REPO_ROOT}/spack-stack/platforms/${PLATFORM}/${ARCH}/toolchain.cmake"
if [[ ! -f "${TOOLCHAIN_CMAKE}" ]]; then
  echo "Unknown platform ${MACHINE}: no ${TOOLCHAIN_CMAKE}" >&2
  echo "Check spack-stack/platforms/, or run: git submodule update --init spack-stack" >&2
  exit 1
fi

echo ""
echo "================================================"
echo "Activating the spack-stack environment: ${MACHINE}"
echo "================================================"
source "${REPO_ROOT}/spack-stack/activate.sh" \
  --platform "${PLATFORM}" --arch "${ARCH}" --project mini-app-insitu

echo ""
echo "================================================"
echo "Install python dependencies"
echo "================================================"

VENV_DIR="${REPO_ROOT}/.gys_env"
if [[ -f "${VENV_DIR}/bin/activate" ]]; then
  echo "==> Using existing .gys_env"
else
  echo "==> Creating .gys_env"
  python -m venv "${VENV_DIR}"
fi
# shellcheck source=/dev/null
source "${VENV_DIR}/bin/activate"

EXTRAS="dev"
if [[ "${PLATFORM}" == persee ]]; then
  EXTRAS="${EXTRAS},cuda12"
fi
python -m pip install -e ".[${EXTRAS}]"


echo ""
echo "================================================"
echo "CMake"
echo "================================================"
BUILD_DIR="${REPO_ROOT}/build"
JOBS="${CMAKE_BUILD_PARALLEL_LEVEL:-4}"

echo "==> CMake configure"
cmake -S . -B "${BUILD_DIR}" \
  -DCMAKE_TOOLCHAIN_FILE="${TOOLCHAIN_CMAKE}"

echo "==> CMake build (-j ${JOBS})"
cmake --build "${BUILD_DIR}" -j "${JOBS}"

echo ""
echo "================================================"
echo "Run tests"
echo "================================================"
pytest

echo "==> Done"
