#!/bin/bash
# Builds the release program of this checkout in the image of the ClickHouse CI, with the options of the official release, but without
# debug symbols. Needs git and Docker. Run it in the root of the checkout. Result: build_release/programs/clickhouse
# JOBS limits how many files are compiled at once. Each needs up to about 3 GiB of memory.
set -euo pipefail

image=clickhouse/binary-builder@sha256:c155aec05a39331268e3f9549855c31bea2e99f3fd105edf89b2b969ce0b8e63

case $(uname -m) in
    aarch64) type=ARM_RELEASE ;;
    x86_64) type=AMD_RELEASE ;;
    *) echo "No release build for $(uname -m)" >&2; exit 1 ;;
esac

[[ -f src/Storages/StorageSharedMergeTree.h ]] || { echo "Run it in the root of the checkout" >&2; exit 1; }
contrib/update-submodules.sh
mkdir -p build_release

docker run --rm -i --init --network none --user "$(id -u):$(id -g)" -v "$PWD:/ClickHouse" -w /ClickHouse -e HOME=/tmp \
    --entrypoint python3 "$image" - "$type" "${JOBS:-4}" <<'PYTHON'
import subprocess
import sys

sys.path[:0] = ["/ClickHouse", "/ClickHouse/ci"]
from ci.jobs.build_clickhouse import BUILD_TYPE_TO_CMAKE, BuildTypes

build_type, jobs = sys.argv[1:]
subprocess.check_call(BUILD_TYPE_TO_CMAKE[getattr(BuildTypes, build_type)].split() + [
    "-DDISABLE_ALL_DEBUG_SYMBOLS=1", "-DENABLE_CHECK_HEAVY_BUILDS=0", "-DENABLE_CLICKHOUSE_SELF_EXTRACTING=0", "-DENABLE_THINLTO_CACHE=0",
    "-DCOMPILER_CACHE=disabled", f"-DPARALLEL_COMPILE_JOBS={jobs}", "-DPARALLEL_LINK_JOBS=1", "-S", ".", "-B", "build_release"])
subprocess.check_call(["ninja", "-C", "build_release", "clickhouse"])
PYTHON

ls -l build_release/programs/clickhouse
