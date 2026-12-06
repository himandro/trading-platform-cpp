#!/usr/bin/env sh
# Builds and tests on Linux/macOS (GCC or Clang). Usage: scripts/build.sh [release|debug]
set -e
PRESET=${1:-release}
cmake --preset "$PRESET"
cmake --build --preset "$PRESET"
ctest --test-dir "build/$PRESET" --output-on-failure
