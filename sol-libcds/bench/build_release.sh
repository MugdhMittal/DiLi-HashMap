#!/bin/bash
# Release builds (-O3, no DLL_DEBUG, asserts off) of the three systems for E1-E3, in
# bench/build/<system>-exp<N>. sol-libcds builds server/client only with EXPERIMENT=1 (v1's
# skip-list CMake); dili-v3 and dili-so are built with EXPERIMENT=2 (E2, E3) and 1 (two-phase run).
# VARIANT=fix build_release.sh: the fixed dili-v3 and dili-so instead, in <project>/cmake/build-fix(-exp1).
set -e
BENCH="$(cd "$(dirname "$0")" && pwd)"; REPO="$(cd "$BENCH/../.." && pwd)"
build() { # build <system> <experiment>
  local d="$BENCH/build/$1-exp$2"; mkdir -p "$d"
  (cd "$d" && cmake -DEXPERIMENT=$2 -DCMAKE_BUILD_TYPE=Release -DCMAKE_PREFIX_PATH=$HOME/.local/grpc "$REPO/$1" > cmake.log \
    && make -j"$(nproc)" > make.log 2>&1) || { echo "build of $1 EXPERIMENT=$2 failed, see $d/make.log"; exit 1; }
  echo "built $1 EXPERIMENT=$2: $(cd "$d" && ls server client libraryRun 2>/dev/null | tr '\n' ' ')"
}
if [ "$VARIANT" == fix ]; then # FIX-R5 / FIX-R2 builds in each project's cmake/build-fix(-exp1)
  buildfix() { # buildfix <system> <experiment>
    local d="$REPO/$1/cmake/build-fix$([ $2 == 1 ] && echo -exp1)"; mkdir -p "$d"
    (cd "$d" && cmake -DEXPERIMENT=$2 -DCMAKE_BUILD_TYPE=Release -DCMAKE_PREFIX_PATH=$HOME/.local/grpc "$REPO/$1" > cmake.log \
      && make -j"$(nproc)" > make.log 2>&1) || { echo "build of fixed $1 EXPERIMENT=$2 failed, see $d/make.log"; exit 1; }
    echo "built fixed $1 EXPERIMENT=$2 in $d: $(cd "$d" && ls server client libraryRun 2>/dev/null | tr '\n' ' ')"
  }
  buildfix dili-v3 2; buildfix dili-v3 1
  buildfix dili-so 2; buildfix dili-so 1
  exit 0
fi
build sol-libcds 1
build dili-v3 2; build dili-v3 1
build dili-so 2; build dili-so 1
