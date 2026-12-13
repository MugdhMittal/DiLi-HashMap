#!/bin/bash
# Clean Release rebuild of every benchmark binary from a fresh worktree of tag final:
#   build_final.sh <finalTree>   -> <finalTree>/<system>/cmake/build-release/{server,client,libraryRun}
# sol-libcds: EXPERIMENT=1 (v1's skip-list CMake builds server/client only then); dili-so, dili-v3: EXPERIMENT=2 (E1-E3);
# skiplist-v1: EXPERIMENT=0 (libraryRun only). -DCMAKE_BUILD_TYPE=Release (-O3, asserts off), no extra flags.
set -e; FT=$1
for spec in sol-libcds:1 dili-so:2 dili-v3:2 skiplist-v1:0; do
  s=${spec%:*}; e=${spec#*:}; d="$FT/$s/cmake/build-release"; rm -rf "$d"; mkdir -p "$d"
  (cd "$d" && cmake -DEXPERIMENT=$e -DCMAKE_BUILD_TYPE=Release -DCMAKE_PREFIX_PATH=$HOME/.local/grpc ../.. > cmake.log \
    && make -j"$(nproc)" > make.log 2>&1) || { echo "build of $s failed, see $d/make.log"; exit 1; }
  echo "built $s EXPERIMENT=$e: $(cd "$d" && ls server client libraryRun 2>/dev/null | tr '\n' ' ')"
done
