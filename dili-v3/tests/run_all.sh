#!/bin/bash
# Runs every Section 11 test. Usage: tests/run_all.sh [exp1BinDir]
#   The project's cmake/build must hold a Debug EXPERIMENT=2 build. exp1BinDir, if given,
#   holds a Debug EXPERIMENT=1 build (server, client) for tests 1 and 7 in that mode.
source "$(dirname "$0")/lib.sh"
EXP1=$1
rc=0
mkdir -p "$TESTS_DIR/build" && (cd "$TESTS_DIR/build" && cmake -DCMAKE_BUILD_TYPE=Debug \
  -DCMAKE_PREFIX_PATH=$HOME/.local/grpc .. > /dev/null && make -j"$(nproc)" 2>&1 | grep -E " error" ) 
(cd "$TESTS_DIR/build" && ./unit_tests) || rc=1                                   # tests 2, 3, 4, 6
"$TESTS_DIR/test1_set_semantics.sh" "$PROJ_DIR/cmake/build" exp2 || rc=1          # test 1
[ -n "$EXP1" ] && { "$TESTS_DIR/test1_set_semantics.sh" "$EXP1" exp1 || rc=1; }
"$TESTS_DIR/test5_move_under_load.sh" "$PROJ_DIR/cmake/build" exp2 0 || rc=1      # test 5
"$TESTS_DIR/test5_move_under_load.sh" "$PROJ_DIR/cmake/build" exp2 25 8000 60000 90 0.15 || rc=1  # with Merge
"$TESTS_DIR/run_pipeline_local.sh" "$PROJ_DIR/cmake/build" exp2 || rc=1           # test 7
[ -n "$EXP1" ] && { "$TESTS_DIR/run_pipeline_local.sh" "$EXP1" exp1 || rc=1; }
echo "run_all: exit $rc"
exit $rc
