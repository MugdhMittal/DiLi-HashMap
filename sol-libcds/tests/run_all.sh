#!/bin/bash
# All SOL baseline spec 2.3 tests. The project's cmake/build must hold a Debug EXPERIMENT=1 build.
source "$(dirname "$0")/lib.sh"
rc=0
mkdir -p "$TESTS_DIR/build" && (cd "$TESTS_DIR/build" && cmake -DCMAKE_BUILD_TYPE=Debug .. > /dev/null && make 2>&1 | grep -E " error")
"$TESTS_DIR/test1_set_semantics.sh" || rc=1
(cd "$TESTS_DIR/build" && ./library_test) || rc=1
"$TESTS_DIR/test3_thread_attach.sh" || rc=1
echo "run_all: exit $rc"; exit $rc
