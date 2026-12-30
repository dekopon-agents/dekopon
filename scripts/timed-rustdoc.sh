#!/usr/bin/env bash
# Only rustdoc and the test harness need unstable libtest output on the pinned compiler.
exec env RUSTC_BOOTSTRAP=1 rustdoc "$@"
