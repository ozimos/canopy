#!/usr/bin/env bash
# Shared isolated environment configuration for experiments/continuous-computation.
# All ports and directories are disjoint from default Rama/PostgreSQL and other experiments.

export CC_EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export CC_RUN_DIR="${CC_RUN_DIR:-/tmp/canopy-cc-run}"

export CC_RAMA_DIST="${CC_RAMA_DIST:-/opt/rama}"
export CC_RAMA_HOME="$CC_RUN_DIR/rama-home"
export CC_RAMA_DATA="$CC_RUN_DIR/rama-data"
export CC_RAMA_HOST="127.0.0.1"
export CC_RAMA_ZK_PORT="${CC_RAMA_ZK_PORT:-22000}"
export CC_RAMA_ZK_ROOT="${CC_RAMA_ZK_ROOT:-rama-cc-exp}"
export CC_RAMA_PORT="${CC_RAMA_PORT:-21973}"
export CC_RAMA_UI_PORT="${CC_RAMA_UI_PORT:-28888}"
export CC_RAMA_SUP_PORT_MIN="${CC_RAMA_SUP_PORT_MIN:-26000}"
export CC_RAMA_SUP_PORT_MAX="${CC_RAMA_SUP_PORT_MAX:-27099}"

export CC_RAMA_TASKS="${CC_RAMA_TASKS:-8}"
export CC_RAMA_THREADS="${CC_RAMA_THREADS:-8}"
export CC_RAMA_WORKERS="${CC_RAMA_WORKERS:-1}"

export CC_PG_BIN="${CC_PG_BIN:-/usr/lib/postgresql/16/bin}"
export CC_PG_DATA="$CC_RUN_DIR/pg-data"
export CC_PG_PORT="${CC_PG_PORT:-55432}"
export CC_PG_USER="${CC_PG_USER:-postgres}"
export CC_PG_PASSWORD="${CC_PG_PASSWORD:-postgres}"
export CC_PG_DB="${CC_PG_DB:-cc_bench}"
export CC_PG_URL="jdbc:postgresql://127.0.0.1:${CC_PG_PORT}/${CC_PG_DB}"

export CC_BENCH_LOCK="/tmp/canopy-experiment-benchmark.lock"
export CC_PID_DIR="$CC_RUN_DIR/pids"
mkdir -p "$CC_RUN_DIR" "$CC_PID_DIR"
