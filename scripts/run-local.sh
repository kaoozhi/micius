#!/usr/bin/env bash
# Run the storage engine natively (no Docker).
#
# Usage:
#   scripts/run-local.sh            # release build, data in ./.local-data
#   scripts/run-local.sh --clean    # wipe local data first
#   DATA_DIR=/tmp/micius scripts/run-local.sh
#
# Any MICIUS_* var already set in your shell overrides the defaults below.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA_DIR="${DATA_DIR:-$ROOT/.local-data}"

if [[ "${1:-}" == "--clean" ]]; then
  echo "removing $DATA_DIR"
  rm -rf "$DATA_DIR"
fi

mkdir -p "$DATA_DIR/wal" "$DATA_DIR/chunks"

export MICIUS_WAL_DIR="${MICIUS_WAL_DIR:-$DATA_DIR/wal}"
export MICIUS_CHUNK_DIR="${MICIUS_CHUNK_DIR:-$DATA_DIR/chunks}"
export MICIUS_INDEX_PATH="${MICIUS_INDEX_PATH:-$DATA_DIR/index.bin}"
export MICIUS_GRPC_ADDR="${MICIUS_GRPC_ADDR:-127.0.0.1:50051}"
export MICIUS_METRICS_ADDR="${MICIUS_METRICS_ADDR:-127.0.0.1:9091}"
export RUST_LOG="${RUST_LOG:-storage_engine=info}"

cd "$ROOT/storage-engine"
exec cargo run --release
