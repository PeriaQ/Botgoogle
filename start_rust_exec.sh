#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SERVICE_DIR="$ROOT_DIR/rust_exec_service"
BIN="$SERVICE_DIR/target/release/rust_exec_service"
LOG="$ROOT_DIR/rust_exec.log"
PID_FILE="$ROOT_DIR/rust_exec.pid"
ADDR="${EXEC_GRPC_ADDR:-127.0.0.1:50051}"

if [ ! -x "$BIN" ]; then
  echo "Missing Rust binary: $BIN"
  echo "Build it with: cd $SERVICE_DIR && cargo build --release"
  exit 1
fi

if [ -f "$PID_FILE" ]; then
  OLD_PID="$(cat "$PID_FILE" 2>/dev/null || true)"
  if [ -n "$OLD_PID" ] && kill -0 "$OLD_PID" 2>/dev/null; then
    OLD_EXE="$(readlink -f "/proc/$OLD_PID/exe" 2>/dev/null || true)"
    if [ "$OLD_EXE" = "$BIN" ]; then
      echo "Stopping old Rust exec PID: $OLD_PID"
      kill "$OLD_PID" 2>/dev/null || true
      sleep 1
    fi
  fi
fi

if [ -f "$ROOT_DIR/.env" ]; then
  echo "Loading env from $ROOT_DIR/.env"
  export $(grep -v '^#' "$ROOT_DIR/.env" | xargs)
fi

cd "$SERVICE_DIR"
nohup env EXEC_GRPC_ADDR="$ADDR" RUST_LOG="${RUST_LOG:-info}" "$BIN" > "$LOG" 2>&1 &
echo $! > "$PID_FILE"
echo "Rust exec PID: $(cat "$PID_FILE")"
echo "Rust exec addr: $ADDR"
echo "Rust exec log: $LOG"
