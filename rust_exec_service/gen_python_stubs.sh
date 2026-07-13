#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROTO_DIR="$ROOT_DIR/proto"
OUT_DIR="$ROOT_DIR/python_gen"
PROTO_FILE="$PROTO_DIR/execution.proto"

mkdir -p "$OUT_DIR"

python3 -m grpc_tools.protoc \
  -I"$PROTO_DIR" \
  --python_out="$OUT_DIR" \
  --grpc_python_out="$OUT_DIR" \
  "$PROTO_FILE"

# Make generated folder importable as a package.
touch "$OUT_DIR/__init__.py"

echo "Generated Python gRPC stubs in: $OUT_DIR"
