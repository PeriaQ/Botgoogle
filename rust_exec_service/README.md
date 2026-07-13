# Rust Execution Service (Phase 1)

Minimal gRPC execution service scaffold for hybrid migration:
- Python keeps strategy/ML logic
- Rust handles execution API surface (stub now, real exchange adapter next)

## What is included

- gRPC server with methods:
  - `Health`
  - `ExecuteOrder`
  - `CancelOrder`
- Idempotency cache by `idempotency_key`
- Stub order ids for safe dry integration

## Build

```bash
cd /root/bot/rust_exec_service
cargo build
```

## Run

```bash
cd /root/bot/rust_exec_service
RUST_LOG=info EXEC_GRPC_ADDR=127.0.0.1:50051 cargo run
```

## Proto contract

See `proto/execution.proto`.

## Generate Python stubs

```bash
cd /root/bot
python3 -m pip install -r requirements.txt
cd /root/bot/rust_exec_service
./gen_python_stubs.sh
```

Then set env for bot process:

```bash
RUST_EXEC_PY_PROTO_DIR=/root/bot/rust_exec_service/python_gen
RUST_EXEC_SHADOW_ENABLED=true
RUST_EXEC_SHADOW_SAMPLE_RATE=0.1
RUST_EXEC_SHADOW_ADDR=127.0.0.1:50051
```

## Python integration sketch (not wired yet)

```python
# pip install grpcio grpcio-tools
import grpc
from execution_pb2 import ExecuteOrderRequest
from execution_pb2_grpc import ExecutionServiceStub

channel = grpc.insecure_channel("127.0.0.1:50051")
stub = ExecutionServiceStub(channel)

resp = stub.ExecuteOrder(ExecuteOrderRequest(
    idempotency_key="sig-12345",
    symbol="ADA/USDT:USDT",
    side="SHORT",
    qty=15.0,
    order_type="MARKET",
    client_order_id="bot-ada-001"
))

print(resp.accepted, resp.exchange_order_id, resp.status)
```

## Next step

Replace stub logic in `src/main.rs` with a real exchange adapter module and add integration tests before enabling live routing.
