#!/usr/bin/env python3
import sys
sys.path.insert(0, "/home/ubuntu/bot")
sys.path.insert(0, "/home/ubuntu/bot/rust_exec_service/python_gen")

try:
    import execution_pb2
    import execution_pb2_grpc
    print("OK: stubs imported")
except ImportError as e:
    print(f"FAIL stubs: {e}")
    sys.exit(1)

try:
    import grpc
    print(f"OK: grpc version {grpc.__version__}")
except ImportError as e:
    print(f"FAIL grpc: {e}")
    sys.exit(1)

try:
    ch = grpc.insecure_channel("127.0.0.1:50051")
    stub = execution_pb2_grpc.ExecutionServiceStub(ch)
    resp = stub.Health(execution_pb2.HealthRequest(), timeout=3)
    print(f"OK: gRPC Health check passed: ok={resp.ok} version={resp.version}")
except Exception as e:
    print(f"FAIL gRPC: {e}")
