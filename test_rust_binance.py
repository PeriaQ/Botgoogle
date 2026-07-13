import sys
import time
import grpc

sys.path.insert(0, "/home/ubuntu/bot/rust_exec_service/python_gen")
try:
    import execution_pb2
    import execution_pb2_grpc
except ImportError as e:
    print("Cannot import pb2:", e)
    sys.exit(1)

def run_test():
    print("🔌 Connecting to Rust gRPC Service (127.0.0.1:50051)...")
    channel = grpc.insecure_channel("127.0.0.1:50051")
    stub = execution_pb2_grpc.ExecutionServiceStub(channel)
    
    symbol = "BTCUSDT"
    price = 10000.0
    print(f"🚀 Sending LIMIT BUY order for {symbol} at ${price}...")
    
    req = execution_pb2.ExecuteOrderRequest(
        idempotency_key=f"test-key-{int(time.time())}",
        symbol=symbol,
        side="BUY",
        qty=0.005,
        order_type="LIMIT",
        price=price,
        client_order_id=f"test-oid-{int(time.time())}",
    )
    
    try:
        resp = stub.ExecuteOrder(req, timeout=10.0)
        print(f"✅ Execute Response -> Accepted: {resp.accepted}, Status: {resp.status}, Exchange ID: {resp.exchange_order_id}")
        
        if resp.accepted and resp.exchange_order_id:
            print(f"🗑️ Cancelling order {resp.exchange_order_id}...")
            cancel_req = execution_pb2.CancelOrderRequest(
                symbol=symbol,
                exchange_order_id=resp.exchange_order_id,
            )
            cancel_resp = stub.CancelOrder(cancel_req, timeout=10.0)
            print(f"✅ Cancel Response -> Accepted: {cancel_resp.accepted}, Status: {cancel_resp.status}")
    except Exception as e:
        print(f"❌ gRPC call failed: {e}")

if __name__ == "__main__":
    run_test()
