import sys
import logging
import uuid
import os

# Insert the right path for python proto gen
os.environ["RUST_EXEC_PY_PROTO_DIR"] = "/home/ubuntu/bot/rust_exec_service/python_gen"
sys.path.insert(0, "/home/ubuntu/bot")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("TEST")

import rust_exec_shadow_client

def main():
    print("Testing Rust Exec Engine via _sync_execute_order...")
    
    amount_sui = 8.0 
    req_id = str(uuid.uuid4())
    req = {
        "idempotency_key": req_id,
        "symbol": "SUIUSDT",
        "side": "BUY",
        "qty": amount_sui,
        "order_type": "MARKET"
    }
    
    print(f"Sending MARKET LONG order for {amount_sui} SUIUSDT")
    try:
        resp = rust_exec_shadow_client._sync_execute_order(
            req=req,
            addr="127.0.0.1:50051",
            timeout_sec=5.0,
            logger=logger
        )
        print("Response:", resp)
    except Exception as e:
        print("Error:", e)

if __name__ == "__main__":
    main()
