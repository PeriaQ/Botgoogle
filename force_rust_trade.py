import asyncio
import time
import logging
import sys
import os

sys.path.append("/home/ubuntu/bot")

# Add the python_gen directory to path so rust_exec_shadow_client can find pb2 modules
sys.path.append("/home/ubuntu/bot/rust_exec_service/python_gen")

from rust_exec_shadow_client import rust_exec_shadow_execute

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("rust_test")

async def main():
    print("Sending Rust order for SUI/USDT...")
    
    # Using the exact symbol CCXT uses, but we will fix the string for Rust since it does a simple replace
    # Wait, if Rust does replace("/", "").replace(":", ""), then "SUI/USDT" becomes "SUIUSDT".
    # So we should pass "SUI/USDT" to the shadow client.
    
    symbol = "SUI/USDT"
    side = "BUY"
    amount = 12.0 # 12 SUI (approx $10)
    
    rust_req = {
        "symbol": symbol,
        "side": side,
        "qty": amount,
        "order_type": "MARKET",
        "client_order_id": f"rust-test-{int(time.time()*1000)}",
        "meta": {"positionSide": "BOTH"}
    }
    
    try:
        res = await rust_exec_shadow_execute(
            rust_req, 
            addr="127.0.0.1:50051", 
            timeout_sec=5.0, 
            logger=logger
        )
        print("Rust response:", res)
    except Exception as e:
        print("Failed to call rust service:", e)

asyncio.run(main())
