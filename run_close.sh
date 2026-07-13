#!/bin/bash
cat << 'EOF' > /home/ubuntu/bot/close_sui.py
import asyncio
import logging
from rust_exec_shadow_client import rust_exec_shadow_execute

async def main():
    req = {
        "symbol": "SUI/USDT",
        "side": "SELL",
        "qty": 12.0,
        "order_type": "MARKET",
        "meta": {"positionSide": "BOTH"}
    }
    logger = logging.getLogger()
    res = await rust_exec_shadow_execute(req, addr="127.0.0.1:50051", timeout_sec=5.0, logger=logger)
    print("Rust response:", res)

if __name__ == "__main__":
    asyncio.run(main())
EOF
source /home/ubuntu/bot/venv/bin/activate
python3 /home/ubuntu/bot/close_sui.py
