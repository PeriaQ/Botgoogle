import asyncio
import aiohttp
import time
import os
import psutil

async def main():
    async with aiohttp.ClientSession() as s:
        async with s.ws_connect('wss://echo.websocket.events') as ws:
            await ws.close()
            start_time = time.time()
            process = psutil.Process(os.getpid())
            for i in range(1000000):
                msg = await ws.receive()
                if i % 100000 == 0:
                    print(f"Iter {i}, Msg type: {msg.type}, Mem: {process.memory_info().rss / 1024 / 1024:.2f} MB")
            print(f"1,000,000 receives took {time.time() - start_time:.2f} seconds")

asyncio.run(main())
