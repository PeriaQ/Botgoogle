import asyncio
import aiohttp

async def main():
    async with aiohttp.ClientSession() as session:
        # test a single raw stream
        async with session.ws_connect('wss://fstream.binance.com/ws/btcusdt@markPrice@1s') as ws:
            try:
                msg = await asyncio.wait_for(ws.receive(), timeout=5)
                print('RAW STREAM:', msg.type, msg.data)
            except asyncio.TimeoutError:
                print('RAW STREAM TIMEOUT')
                
        # test combined stream
        async with session.ws_connect('wss://fstream.binance.com/stream?streams=btcusdt@markPrice@1s') as ws:
            try:
                msg = await asyncio.wait_for(ws.receive(), timeout=5)
                print('COMBINED STREAM:', msg.type, msg.data)
            except asyncio.TimeoutError:
                print('COMBINED STREAM TIMEOUT')
asyncio.run(main())
