import asyncio
import aiohttp
import orjson
import websockets
from core.market import MarketClient

BYBIT_SYMBOLS_URL = (
    "https://api.bybit.com/v5/market/instruments-info"
    "?category=linear&limit=1000"
)

class BybitFuturesClient(MarketClient):
    def __init__(self, redis_queue):
        super().__init__(
            exchange="bybit",
            market="futures",
            ws_url="wss://stream.bybit.com/v5/public/linear",
            redis_queue=redis_queue
        )

    async def fetch_symbols(self):
        async with aiohttp.ClientSession() as session:
            async with session.get(BYBIT_SYMBOLS_URL) as resp:
                data = await resp.json()

        symbols = [
            s["symbol"]
            for s in data["result"]["list"]
            if s["quoteCoin"] == "USDT"
            and s["status"] == "Trading"
            and s["contractType"] == "LinearPerpetual"
        ]
        return symbols

    async def _process_message(self, msg):
        pass

    async def ws_worker(self, symbols_chunk):
        backoff = 1

        while True:
            try:
                async with websockets.connect(
                        self.ws_url,
                        ping_interval=20,
                        ping_timeout=20,
                        close_timeout=5,
                        max_queue=750,
                ) as ws:

                    args = [f"orderbook.50.{s}" for s in symbols_chunk]
                    await ws.send(orjson.dumps({
                        "op": "subscribe",
                        "args": args,
                    }).decode())

                    backoff = 1  # reset after successful connect

                    print(f"[ByBit futures WS] connected...")

                    async for msg in ws:
                        data = orjson.loads(msg)

                        if "data" not in data:
                            continue

                        d = data["data"]
                        symbol = d["s"]

                        await self.emit_update(symbol, d["b"], d["a"])

            except Exception as e:
                print(f"[Bybit futures WS] reconnect in {backoff}s: {e}")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)


async def test():
    redis_queue = asyncio.Queue(maxsize=50000)
    await BybitFuturesClient(redis_queue).start()


if __name__ == "__main__":
    asyncio.run(test())
