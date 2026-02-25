import time
from orderbook_collector.core.types import UpdateEvent
import logging

class MarketClient:
    def __init__(self, exchange: str, market: str, ws_url: str, redis_queue):
        self.exchange = exchange
        self.market = market
        self.ws_url = ws_url
        self.redis_queue = redis_queue
        self.fetched_symbols = {}

    async def fetch_symbols(self) -> list[str]:
        raise NotImplementedError

    async def _process_message(self, msg):
        raise NotImplementedError

    async def ws_worker(self, symbols: list[str]):
        raise NotImplementedError

    async def emit_update(self, symbol: str, bids: list, asks: list):
        was_sym = self.fetched_symbols.get(symbol)
        ts = time.time()
        if not was_sym or was_sym > ts:
            self.fetched_symbols[symbol] = ts + 2
        else:
            return

        event: UpdateEvent = {
            "exchange": self.exchange,
            "market": self.market,
            "symbol": symbol,
            "orderbook": {
                "bids": {str(p): str(q) for p, q in bids[:20]},
                "asks": {str(p): str(q) for p, q in asks[:20]},
            },
        }

        if self.redis_queue.qsize() > 4900:
            self.redis_queue.get_nowait()
        await self.redis_queue.put(event)

    async def start(self):
        print(f"[{self.exchange.upper()} {self.market}] Start of coroutine...")
        symbols = await self.fetch_symbols()
        print(f"[{self.exchange.upper()} {self.market}] USDT symbols: {len(symbols)}")

        await self.ws_worker(symbols)
