import asyncio
import time
import orjson

MAX_BATCH = 1000         # команд
MAX_LATENCY = 0.5        # 500 ms

class RedisWriter:
    def __init__(self, redis, queue):
        self.redis = redis
        self.queue = queue

    async def start(self):
        pipe = self.redis.pipeline(transaction=False)
        last_flush = time.perf_counter()
        pending = 0

        while True:
            try:
                item = await asyncio.wait_for(
                    self.queue.get(),
                    timeout=MAX_LATENCY
                )
                self._write(pipe, item)
                pending += 1
            except asyncio.TimeoutError:
                pass

            now = time.perf_counter()

            if pending >= MAX_BATCH or (pending and now - last_flush >= MAX_LATENCY):
                try:
                    await pipe.execute()
                except Exception as e:
                    print("Redis write error:", e)
                finally:
                    pipe = self.redis.pipeline(transaction=False)
                    pending = 0
                    last_flush = now

    def _write(self, pipe, item):
        pipe.set(
            f"ob:{item["exchange"]}:{item["market"]}:{item['symbol']}",
            orjson.dumps(item["orderbook"]),
            ex=420,
        )
