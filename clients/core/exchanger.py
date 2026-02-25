import asyncio

class ExchangeClient:
    def __init__(self, name: str, markets: list):
        self.name = name
        self.markets = markets

    async def start(self):
        await asyncio.gather(
            *(m.start() for m in self.markets),
            return_exceptions=True,
        )
