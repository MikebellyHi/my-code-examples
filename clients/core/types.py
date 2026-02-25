from typing import Dict, List, Literal, TypedDict

Side = Literal["bids", "asks"]
Market = Literal["spot", "linear"]

class OrderBook(TypedDict):
    bids: Dict[float, float]
    asks: Dict[float, float]
    ts: float

class UpdateEvent(TypedDict):
    exchange: str
    market: Market
    symbol: str
    orderbook: dict[str, dict[str, str]]
