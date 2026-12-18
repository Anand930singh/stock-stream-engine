import random
import time
from dataclasses import dataclass

TICK_SIZE = 0.05
MAX_MOVE_PCT = 0.001
BAND_PCT = 0.10
VOLUME_SIZES = [1, 10, 50, 100, 500, 1000, 5000]
VOLUME_WEIGHTS = [30, 25, 20, 12, 8, 4, 1]
LATE_MIN_MS = 1_000
LATE_MAX_MS = 30_000

@dataclass
class Stock:
    symbol: str
    price: float
    weight: float
    seq: int = 0
    ref_price: float = 0.0

    def __post_init__(self):
        if self.ref_price == 0.0:
            self.ref_price = self.price

def round_to_tick(price: float) -> float:
    """Round a price to the nearest valid ₹0.05 step."""
    steps = round(price / TICK_SIZE)      # how many ₹0.05 steps
    return round(steps * TICK_SIZE, 2)    # back to rupees, 2 decimals

# Rough starting prices for simulation only, NOT live prices.
# (symbol, start_price, weight). Higher weight = traded more often.
NIFTY_STOCKS = [
    ("RELIANCE",   1400.0, 10),
    ("HDFCBANK",   1000.0,  9),
    ("ICICIBANK",  1400.0,  8),
    ("INFY",       1500.0,  6),
    ("SBIN",        850.0,  6),
    ("TCS",        3100.0,  5),
    ("BHARTIARTL", 2000.0,  5),
    ("ITC",         400.0,  4),
    ("AXISBANK",   1150.0,  4),
    ("LT",         3800.0,  3),
    ("KOTAKBANK",  2100.0,  3),
    ("SUNPHARMA",  1700.0,  2),
    ("HINDUNILVR", 2400.0,  2),
    ("MARUTI",    15000.0,  2),
    ("ASIANPAINT", 2400.0,  1),
]


def build_stocks(num_symbols: int, rng: random.Random) -> list[Stock]:
    """Create Stock objects: real NIFTY stocks first, then fake ones if more are needed."""
    stocks = []

    # 1. Real NIFTY stocks (take only as many as asked for)
    for symbol, price, weight in NIFTY_STOCKS[:num_symbols]:
        stocks.append(Stock(symbol=symbol, price=price, weight=weight))

    # 2. Fake stocks for load testing: SYM0001, SYM0002, ...
    fake_needed = num_symbols - len(stocks)
    for i in range(1, fake_needed + 1):
        price = float(round(rng.uniform(100, 3000)))   # whole rupees = valid tick price
        stocks.append(Stock(symbol=f"SYM{i:04d}", price=price, weight=0.5))

    return stocks

def next_price(stock: Stock, rng: random.Random) -> float:
    """Move the stock's price one small random step (random walk) and return it."""
    # 1. Random % change between -0.1% and +0.1%
    change_pct = rng.uniform(-MAX_MOVE_PCT, MAX_MOVE_PCT)
    new_price = stock.price * (1 + change_pct)

    # 2. Keep it inside the ±10% daily band
    low = stock.ref_price * (1 - BAND_PCT)
    high = stock.ref_price * (1 + BAND_PCT)
    new_price = max(low, min(high, new_price))

    # 3. Snap to a valid ₹0.05 step and save it
    stock.price = round_to_tick(new_price)
    return stock.price

def pick_stock(stocks: list[Stock], weights: list[float], rng: random.Random) -> Stock:
    """Pick a stock randomly, weighted by its weight."""
    return rng.choices(stocks, weights=weights, k=1)[0]

def make_tick(stock: Stock, rng: random.Random) -> dict:
    """Create one tick (one trade) for this stock."""
    stock.seq += 1
    price = next_price(stock, rng)
    volume = rng.choices(VOLUME_SIZES, weights=VOLUME_WEIGHTS, k=1)[0]
    now_ms = time.time_ns() // 1_000_000

    return {
        "tick_id": f"{stock.symbol}-{stock.seq:06d}",
        "symbol": stock.symbol,
        "price": price,
        "volume": volume,
        "exchange_ts": now_ms,
        "ingest_ts": now_ms,
    }

def apply_chaos(tick: dict, rng: random.Random, late_pct: float, dup_pct: float) -> list[dict]:
    """Add real-world mess on purpose: some ticks arrive late, some are sent twice."""
    # 1. Late tick: the trade happened 1–30 seconds ago, but we send it now
    if rng.random() < late_pct / 100:
        delay_ms = rng.randint(LATE_MIN_MS, LATE_MAX_MS)
        tick["exchange_ts"] -= delay_ms

    # 2. Duplicate: send the exact same tick twice
    if rng.random() < dup_pct / 100:
        return [tick, dict(tick)]

    return [tick]