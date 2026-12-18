import random
from dataclasses import dataclass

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