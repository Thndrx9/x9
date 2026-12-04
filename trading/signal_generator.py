import asyncio
from engine.utils import load_symbols


class SignalGenerator:
    """
    SIGNAL GENERATOR — DISABLED
    ---------------------------
    The breakout logic (LTP vs. the previous closed 1m candle's high/low)
    depended on live in-RAM candles, which have been removed along with
    candle building. Until candle logic is rebuilt this emits NO signals,
    so start_trade.py places no trades.
    """

    def __init__(self, ohlc, symbols_csv: str = "symbols.csv"):
        self.ohlc = ohlc
        self.symbols = load_symbols(symbols_csv)
        print("[SIGNAL] Signal generator initialized — DISABLED (no candle data; no signals will be emitted)", flush=True)

    async def run(self):
        print("[SIGNAL] Signal generator idle — candle building removed, no signals", flush=True)
        while True:
            await asyncio.sleep(3600)
