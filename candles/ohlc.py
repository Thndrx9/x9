# ohlc.py
#
# Live quote-tick collector. Candle building (timeframe candles in RAM or
# on disk, indicators) has been removed for now — this only tracks each
# symbol's latest LTP and writes every live tick to the local tick cache.

import time
import asyncio
from engine.event_bus import market_data_queue


class OHLCCollector:
    """
    OHLCCollector
    ─────────────
    • Consumes live quote ticks from market_data_queue
    • Keeps the latest LTP per symbol (latest_ltp — read by the executor)
    • Writes every tick to the local tick cache (tick_writer)
    • Triggers the startup backfill (ensure_backfill)
    • SINGLE instance enforced via _WRITER_LOCK

    The class keeps its old name so existing imports keep working.
    """

    _WRITER_LOCK = False

    def __init__(self, tick_writer=None, history_store=None, conn_log_dir=None):
        if OHLCCollector._WRITER_LOCK:
            raise RuntimeError("[OHLC][FATAL] Multiple OHLCCollector instances detected")
        OHLCCollector._WRITER_LOCK = True

        # Passed through to BackfillManager so it can cross-check
        # detected gaps against confirmed disconnect windows in
        # connection_log.db (see gap_detector.connection_outage_windows).
        self.conn_log_dir = conn_log_dir

        self.latest_ltp = {}

        self._backfilled       = False
        self.backfill_complete = False

        # Local tick cache (shared with DepthStore, kind='quote' here) —
        # optional; BackfillManager also writes PG catch-up rows through
        # this same writer, so it's read here as `self.tick_writer`.
        self.tick_writer = tick_writer

        # Local cache for candles fetched from the history (fallback) DB —
        # optional; BackfillManager reads/writes this as `self.history_store`
        # (see tick_writer.py's HistoryCandleStore).
        self.history_store = history_store

        print("[OHLC] Initialized | tick collector (candle building disabled)", flush=True)

    # =====================================================
    # BACKFILL TRIGGER  (called once at startup)
    # =====================================================

    def ensure_backfill(self, symbols):
        """
        Syncs the local data caches from PostgreSQL before live data starts.
        Safe to call multiple times — runs only once.
        """
        if self._backfilled:
            return

        from backfill.backfill_manager import BackfillManager
        backfill = BackfillManager(self)
        backfill.run_backfill(symbols)

        print(
            f"[BACKFILL] Startup backfill complete | {len(symbols)} symbol(s) | "
            f"live updates running",
            flush=True,
        )

        self._backfilled       = True
        self.backfill_complete = True

        # Post-backfill data check: the backfill has just written its own report
        # (reports/backfill_report.json: what it fetched, wrote and where); the
        # verifier reads that report and checks the stored data (Parquet archive +
        # local Postgres + depth RAM) against it. Own thread + own DB connection; can't
        # affect live data. Disable with DATA_VERIFIER=0. See data_verifier.py.
        try:
            from data_verifier import start_data_verifier_thread
            start_data_verifier_thread(
                backfill.report.path,
                tick_writer=self.tick_writer,
                depth_store=getattr(backfill, "depth_store", None),
            )
        except Exception as exc:
            print(f"[VERIFIER][WARN] could not start data verifier: {exc}", flush=True)

    async def ensure_backfill_async(self, symbols):
        await asyncio.to_thread(self.ensure_backfill, symbols)

    # =====================================================
    # MAIN ASYNC LOOP
    # =====================================================

    async def run(self):
        print("[OHLC] Collector running", flush=True)
        while True:
            tick = await market_data_queue.get()
            self._process_tick(tick)

    # =====================================================
    # TICK PROCESSING
    # =====================================================

    @staticmethod
    def _normalize_symbol(raw_symbol):
        if raw_symbol is None:
            return None
        s = str(raw_symbol).strip().upper()
        if ":" in s:
            return s.split(":")[-1]
        return s

    def _process_tick(self, tick):
        data       = tick.get("data", {})
        raw_symbol = data.get("symbol", tick.get("symbol"))
        symbol     = self._normalize_symbol(raw_symbol)
        if not symbol:
            return

        if "ltp" not in data:
            return
        ltp = data["ltp"]
        self.latest_ltp[symbol] = ltp

        if "ltt" not in data:
            return

        # ── Local SQLite tick cache (kind='quote') ─────────────────────
        # Captures every field PostgreSQL's quote_<symbol> table has
        # (see tick_writer.QUOTE_EXTRA_COLUMNS), not just ltp/qty, so
        # nothing the broker feed sends is thrown away before it ever
        # reaches disk. ingest_ns is stamped here (arrival time at this
        # process), same role as pg_writer's ingest_ns upstream. The
        # broker payload's exact key names for volume/oi/circuit limits
        # weren't confirmed against a live feed when this was written —
        # each field below tries the most likely key name(s) and falls
        # back to None rather than raising, so an unrecognized field
        # just stores NULL instead of breaking ingestion. If a column
        # comes back consistently NULL, check what key OpenAlgo is
        # actually sending for it and adjust the .get() call below.
        if self.tick_writer is not None:
            self.tick_writer.enqueue_live(symbol, "quote", {
                "timestamp":      data["ltt"],
                "ltp":            ltp,
                "qty":            data.get("last_trade_quantity", 0),
                "ingest_ns":      time.time_ns(),
                "ltt":            data.get("ltt"),
                "volume":         data.get("volume"),
                "open":           data.get("open"),
                "high":           data.get("high"),
                "low":            data.get("low"),
                "close":          data.get("close"),
                "last_quantity":  data.get("last_trade_quantity", data.get("last_quantity")),
                "oi":             data.get("oi"),
                "upper_circuit":  data.get("upper_circuit", data.get("upper_circuit_limit")),
                "lower_circuit":  data.get("lower_circuit", data.get("lower_circuit_limit")),
            })

    # =====================================================
    # SHUTDOWN
    # =====================================================

    def shutdown(self):
        pass   # nothing to flush
