"""
Backfill report — the BackfillManager's own record of what it did.

The manager creates one BackfillReport per run and calls it at every point where
it writes data (tick/depth fetches, archive download + verify, 1m candle cache,
history candles, daily candles, depth RAM seeding). At the end of the run it is
written to JSON. data_verifier.py reads that file and checks the stored data
against it — so "what the backfill says it did" and "what is really there" are
compared by two independent pieces of code.

What is recorded
  run        when it started / finished, market mode, symbol list, F&O set, local db,
             archive directory, phase timings
  windows    the dates the run aimed for (tick window, depth day, candle window, ...)
  config     TIMEFRAMES and MIN_CANDLES the run used (the verifier re-derives the needed
             history from these)
  retention  cutoffs below which old rows are deliberately pruned
  archive    each Parquet file: where, downloaded or cached, verify PASS/FAIL, and
             whether it is trusted to cover that day (so Postgres was skipped)
  writes     per symbol / table / source / IST day: rows written and first/last timestamp
  repairs    1m candles the OpenAlgo history API was asked for (a candle Parquet or the candle1m table
             had minutes missing): which minutes were fetched, which the API also lacks, attempts used
  depth_ram  symbols and snapshots seeded into RAM

Every method here swallows its own exceptions: reporting must never be able to
break a backfill. The report file is written once when the run begins (marked
unfinished, so a crashed run can't be mistaken for a complete one) and again when
it ends, atomically.

Environment
  BACKFILL_REPORT        default "1"  — "0" disables recording
  BACKFILL_REPORT_PATH   default "<project root>/reports/backfill_report.json"
"""

import json
import os
import threading
from datetime import date, datetime
from typing import Dict, Optional, Tuple

import numpy as np
import pandas as pd

SCHEMA = 1
IST_MS = 19_800_000
DAY_MS = 86_400_000
_EPOCH_ORD = date(1970, 1, 1).toordinal()
TS_COLUMNS = ("timestamp", "ts_ms", "ts")


def default_path() -> str:
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    return os.getenv("BACKFILL_REPORT_PATH") or os.path.join(root, "reports", "backfill_report.json")


def _day_iso(day_num: int) -> str:
    return date.fromordinal(int(day_num) + _EPOCH_ORD).isoformat()


def _to_ms_array(obj) -> np.ndarray:
    """DataFrame (timestamp / ts_ms / ts column), Series, list or array of epoch values
    (s / ms / us / ns) or datetimes  ->  int64 epoch milliseconds."""
    if isinstance(obj, pd.DataFrame):
        col = next((c for c in TS_COLUMNS if c in obj.columns), None)
        if col is None:
            raise ValueError(f"no timestamp column in {list(obj.columns)}")
        obj = obj[col]
    ser = pd.Series(obj)
    if ser.empty:
        return np.empty(0, dtype="int64")
    if pd.api.types.is_datetime64_any_dtype(ser):
        dt = pd.to_datetime(ser, utc=True)
        return ((dt - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(milliseconds=1)).to_numpy("int64")
    arr = pd.to_numeric(ser, errors="coerce").dropna().to_numpy("int64")
    if arr.size == 0:
        return arr
    mag = abs(int(arr[0]))
    if mag > 10 ** 17:
        return arr // 1_000_000
    if mag > 10 ** 14:
        return arr // 1_000
    if mag > 10 ** 11:
        return arr
    return arr * 1000


class BackfillReport:
    def __init__(self, path: Optional[str] = None):
        self.enabled = os.getenv("BACKFILL_REPORT", "1").strip().lower() not in ("0", "false", "no", "off", "")
        self.path = path or default_path()
        self._lock = threading.Lock()
        self._warned = False
        self._reset()

    def _reset(self):
        self._run: dict = {}
        self._windows: dict = {}
        self._retention: dict = {}
        self._config: dict = {}
        self._archive: Dict[Tuple[str, str], dict] = {}
        self._writes: Dict[tuple, list] = {}
        self._depth_ram: Optional[dict] = None
        self._notes: list = []
        self._repairs: Dict[tuple, dict] = {}

    def _oops(self, where: str, exc: Exception):
        if not self._warned:
            self._warned = True
            print(f"[BACKFILL][REPORT][WARN] {where} failed ({exc}) — backfill report may be incomplete", flush=True)

    # ── lifecycle ────────────────────────────────────────────────────
    def begin(self, now: datetime, mode: str, symbols, windows: dict, retention: dict,
              archive_dir: str = "", db: str = "", config: Optional[dict] = None):
        """Start a run. Also writes the file straight away, marked unfinished."""
        if not self.enabled:
            return
        try:
            with self._lock:
                self._reset()
                self._run = {
                    "started": datetime.now(now.tzinfo).isoformat(timespec="seconds"),
                    "finished": None,
                    "now": now.isoformat(timespec="seconds"),
                    "mode": mode,
                    "symbols": [s["symbol"] if isinstance(s, dict) else str(s) for s in symbols],
                    "fo_underlyings": [],
                    "db": db,
                    "archive_dir": archive_dir,
                    "phases": {},
                }
                self._windows = dict(windows)
                self._retention = dict(retention)
                self._config = dict(config or {})
            self._write()
        except Exception as exc:
            self._oops("begin", exc)

    def finish(self, fo_underlyings=(), phases=None) -> Optional[str]:
        if not self.enabled:
            return None
        try:
            with self._lock:
                self._run["finished"] = datetime.now().astimezone().isoformat(timespec="seconds")
                self._run["fo_underlyings"] = sorted(str(s).upper() for s in (fo_underlyings or ()))
                self._run["phases"] = {str(n): round(float(s), 1) for n, s in (phases or [])}
            return self._write()
        except Exception as exc:
            self._oops("finish", exc)
            return None

    # ── recording ────────────────────────────────────────────────────
    def archive(self, kind: str, day, **fields):
        """One Parquet file: path, fetched ('downloaded'|'cached'|'missing'),
        verify ('PASS'|'FAIL'), covered (True = trusted, Postgres skipped), gaps."""
        if not self.enabled:
            return
        try:
            key = (str(kind), str(day))
            with self._lock:
                e = self._archive.setdefault(key, {"kind": str(kind), "day": str(day)})
                e.update({k: v for k, v in fields.items() if v is not None})
        except Exception as exc:
            self._oops("archive", exc)

    def frame(self, dataset: str, symbol: str, table: str, data, source: str):
        """Record rows just written to `table`. `data`: the DataFrame/Series/list of
        timestamps that was handed to the writer. Aggregated per IST day."""
        if not self.enabled:
            return
        try:
            ts = _to_ms_array(data)
            if ts.size == 0:
                return
            day = (ts + IST_MS) // DAY_MS
            g = pd.DataFrame({"d": day, "t": ts}).groupby("d")["t"].agg(["count", "min", "max"])
            with self._lock:
                for dn, row in g.iterrows():
                    key = (str(dataset), str(symbol), str(table), str(source), int(dn))
                    n, lo, hi = int(row["count"]), int(row["min"]), int(row["max"])
                    cur = self._writes.get(key)
                    if cur is None:
                        self._writes[key] = [n, lo, hi]
                    else:
                        cur[0] += n
                        cur[1] = min(cur[1], lo)
                        cur[2] = max(cur[2], hi)
        except Exception as exc:
            self._oops(f"frame({dataset})", exc)

    def repair(self, target: str, day, symbol: str, where: str, wanted=(), fetched=(), api_empty=(),
               unresolved=(), attempts: int = 0, error: str = "", rewritten: bool = False, note: str = ""):
        """One OpenAlgo candle repair of a (day, symbol). Minutes are minutes of the IST day (0-1439).
        target: "parquet" (file rewritten) or "postgres" (candle1m table upsert); where: file or table."""
        if not self.enabled:
            return
        try:
            d = day.isoformat() if hasattr(day, "isoformat") else str(day)
            rec = {"target": target, "day": d, "symbol": str(symbol), "where": str(where),
                   "wanted": sorted(int(m) for m in wanted), "fetched": sorted(int(m) for m in fetched),
                   "api_empty": sorted(int(m) for m in api_empty), "unresolved": sorted(int(m) for m in unresolved),
                   "attempts": int(attempts), "error": str(error or ""), "rewritten": bool(rewritten)}
            if note:
                rec["note"] = str(note)
            with self._lock:
                self._repairs[(target, d, str(symbol))] = rec
        except Exception as exc:
            self._oops("repair", exc)

    def depth_ram(self, symbols: int, snapshots: int, window_secs: int):
        if not self.enabled:
            return
        try:
            with self._lock:
                self._depth_ram = {"symbols": int(symbols), "snapshots": int(snapshots), "window_secs": int(window_secs)}
        except Exception as exc:
            self._oops("depth_ram", exc)

    def note(self, msg: str):
        if not self.enabled:
            return
        try:
            with self._lock:
                self._notes.append(str(msg))
        except Exception as exc:
            self._oops("note", exc)

    # ── output ───────────────────────────────────────────────────────
    def snapshot(self) -> dict:
        with self._lock:
            writes = [
                {"dataset": k[0], "symbol": k[1], "table": k[2], "source": k[3], "day": _day_iso(k[4]),
                 "rows": v[0], "first_ms": v[1], "last_ms": v[2]}
                for k, v in sorted(self._writes.items())
            ]
            return {
                "schema": SCHEMA,
                "run": dict(self._run),
                "windows": dict(self._windows),
                "retention": dict(self._retention),
                "config": dict(self._config),
                "archive": [dict(v) for _, v in sorted(self._archive.items())],
                "writes": writes,
                "repairs": [dict(v) for _, v in sorted(self._repairs.items())],
                "depth_ram": dict(self._depth_ram) if self._depth_ram else None,
                "notes": list(self._notes),
            }

    def _write(self) -> str:
        data = self.snapshot()
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        tmp = f"{self.path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=1)
        os.replace(tmp, self.path)
        return self.path
