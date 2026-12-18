"""
Fill missing 1-minute candles of a PAST trading day from the OpenAlgo history API.

Used by the backfill when a day's 1m candles fail the completeness check (a
candle Parquet file, or the candle1m_<symbol> table built from Postgres ticks)
and some symbol has a few minutes with no candle. For each such symbol-day ONE
history call fetches the whole day's 1m bars; only the wanted (missing) minutes
are kept — candles that are already stored are never replaced.

Retry policy (CANDLE_API_RETRIES, default 9 attempts per symbol-day)
  * error / timeout / unreachable / zero-row reply ("no_data") -> wait, retry; each costs one attempt
  * the API answers WITH data but lacks some wanted minutes   -> asked 2 more times, then the
    remaining minutes are recorded as "API has none" (api_empty). That is a confirmed answer,
    not an outage, so those minutes can be accepted instead of failing the day forever.
  * wait between attempts: CANDLE_API_BACKOFF_BASE * 2**(n-1) seconds, capped at 30 s

Safety
  * Never raises into the backfill: every problem ends up in FillResult.error.
  * Circuit breaker: when the first symbol-day exhausts its attempts and no call has ever
    succeeded this run, the API is treated as down and nothing else is attempted.
  * CANDLE_API_MAX_SYMBOL_DAYS (50) caps symbol-days per run; CANDLE_API_MAX_SECS (900) caps
    total time spent waiting on the API.

Environment
  CANDLE_API_FILL            default "1"   — "0" turns the whole feature off
  CANDLE_API_RETRIES         default 9
  CANDLE_API_MAX_SYMBOL_DAYS default 50
  CANDLE_API_MAX_MISSING     default 60    — a symbol-day missing MORE minutes than this is treated
                                              as badly broken and left to the normal fallback
  CANDLE_API_MAX_SECS        default 900
  CANDLE_API_BACKOFF_BASE    default 1.0
  CANDLE_API_PACE_SECS       default 0.2   — pause between calls
  CANDLE_API_TIMEOUT         default 30    — seconds per HTTP call
  OPENALGO_API_KEY / OPENALGO_HOST (default http://127.0.0.1:5000) — same as trading/executor.py
"""

import os
import time
from dataclasses import dataclass, field
from datetime import date
from typing import Callable, Dict, List, Optional

import numpy as np
import pandas as pd

IST_MS = 19_800_000
EMPTY_CONFIRM_RETRIES = 2          # extra asks when the API answers with data but lacks the minute
_EPOCH_ORD = date(1970, 1, 1).toordinal()
CANDLE_COLUMNS = ["timestamp", "open", "high", "low", "close", "volume"]


def _env_on(name: str, default: str = "1") -> bool:
    return os.getenv(name, default).strip().lower() not in ("0", "false", "no", "off", "")


def _env_num(name: str, default, cast=int):
    try:
        return cast(os.getenv(name, str(default)).strip())
    except (TypeError, ValueError):
        return cast(default)


def fill_enabled() -> bool:
    return _env_on("CANDLE_API_FILL")


def max_missing_per_symbol_day() -> int:
    return _env_num("CANDLE_API_MAX_MISSING", 60)


def hhmm(minute_of_day: int) -> str:
    return f"{int(minute_of_day) // 60:02d}:{int(minute_of_day) % 60:02d}"


@dataclass
class FillResult:
    symbol: str
    day: date
    wanted: List[int]
    fetched: List[int] = field(default_factory=list)       # minutes of day the API supplied
    api_empty: List[int] = field(default_factory=list)     # API answered, has no candle for these
    unresolved: List[int] = field(default_factory=list)    # no usable answer (error / outage / skipped)
    attempts: int = 0
    error: str = ""
    rows: pd.DataFrame = field(default_factory=lambda: pd.DataFrame(columns=CANDLE_COLUMNS))

    @property
    def complete(self) -> bool:
        return not self.api_empty and not self.unresolved


def make_client():
    """(client, reason). client is None when the feature can't run."""
    key = os.getenv("OPENALGO_API_KEY", "").strip()
    if not key:
        return None, "OPENALGO_API_KEY is not set"
    try:
        from openalgo import api
    except Exception as exc:
        return None, f"openalgo package not importable ({exc})"
    try:
        host = os.getenv("OPENALGO_HOST", "http://127.0.0.1:5000")
        return api(api_key=key, host=host, timeout=_env_num("CANDLE_API_TIMEOUT", 30, float)), ""
    except Exception as exc:
        return None, f"could not create OpenAlgo client ({exc})"


def _bars_by_minute(df: pd.DataFrame, day: date) -> Dict[int, tuple]:
    """history() DataFrame -> {minute_of_day: (ts_ms, open, high, low, close, volume)} for `day`."""
    if df is None or len(df) == 0:
        return {}
    idx = df.index
    if isinstance(idx, pd.DatetimeIndex):
        if idx.tz is None:
            idx = idx.tz_localize("Asia/Kolkata")
        ms = idx.tz_convert("UTC").tz_localize(None).astype("datetime64[ns]").astype("int64") // 1_000_000
    elif "timestamp" in df.columns:
        v = pd.to_numeric(df["timestamp"], errors="coerce").to_numpy(dtype="float64")
        ms = np.where(v < 1e11, v * 1000.0, v).astype("int64")
    else:
        return {}
    cols = {str(c).lower(): c for c in df.columns}
    if not all(c in cols for c in ("open", "high", "low", "close")):
        return {}
    o = pd.to_numeric(df[cols["open"]], errors="coerce").to_numpy(dtype="float64")
    h = pd.to_numeric(df[cols["high"]], errors="coerce").to_numpy(dtype="float64")
    l = pd.to_numeric(df[cols["low"]], errors="coerce").to_numpy(dtype="float64")
    c = pd.to_numeric(df[cols["close"]], errors="coerce").to_numpy(dtype="float64")
    vol = (pd.to_numeric(df[cols["volume"]], errors="coerce").fillna(0).to_numpy(dtype="float64")
           if "volume" in cols else np.zeros(len(df)))
    day_num = day.toordinal() - _EPOCH_ORD
    out: Dict[int, tuple] = {}
    for i in range(len(ms)):
        if np.isnan(o[i]) or np.isnan(c[i]):
            continue
        am = (int(ms[i]) + IST_MS) // 60_000
        if am // 1440 != day_num:
            continue
        mod = am % 1440
        out.setdefault(mod, (am * 60_000 - IST_MS, float(o[i]), float(h[i]), float(l[i]), float(c[i]), int(vol[i])))
    return out


class CandleFiller:
    """Shared by one backfill run: holds the client, the per-run budget and the circuit breaker."""

    def __init__(self, client=None, retries: Optional[int] = None, max_symbol_days: Optional[int] = None,
                 max_secs: Optional[float] = None, sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic):
        self.sleep = sleep
        self.clock = clock
        self.retries = max(1, retries if retries is not None else _env_num("CANDLE_API_RETRIES", 9))
        self.max_symbol_days = (max_symbol_days if max_symbol_days is not None
                                else _env_num("CANDLE_API_MAX_SYMBOL_DAYS", 50))
        self.max_secs = max_secs if max_secs is not None else _env_num("CANDLE_API_MAX_SECS", 900, float)
        self.backoff_base = _env_num("CANDLE_API_BACKOFF_BASE", 1.0, float)
        self.pace = _env_num("CANDLE_API_PACE_SECS", 0.2, float)
        self.reason = ""
        self.enabled = fill_enabled()
        if not self.enabled:
            self.reason = "CANDLE_API_FILL is off"
        if client is None and self.enabled:
            client, self.reason = make_client()
        self.client = client
        self.used = 0                 # symbol-days attempted
        self.api_down = False
        self._ever_ok = False
        self._spent = 0.0             # seconds spent sleeping between attempts
        self._announced: set = set()

    # ------------------------------------------------------------------
    def available(self) -> bool:
        return self.enabled and self.client is not None and not self.api_down

    def _refuse(self, res: FillResult, why: str) -> FillResult:
        res.unresolved = list(res.wanted)
        res.error = why
        return res

    def _call(self, symbol: str, exchange: str, day: date):
        """(DataFrame | None, error text)."""
        try:
            iso = day.isoformat()
            reply = self.client.history(symbol=symbol, exchange=exchange, interval="1m",
                                        start_date=iso, end_date=iso)
        except Exception as exc:
            return None, f"{type(exc).__name__}: {exc}"
        if isinstance(reply, pd.DataFrame):
            return reply, ""
        if isinstance(reply, dict):
            return None, str(reply.get("error_type") or reply.get("status") or "error") + ": " + str(reply.get("message", ""))[:160]
        return None, f"unexpected reply {type(reply).__name__}"

    def fill(self, symbol: str, day: date, minutes, exchange: str = "NSE") -> FillResult:
        want = sorted({int(m) for m in minutes})
        res = FillResult(symbol=symbol, day=day, wanted=want)
        if not want:
            return res
        try:
            return self._fill(res, want, exchange)
        except Exception as exc:                     # never into the backfill
            res.error = f"{type(exc).__name__}: {exc}"
            res.unresolved = [m for m in want if m not in set(res.fetched) | set(res.api_empty)]
            return res

    def _fill(self, res: FillResult, want: List[int], exchange: str) -> FillResult:
        if not self.enabled or self.client is None:
            return self._refuse(res, self.reason or "API fill unavailable")
        if self.api_down:
            return self._refuse(res, "OpenAlgo API unreachable (an earlier call used all its attempts)")
        if self.used >= self.max_symbol_days:
            return self._refuse(res, f"per-run cap of {self.max_symbol_days} symbol-days reached")
        if self._spent >= self.max_secs:
            return self._refuse(res, f"time budget of {self.max_secs:.0f}s spent waiting on the API")
        self.used += 1

        remaining = set(want)
        got: Dict[int, tuple] = {}
        confirm, last_err, confirmed_empty = 0, "", False
        for attempt in range(1, self.retries + 1):
            res.attempts = attempt
            if attempt == 1 and self.used > 1 and self.pace > 0:
                self.sleep(self.pace)                 # gentle pacing between symbol-days
            df, err = self._call(res.symbol, exchange, res.day)
            if df is None:
                last_err = err
            else:
                self._ever_ok = True
                bars = _bars_by_minute(df, res.day)
                for m in list(remaining):
                    if m in bars:
                        got[m] = bars[m]
                        remaining.discard(m)
                if not remaining:
                    break
                if bars:
                    confirm += 1
                    last_err = ""
                    if confirm > EMPTY_CONFIRM_RETRIES:
                        confirmed_empty = True
                        break
                else:
                    last_err = "no_data: reply had no candles for that day"
            if attempt < self.retries:
                wait = min(30.0, self.backoff_base * (2 ** (attempt - 1)))
                self._spent += wait
                self.sleep(wait)

        res.fetched = sorted(got)
        if got:
            rows = [got[m] for m in res.fetched]
            res.rows = pd.DataFrame(rows, columns=CANDLE_COLUMNS)
        if remaining:
            if confirmed_empty:
                res.api_empty = sorted(remaining)
            else:
                res.unresolved = sorted(remaining)
                res.error = last_err or "no usable reply"
                if not self._ever_ok:
                    self.api_down = True
        return res
