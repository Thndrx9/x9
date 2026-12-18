"""
Data verifier - reads the report the backfill wrote and checks, minute by minute,
that all the data the system needs is really stored.

Two programs, one file between them:

  backfill/backfill_report.py   BackfillManager records, WHILE it runs, everything it
                                fetched and wrote (which table, which day, how many rows,
                                which Parquet files it downloaded / verified / trusted, the
                                TIMEFRAMES and MIN_CANDLES it ran with) and saves it as
                                reports/backfill_report.json.
  data_verifier.py (this file)  Reads that JSON, works out for itself how much history is
                                needed, finds where every day of it lives (Parquet file or
                                Postgres table) and checks every minute of it.

What "needed" means
  TIMEFRAMES (e.g. 1m,5m,30m) and MIN_CANDLES (default 15) -> the largest timeframe needs
  MIN_CANDLES x its length of history -> ceil(minutes / 375) + 1 trading days back from the
  backfill's day (the same formula the backfill uses). That history is split like this:

    older days      1-minute CANDLES  candle1m Parquet file or candle1m_<symbol> table.
                    Every one of the 375 minutes (09:15-15:29; 360 to 15:14 for F&O
                    symbols before 2026-12-07) must be present.
    recent days     raw TICKS         quote Parquet file or quote_<symbol>_backfill / _live.
                    Every minute must have a tick, with the "quiet" rule below. For today the
                    check runs up to the moment the backfill finished.
    depth           the last 30 minutes of depth snapshots (depth Parquet file or
                    depth_<symbol>_backfill / _live), same per-minute rule.
    daily candles   every trading day of the last 30 up to yesterday (daily_<symbol>).
    depth RAM       the 30-minute RAM window, only when run inside the trading process.

The "quiet" rule (same idea as parquet_verify.py): a symbol with no tick in a minute is
"quiet" - not missing - when the feed was alive that minute (some other symbol has a tick),
the silence is at most VERIFY_QUIET_MAX_MINUTES long (default 10), and it is not at the very
start or end of the checked range. A minute in which NO symbol has a tick is a feed gap and
fails for everyone. Candles are never quiet: all 375 minutes must exist.

On top of that it checks that every write the backfill recorded really landed (VERIFIED /
SHORT / LOST / TABLE MISSING / RANGE) and that the Parquet files it trusted are on disk.

Result and exit code
  RESULT: PASS  -> exit 0     everything present
  RESULT: FAIL  -> exit 1     something is missing (the report says what, per symbol, and where
                              it looked)
  (could not run) -> exit 2   backfill report missing / wrong version, or the database is
                              unreachable - nothing was checked

Use
  automatic   candles/ohlc.py starts it on a thread right after the backfill finishes
              (prints one RESULT line; never affects the running app)
  by hand     uv run data_verifier.py [path/to/backfill_report.json]

Output: reports/data_verifier_<YYYYmmdd_HHMMSS>.txt and data_verifier_latest.txt (text only).

Environment:
  DATA_VERIFIER               default "1"  - "0" disables the automatic run
  DATA_VERIFIER_DIR           default "<project root>/reports"
  DATA_VERIFIER_KEEP          default "30" - timestamped reports to keep
  VERIFY_QUIET_MAX_MINUTES    default "10" - longest silence of one symbol still called quiet
  BACKFILL_REPORT_PATH        where the backfill report lives (shared with the backfill)

It runs with its own database connection and can never raise into the trading system.
"""

import glob
import json
import math
import os
import re
import shutil
import sys
import threading
import traceback
from collections import defaultdict
from datetime import date, datetime, time as dtime, timedelta
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from backfill.backfill_report import default_path as default_manifest_path
from candles.gap_detector import continuous_close_secs
from engine.market_time import is_trading_day, trading_day_n_back, tz_kolkata
from storage.tick_writer import _conn_params, _safe_symbol

IST_MS = 19_800_000
DAY_MS = 86_400_000
_EPOCH_ORD = date(1970, 1, 1).toordinal()

OPEN_MIN = 9 * 60 + 15                 # minute-of-day 09:15
CLOSE_MIN = 15 * 60 + 30               # 15:30 (exclusive)
SESSION_MINUTES = 375
DEPTH_WINDOW_MIN = 30
MANIFEST_SCHEMA = 1

OK, PARTIAL, MISSING, PENDING = "OK", "PARTIAL", "MISSING", "PENDING"
VERIFIED, SHORT, LOST, TABLE_MISSING, RANGE = "VERIFIED", "SHORT", "LOST", "TABLE MISSING", "RANGE"

DATASETS = ("quote", "depth", "candle1m", "daily", "depth_ram")
CLAIM_DATASETS = ("quote", "depth", "candle1m", "history_candles", "daily")
_TIME_COL = {"quote": "timestamp", "depth": "ts_ms", "candle1m": "ts_ms",
             "history_candles": "ts_ms", "daily": "timestamp"}
_RETENTION_KEY = {"quote": "ticks_before_ms", "depth": "ticks_before_ms", "candle1m": "candle1m_before_ms",
                  "history_candles": "history_before_ms", "daily": "daily_before_ms"}


# -----------------------------------------------------------------------------
# small helpers
# -----------------------------------------------------------------------------
def _day_num(d: date) -> int:
    return d.toordinal() - _EPOCH_ORD


def _num_to_day(n: int) -> date:
    return date.fromordinal(int(n) + _EPOCH_ORD)


def _fmt_ms(ms, with_date=True) -> str:
    if ms is None:
        return ""
    dt = datetime.fromtimestamp(int(ms) / 1000.0, tz_kolkata)
    return dt.strftime("%Y-%m-%d %H:%M:%S" if with_date else "%H:%M:%S")


def _am_to_ms(am: int) -> int:
    """absolute IST minute number -> epoch ms of that minute's start."""
    return int(am) * 60_000 - IST_MS


def _ms_to_am(ms: int) -> int:
    return (int(ms) + IST_MS) // 60_000


def _hhmm(am: int) -> str:
    m = int(am) % 1440
    return f"{m // 60:02d}:{m % 60:02d}"


def _tdays(a: date, b: date) -> List[date]:
    """Trading days from a to b inclusive."""
    out, d = [], a
    while d <= b:
        if is_trading_day(d):
            out.append(d)
        d += timedelta(days=1)
    return out


def _ident_ok(name: str) -> bool:
    return re.fullmatch(r"[a-z0-9_]+", name) is not None


def _tf_seconds(tf: str) -> int:
    total = sum(int(v) * (60 if u == "m" else 1) for v, u in re.findall(r"(\d+)([ms])", tf.lower()))
    if total == 0:
        raise ValueError(f"invalid timeframe {tf!r}")
    return total


def _ms_array(a: np.ndarray) -> np.ndarray:
    """Epoch values in s / ms / us / ns -> ms (magnitude rule parquet_verify uses)."""
    a = np.asarray(a, dtype="int64")
    if a.size == 0:
        return a
    mag = int(np.abs(a[0]))
    if mag > 10 ** 17:
        return a // 1_000_000
    if mag > 10 ** 14:
        return a // 1_000
    if mag > 10 ** 11:
        return a
    return a * 1000


def _runs(a: np.ndarray):
    """sorted unique ints -> [(start, end)] of consecutive runs."""
    if a.size == 0:
        return []
    brk = np.where(np.diff(a) != 1)[0]
    starts = np.concatenate(([a[0]], a[brk + 1]))
    ends = np.concatenate((a[brk], [a[-1]]))
    return list(zip(starts.tolist(), ends.tolist()))


def _ranges_text(missing: np.ndarray, limit: int = 6) -> str:
    runs = _runs(missing)
    parts = [(_hhmm(a) if a == b else f"{_hhmm(a)}-{_hhmm(b)}") for a, b in runs[:limit]]
    if len(runs) > limit:
        parts.append(f"+{len(runs) - limit} more run(s)")
    return ", ".join(parts)


def _quiet_max() -> int:
    try:
        return max(0, int(os.getenv("VERIFY_QUIET_MAX_MINUTES", "10")))
    except ValueError:
        return 10


# -----------------------------------------------------------------------------
# readers: Parquet and local Postgres (minutes that have data)
# -----------------------------------------------------------------------------
def _parquet_minutes(path: str, kind: str) -> Dict[str, np.ndarray]:
    """{symbol as spelled in the file: sorted unique absolute IST minutes that have a row}.
    Streams the file in batches (symbol + timestamp [+ record_type] columns only); for
    quote files every row counts except record_type == "daily_close" (an end-of-day summary,
    not a tick). Real files carry "trade" rows (current format) or "trade"+"full" pairs (older
    format): either way each is a tick, so nothing here depends on which of the two it is."""
    pf = pq.ParquetFile(path)
    names = pf.schema_arrow.names
    ts_col = next((c for c in ("ts_ms", "timestamp", "ts") if c in names), None)
    if "symbol" not in names or ts_col is None:
        raise ValueError(f"no symbol/timestamp column in {os.path.basename(path)} (columns: {names})")
    cols = ["symbol", ts_col]
    has_rt = kind == "quote" and "record_type" in names
    if has_rt:
        cols.append("record_type")
    acc: Dict[str, List[np.ndarray]] = defaultdict(list)
    for batch in pf.iter_batches(batch_size=500_000, columns=cols):
        t = pa.Table.from_batches([batch])
        if has_rt:
            t = t.filter(pc.fill_null(pc.not_equal(t["record_type"], "daily_close"), True))
        col = t[ts_col]
        if pa.types.is_timestamp(col.type):
            col = pc.cast(pc.cast(col, pa.timestamp("ms")), pa.int64())
            t = t.set_column(t.schema.get_field_index(ts_col), ts_col, col)
        t = t.filter(pc.is_valid(t[ts_col]))                  # rows without a timestamp can't count
        if t.num_rows == 0:
            continue
        ts = _ms_array(t[ts_col].to_numpy(zero_copy_only=False).astype("int64"))
        df = pd.DataFrame({"s": t["symbol"].to_numpy(zero_copy_only=False), "am": (ts + IST_MS) // 60_000})
        for sym, grp in df.drop_duplicates().groupby("s")["am"]:
            if sym is not None:
                acc[str(sym)].append(grp.to_numpy("int64"))
    return {s: np.unique(np.concatenate(v)) for s, v in acc.items()}


def _symbol_resolver(file_symbols):
    """app-side name -> the file's spelling (same two-key rule as ArchiveSync)."""
    smap = {}
    for s in file_symbols:
        smap.setdefault(s.upper(), s)
        smap.setdefault(_safe_symbol(s), s)

    def resolve(name):
        return smap.get(str(name).upper()) or smap.get(_safe_symbol(name))
    return resolve


def _existing_tables(conn, tables: List[str]) -> set:
    cur = conn.cursor()
    cur.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename = ANY(%s)", (tables,))
    out = {r[0] for r in cur.fetchall()}
    cur.close()
    return out


def _db_minutes(conn, tables: List[str], time_col: str, since_ms: int, until_ms: Optional[int] = None,
                chunk: int = 20):
    """Distinct absolute IST minutes that have a row, per table, in [since_ms, until_ms).
    Returns (minutes {table: sorted int64 array}, existing tables, errors {table: msg})."""
    out: Dict[str, np.ndarray] = {}
    errors: Dict[str, str] = {}
    tables = [t for t in tables if _ident_ok(t)]
    if not tables:
        return out, set(), errors
    existing = _existing_tables(conn, tables)
    todo = sorted(existing)
    cur = conn.cursor()
    for i in range(0, len(todo), chunk):
        part = todo[i:i + chunk]
        branches, params = [], []
        for tb in part:
            q = (f'SELECT %s::text, ((("{time_col}") + {IST_MS}) / 60000)::bigint AS m FROM "{tb}" '
                 f'WHERE "{time_col}" >= %s')
            params += [tb, int(since_ms)]
            if until_ms is not None:
                q += f' AND "{time_col}" < %s'
                params.append(int(until_ms))
            branches.append(q + " GROUP BY 2")
        try:
            cur.execute(" UNION ALL ".join(branches), params)
            got: Dict[str, list] = defaultdict(list)
            for tb, m in cur.fetchall():
                got[tb].append(int(m))
            for tb, v in got.items():
                out[tb] = np.array(sorted(v), dtype="int64")
        except Exception as exc:                      # autocommit: nothing to roll back
            msg = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
            for tb in part:
                errors[tb] = msg
    cur.close()
    return out, existing, errors


def _db_day_stats(conn, tables: List[str], time_col: str, since_ms: int, chunk: int = 20):
    """One GROUP BY per table, batched with UNION ALL. Returns
    (stats, existing, errors): stats[table][ist_day_number] = (rows, first_ms, last_ms)."""
    stats: Dict[str, Dict[int, Tuple[int, int, int]]] = defaultdict(dict)
    errors: Dict[str, str] = {}
    tables = [t for t in tables if _ident_ok(t)]
    if not tables:
        return stats, set(), errors
    existing = _existing_tables(conn, tables)
    todo = sorted(existing)
    cur = conn.cursor()
    for i in range(0, len(todo), chunk):
        part = todo[i:i + chunk]
        branches, params = [], []
        for tb in part:
            branches.append(
                f'SELECT %s::text, ((("{time_col}") + {IST_MS}) / {DAY_MS})::bigint AS d, '
                f'count(*), min("{time_col}"), max("{time_col}") FROM "{tb}" '
                f'WHERE "{time_col}" >= %s GROUP BY 2'
            )
            params += [tb, int(since_ms)]
        try:
            cur.execute(" UNION ALL ".join(branches), params)
            for tb, d, n, lo, hi in cur.fetchall():
                stats[tb][int(d)] = (int(n), int(lo), int(hi))
        except Exception as exc:
            msg = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
            for tb in part:
                errors[tb] = msg
    cur.close()
    return stats, existing, errors


# -----------------------------------------------------------------------------
# the per-minute rule
# -----------------------------------------------------------------------------
def _classify(needed: np.ndarray, have: np.ndarray, alive: Optional[np.ndarray], quiet_max: int):
    """needed / have: sorted unique absolute minutes. alive: minutes in which ANY symbol had
    data (None = candles: no quiet minutes allowed).
    Returns (missing minutes, quiet minute count, present count)."""
    present = np.intersect1d(needed, have, assume_unique=True)
    absent = np.setdiff1d(needed, present, assume_unique=True)
    if absent.size == 0 or alive is None:
        return absent, 0, int(present.size)
    feed_down = ~np.isin(absent, alive)
    missing = [absent[feed_down]]                      # nobody had data: a feed gap, for everyone
    quiet = 0
    for a, b in _runs(absent[~feed_down]):             # only this symbol was silent
        length = b - a + 1
        at_edge = a <= needed[0] or b >= needed[-1]
        if length <= quiet_max and not at_edge and present.size:
            quiet += length
        else:
            missing.append(np.arange(a, b + 1, dtype="int64"))
    miss = np.unique(np.concatenate(missing)) if any(m.size for m in missing) else np.empty(0, dtype="int64")
    return miss, quiet, int(present.size)


# -----------------------------------------------------------------------------
# the report object
# -----------------------------------------------------------------------------
class _Report:
    def __init__(self, now: datetime, symbols: List[str], db_label: str):
        self.now = now
        self.symbols = symbols
        self.db_label = db_label
        self.run: dict = {}
        self.manifest_path = ""
        self.rows: List[dict] = []
        self.locations: Dict[Tuple[str, str, str], dict] = {}
        self.windows: Dict[str, str] = {}
        self.derivation: List[str] = []
        self.notes: List[str] = []
        self.claims: List[dict] = []
        self.archive_rows: List[dict] = []
        self.repairs: List[dict] = []          # OpenAlgo candle repairs the backfill recorded
        self.excused: List[dict] = []          # missing candle minutes accepted: OpenAlgo has none either

    def loc(self, dataset, store, where, expected_items=None):
        key = (dataset, store, where)
        e = self.locations.get(key)
        if e is None:
            e = {"dataset": dataset, "store": store, "where": where, "days": set(), "symbols": set(),
                 "amount": 0, "first": None, "last": None, "found": 0, "expected": expected_items,
                 "exists": None}
            self.locations[key] = e
        return e

    def touch(self, dataset, store, where, symbol, day, amount, first_ms, last_ms):
        e = self.loc(dataset, store, where)
        if amount:
            e["days"].add(day)
            e["symbols"].add(symbol)
            e["amount"] += amount
            e["first"] = first_ms if e["first"] is None else min(e["first"], first_ms)
            e["last"] = last_ms if e["last"] is None else max(e["last"], last_ms)

    def add(self, dataset, symbol, day, status, expected, present, quiet, missing, ranges, locations, note=""):
        self.rows.append({"dataset": dataset, "symbol": symbol, "day": str(day), "status": status,
                          "expected": expected, "present": present, "quiet": quiet, "missing": missing,
                          "ranges": ranges, "locations": locations or "-", "note": note, "claim": ""})


# -----------------------------------------------------------------------------
# the backfill report (input) and what it implies
# -----------------------------------------------------------------------------
def load_manifest(path: str) -> dict:
    if not os.path.isfile(path):
        raise FileNotFoundError(
            f"backfill report not found: {path} - run the backfill first (it writes this file), "
            f"or pass the path to a backfill_report.json")
    with open(path, "r", encoding="utf-8") as f:
        m = json.load(f)
    if m.get("schema") != MANIFEST_SCHEMA:
        raise ValueError(f"{path}: backfill report schema {m.get('schema')!r}, this verifier reads schema {MANIFEST_SCHEMA}")
    for k in ("run", "windows"):
        if k not in m:
            raise ValueError(f"{path}: backfill report has no '{k}' section")
    return m


def derive_needed_start(manifest: dict) -> dict:
    """How much history the configured timeframes need (the backfill's own formula)."""
    cfg = manifest.get("config") or {}
    tfs, min_c, src = cfg.get("timeframes"), cfg.get("min_candles"), "backfill report"
    if not tfs or min_c is None:
        tfs = [t.strip() for t in os.getenv("TIMEFRAMES", "1m,5m").split(",") if t.strip()]
        min_c = int(os.getenv("MIN_CANDLES", "15"))
        src = "environment (this backfill report has no config section)"
    largest = max(tfs, key=_tf_seconds)
    minutes = min_c * _tf_seconds(largest) / 60
    days_back = math.ceil(minutes / SESSION_MINUTES) + 1
    today = date.fromisoformat(manifest["windows"]["today"])
    d, counted = today, 0
    while counted < days_back:
        d -= timedelta(days=1)
        if is_trading_day(d):
            counted += 1
    return {"timeframes": list(tfs), "min_candles": int(min_c), "largest": largest, "minutes": minutes,
            "days_back": days_back, "start": d, "source": src}


def _run_end_ms(run: dict, today: date) -> int:
    """The moment up to which today's data is the backfill's responsibility: when it finished
    (or started, if it never finished), capped at the 15:30 close."""
    close_ms = int(datetime.combine(today, dtime(15, 30), tzinfo=tz_kolkata).timestamp() * 1000)
    raw = run.get("finished") or run.get("started") or run.get("now")
    try:
        ms = int(datetime.fromisoformat(raw).timestamp() * 1000)
    except Exception:
        return close_ms
    return min(ms, close_ms)


# -----------------------------------------------------------------------------
# checks
# -----------------------------------------------------------------------------
def _collect(rep, dataset, kind, names, days, pq_path, patterns, tcol, conn, db, since_ms, until_ms):
    """Where do the minutes live? Returns {(symbol, day_number): [(where, minutes array)]}."""
    per: Dict[Tuple[str, int], list] = defaultdict(list)
    for day in days:
        path = pq_path(day, kind)
        e = rep.loc(dataset, "parquet", path)
        if not (os.path.isfile(path) and os.path.getsize(path) > 0):
            e["exists"] = False
            continue
        e["exists"] = True
        try:
            stats = _parquet_minutes(path, kind)
        except Exception as exc:
            rep.notes.append(f"could not read {path}: {exc}")
            continue
        resolve = _symbol_resolver(stats.keys())
        dn = _day_num(day)
        for n in names:
            fs = resolve(n)
            if fs is None:
                continue
            arr = stats[fs]
            arr = arr[(arr // 1440) == dn]
            if arr.size:
                per[(n, dn)].append((f"parquet:{path}", arr))
                rep.touch(dataset, "parquet", path, n, day, int(arr.size), _am_to_ms(arr[0]), _am_to_ms(arr[-1]))
    for src, pattern in patterns.items():
        tabs = {n: pattern.replace("<symbol>", _safe_symbol(n)) for n in names}
        mins, existing, errs = _db_minutes(conn, list(tabs.values()), tcol, since_ms, until_ms)
        e = rep.loc(dataset, "postgres", f"{db}.{pattern}", expected_items=len(names))
        e["found"] = max(e["found"], len(existing))
        e["exists"] = bool(e["found"])
        if errs:
            rep.notes.append(f"{dataset} {src}: query failed for {len(errs)} table(s): {next(iter(errs.values()))}")
        for n, tb in tabs.items():
            arr = mins.get(tb)
            if arr is None or not arr.size:
                continue
            for dn in np.unique(arr // 1440).tolist():
                sel = arr[(arr // 1440) == dn]
                per[(n, int(dn))].append((f"pg:{db}.{tb}", sel))
                rep.touch(dataset, "postgres", f"{db}.{pattern}", n, _num_to_day(dn), int(sel.size),
                          _am_to_ms(sel[0]), _am_to_ms(sel[-1]))
    return per


def _evaluate(rep, dataset, names, days, per, needed_fn, strict_candles, quiet_max, label, excuse=None):
    """Judge every (symbol, day): needed minutes vs minutes found, from any source.
    excuse(day, name) -> absolute minutes the backfill recorded as confirmed empty at the API."""
    alive_by_day: Dict[int, np.ndarray] = {}
    if not strict_candles:
        grouped: Dict[int, list] = defaultdict(list)
        for (n, dn), srcs in per.items():
            for _, arr in srcs:
                grouped[dn].append(arr)
        alive_by_day = {dn: np.unique(np.concatenate(v)) for dn, v in grouped.items()}
    empty = np.empty(0, dtype="int64")
    for day in days:
        dn = _day_num(day)
        for n in names:
            needed = needed_fn(day, n)
            if needed is None:
                continue
            if needed.size == 0:
                rep.add(dataset, n, day, PENDING, 0, 0, 0, 0, "", "", "nothing due yet")
                continue
            srcs = per.get((n, dn), [])
            have = np.unique(np.concatenate([a for _, a in srcs])) if srcs else empty
            miss, quiet, present = _classify(needed, have, None if strict_candles else alive_by_day.get(dn, empty),
                                             quiet_max)
            where = " | ".join(f"{w}={int(np.isin(a, needed).sum())}" for w, a in srcs if np.isin(a, needed).any())
            excused = np.empty(0, dtype="int64")
            if excuse is not None and miss.size:
                ex = excuse(day, n)
                if ex is not None and ex.size:
                    excused = miss[np.isin(miss, ex)]
                    miss = miss[~np.isin(miss, ex)]
                    if excused.size:
                        rep.excused.append({"dataset": dataset, "symbol": n, "day": str(day),
                                            "minutes": _ranges_text(excused)})
            if miss.size == 0:
                status = OK
                bits = []
                if quiet:
                    bits.append(f"{quiet} quiet minute(s)")
                if excused.size:
                    bits.append(f"{excused.size} accepted: OpenAlgo has no candle either ({_ranges_text(excused)})")
                note = "; ".join(bits)
            else:
                status = MISSING if present == 0 else PARTIAL
                note = f"{miss.size}/{needed.size} {label} missing: {_ranges_text(miss)}"
            rep.add(dataset, n, day, status, int(needed.size), present, quiet, int(miss.size),
                    _ranges_text(miss), where, note)


def _api_empty_excuse(manifest: dict):
    """Minutes the backfill asked OpenAlgo for and was told it has no candle: {(day, SYMBOL): abs minutes}."""
    norm = lambda x: "".join(ch for ch in str(x) if ch.isalnum()).upper()
    table: Dict[Tuple[str, str], set] = defaultdict(set)
    for r in manifest.get("repairs") or []:
        for m in r.get("api_empty") or []:
            table[(str(r.get("day")), norm(r.get("symbol")))].add(int(m))

    def excuse(day: date, name: str):
        mins = table.get((day.isoformat(), norm(name)))
        if not mins:
            return None
        base = _day_num(day) * 1440
        return np.array(sorted(base + m for m in mins), dtype="int64")
    return excuse


def _tick_needed(day: date, name: str, fo: set, end_am: Optional[int]):
    dn = _day_num(day)
    lo = dn * 1440 + OPEN_MIN
    hi = dn * 1440 + continuous_close_secs(day, name.upper() in fo) // 60
    if end_am is not None:
        hi = min(hi, end_am)
    return np.arange(lo, hi, dtype="int64") if hi > lo else np.empty(0, dtype="int64")


def build_report(manifest: dict, now: Optional[datetime] = None, conn=None, depth_store=None) -> _Report:
    """manifest: the loaded backfill_report.json. conn: optional pre-opened psycopg2
    connection (tests); otherwise one is opened. depth_store: the live DepthStore, only
    available when the verifier runs inside the trading process."""
    run, win = manifest["run"], manifest["windows"]
    now = now or datetime.now(tz_kolkata)
    today = date.fromisoformat(win["today"])
    names = list(run["symbols"])
    fo = {str(s).upper() for s in (run.get("fo_underlyings") or [])}
    arch = {(a["kind"], a["day"]): a for a in manifest.get("archive", [])}
    repairs = list(manifest.get("repairs") or [])
    archive_dir = run.get("archive_dir") or ""
    quiet_max = _quiet_max()

    def pq_path(day, kind):
        a = arch.get((kind, str(day)))
        if a and a.get("path"):
            return a["path"]
        d = day.strftime("%d-%m-%Y")
        return os.path.join(archive_dir, d, f"{d}_{kind}.parquet")

    db_label = run.get("db") or ""
    db = db_label.rsplit("/", 1)[-1] if db_label else _conn_params()["dbname"]
    rep = _Report(now, names, db_label)
    rep.repairs = repairs
    rep.run = run

    # ---- what is needed ----
    need = derive_needed_start(manifest)
    today_in = bool(win.get("today_in_session"))
    tier1_day = date.fromisoformat(win["tier1_day"])
    prev_td = date.fromisoformat(win["previous_trading_day"])
    candle_days = _tdays(need["start"], tier1_day - timedelta(days=1))
    tick_days = _tdays(tier1_day, today - timedelta(days=1)) + ([today] if today_in else [])
    end_ms = _run_end_ms(run, today)
    end_am = _ms_to_am(end_ms)                      # the minute containing the finish is not yet due
    daily_from = trading_day_n_back(30, from_date=today)
    daily_days = _tdays(daily_from, today - timedelta(days=1))
    if today_in:
        depth_day = today
        d_hi = min(end_am, _day_num(today) * 1440 + CLOSE_MIN)
        d_lo = max(_day_num(today) * 1440 + OPEN_MIN, d_hi - DEPTH_WINDOW_MIN)
    else:
        depth_day = prev_td
        d_hi = _day_num(prev_td) * 1440 + CLOSE_MIN
        d_lo = d_hi - DEPTH_WINDOW_MIN
    depth_needed = np.arange(d_lo, d_hi, dtype="int64") if d_hi > d_lo else np.empty(0, dtype="int64")

    rep.derivation = [
        f"timeframes      : {', '.join(need['timeframes'])}   (from the {need['source']})",
        f"MIN_CANDLES     : {need['min_candles']}",
        f"history needed  : {need['min_candles']} x {need['largest']} = {need['minutes']:g} min -> "
        f"ceil({need['minutes']:g} / {SESSION_MINUTES}) + 1 = {need['days_back']} trading day(s) back from {today}  ->  {need['start']}",
        f"quiet rule      : a symbol silent up to {quiet_max} min while other symbols tick is 'quiet'; "
        f"a minute with no tick from ANY symbol is a feed gap",
    ]
    reported_start = win.get("candle_start_day")
    if reported_start and reported_start != need["start"].isoformat():
        rep.notes.append(f"the backfill aimed for history from {reported_start}, but these timeframes need it from "
                         f"{need['start']} - the verifier checks the needed window")

    def span(days):
        return f"{days[0]} .. {days[-1]} ({len(days)} trading day(s))" if days else "none needed"
    rep.windows = {
        "candle1m": span(candle_days) + "  - every minute, 375/day (360 for F&O before 2026-12-07)",
        "quote": span(tick_days) + (f"  - every minute; today up to {_hhmm(end_am)}" if today_in else "  - every minute"),
        "depth": (f"{depth_day} {_hhmm(d_lo)}-{_hhmm(d_hi)}" if depth_needed.size else "nothing due yet") + "  - last 30 min, every minute",
        "daily": span(daily_days),
        "depth_ram": "last 30 min of depth (seeded at startup)",
    }

    own_conn = conn is None
    if own_conn:
        import psycopg2
        conn = psycopg2.connect(**_conn_params(statement_timeout_sec=120))
        conn.autocommit = True
    try:
        # ---------- candles: older days, every 1m candle ----------
        if candle_days:
            per = _collect(rep, "candle1m", "candle1m", names, candle_days, pq_path, {"pg": "candle1m_<symbol>"},
                           "ts_ms", conn, db, _am_to_ms(_day_num(candle_days[0]) * 1440), None)
            _evaluate(rep, "candle1m", names, candle_days, per,
                      lambda day, n: _tick_needed(day, n, fo, None), True, quiet_max, "candle(s)",
                      excuse=_api_empty_excuse(manifest))

        # ---------- ticks: recent days, every minute ----------
        if tick_days:
            per = _collect(rep, "quote", "quote", names, tick_days, pq_path,
                           {"backfill": "quote_<symbol>_backfill", "live": "quote_<symbol>_live"},
                           "timestamp", conn, db, _am_to_ms(_day_num(tick_days[0]) * 1440), None)
            _evaluate(rep, "quote", names, tick_days, per,
                      lambda day, n: _tick_needed(day, n, fo, end_am if day == today else None),
                      False, quiet_max, "minute(s)")

        # ---------- depth: last 30 minutes ----------
        d_since = _am_to_ms(int(depth_needed[0])) if depth_needed.size else _am_to_ms(_day_num(depth_day) * 1440)
        d_until = _am_to_ms(int(depth_needed[-1]) + 1) if depth_needed.size else None
        per = _collect(rep, "depth", "depth", names, [depth_day], pq_path,
                       {"backfill": "depth_<symbol>_backfill", "live": "depth_<symbol>_live"},
                       "ts_ms", conn, db, d_since, d_until)
        if depth_needed.size:
            _evaluate(rep, "depth", names, [depth_day], per, lambda day, n: depth_needed, False, quiet_max, "minute(s)")
        else:
            for n in names:
                rep.add("depth", n, depth_day, PENDING, 0, 0, 0, 0, "", "", "nothing due yet")

        # ---------- daily candles: 30 trading days ----------
        if daily_days:
            since = int(datetime.combine(daily_from, dtime.min, tzinfo=tz_kolkata).timestamp() * 1000)
            tabs = {n: f"daily_{_safe_symbol(n)}" for n in names}
            st, existing, errs = _db_day_stats(conn, list(tabs.values()), "timestamp", since)
            e = rep.loc("daily", "postgres", f"{db}.daily_<symbol>", expected_items=len(names))
            e["found"], e["exists"] = len(existing), bool(existing)
            if errs:
                rep.notes.append(f"daily: query failed for {len(errs)} table(s): {next(iter(errs.values()))}")
            want = {_day_num(d): d for d in daily_days}
            label = f"{daily_days[0]}..{daily_days[-1]}"
            for n in names:
                per_day = st.get(tabs[n], {})
                have = set(per_day) & set(want)
                missing = sorted(want[k] for k in set(want) - have)
                for k in have:
                    rep.touch("daily", "postgres", f"{db}.daily_<symbol>", n, want[k], per_day[k][0], per_day[k][1], per_day[k][2])
                status = MISSING if not have else (OK if not missing else PARTIAL)
                shown = ", ".join(str(d) for d in missing[:8]) + (f" (+{len(missing) - 8} more)" if len(missing) > 8 else "")
                rep.add("daily", n, label, status, len(daily_days), len(have), 0, len(missing), shown,
                        f"pg:{db}.{tabs[n]}" if have else "",
                        f"{len(missing)}/{len(daily_days)} day(s) missing: {shown}" if missing else "")

        # ---------- did everything the backfill says it wrote actually land? ----------
        _verify_claims(rep, manifest, conn)
    finally:
        if own_conn:
            try:
                conn.close()
            except Exception:
                pass

    _check_archive_files(rep, manifest)
    _attach_claims(rep)

    # ---------- depth RAM window ----------
    dr = manifest.get("depth_ram")
    if dr:
        rep.notes.append(
            f"depth RAM: the backfill seeded {dr['symbols']} symbol(s), {dr['snapshots']} snapshot(s) "
            f"({dr['window_secs'] // 60} min window)" + ("" if depth_store is not None else
            " - RAM lives inside the trading process, so it is not re-checked when the verifier runs standalone"))
    elif run.get("finished"):
        rep.notes.append("depth RAM: the backfill did not seed any depth into RAM")
    if depth_store is not None and hasattr(depth_store, "depth_history"):
        hist = dict(depth_store.depth_history)
        rep.loc("depth_ram", "ram", "RAM:DepthStore.depth_history", expected_items=len(names))
        market_on = today_in and now.date() == today and dtime(9, 20) <= now.time() < dtime(15, 30)
        for n in names:
            h = hist.get(n.upper()) or hist.get(n)
            cnt = len(h) if h else 0
            first = h[0].get("timestamp") if cnt else None
            last = h[-1].get("timestamp") if cnt else None
            if cnt:
                rep.touch("depth_ram", "ram", "RAM:DepthStore.depth_history", n, today, cnt, first, last)
            rep.add("depth_ram", n, today, OK if cnt else (MISSING if market_on else PENDING), "30 min window", cnt, 0,
                    0 if cnt or not market_on else 1, "", "ram:DepthStore.depth_history" if cnt else "",
                    "" if cnt or not market_on else "no snapshots in RAM")
        rep.locations[("depth_ram", "ram", "RAM:DepthStore.depth_history")]["exists"] = True
    if not run.get("finished"):
        rep.notes.append("the backfill did NOT finish (its report is still marked unfinished) - it crashed or is still running; "
                         "results describe a partial run")
    for n in manifest.get("notes", []):
        rep.notes.append(f"backfill: {n}")
    return rep


def _verify_claims(rep: "_Report", manifest: dict, conn) -> None:
    """For every (table, day) the backfill says it wrote, count what is stored now."""
    ret = manifest.get("retention", {}) or {}
    agg: Dict[Tuple[str, str, str, str], dict] = {}
    for w in manifest.get("writes", []):
        ds = w["dataset"]
        cut = ret.get(_RETENTION_KEY.get(ds, ""))
        if cut is not None and w["last_ms"] < cut:
            continue                                  # older than retention: pruned on purpose
        a = agg.setdefault((ds, w["symbol"], w["table"], w["day"]),
                           {"rows": 0, "first": w["first_ms"], "last": w["last_ms"], "sources": set()})
        a["rows"] = max(a["rows"], w["rows"])          # several writers may overlap: don't double count
        a["first"], a["last"] = min(a["first"], w["first_ms"]), max(a["last"], w["last_ms"])
        a["sources"].add(w["source"])
    by_ds: Dict[str, list] = defaultdict(list)
    for k in agg:
        by_ds[k[0]].append(k)
    for ds, keys in by_ds.items():
        col = _TIME_COL.get(ds)
        if col is None:
            continue
        tables = sorted({k[2] for k in keys})
        since = min(agg[k]["first"] for k in keys)
        stats, existing, errs = _db_day_stats(conn, tables, col, since)
        for k in sorted(keys):
            _, sym, tb, day = k
            a = agg[k]
            got = stats.get(tb, {}).get(_day_num(date.fromisoformat(day)))
            if tb in errs:
                verdict, stored = f"QUERY FAILED ({errs[tb]})", 0
            elif tb not in existing:
                verdict, stored = TABLE_MISSING, 0
            elif not got:
                verdict, stored = LOST, 0
            else:
                stored = got[0]
                if stored < a["rows"]:
                    verdict = SHORT
                elif got[1] > a["first"] or got[2] < a["last"]:
                    verdict = RANGE
                else:
                    verdict = VERIFIED
            rep.claims.append({"dataset": ds, "symbol": sym, "table": tb, "day": day,
                               "claimed": a["rows"], "stored": stored, "verdict": verdict,
                               "source": "+".join(sorted(a["sources"])),
                               "first": a["first"], "last": a["last"]})


def _check_archive_files(rep: "_Report", manifest: dict) -> None:
    for a in manifest.get("archive", []):
        path, row = a.get("path") or "", dict(a)
        if a.get("fetched") == "missing" or not path:
            row.update(state="NOT DOWNLOADED", ok=False, rows=None)
        elif not (os.path.isfile(path) and os.path.getsize(path) > 0):
            row.update(state="FILE MISSING ON DISK", ok=False, rows=None)
        else:
            try:
                row.update(state="present", ok=True, rows=pq.ParquetFile(path).metadata.num_rows)
            except Exception as exc:
                row.update(state=f"UNREADABLE ({exc})", ok=False, rows=None)
        if a.get("covered") and not row["ok"]:
            row["state"] += " - backfill SKIPPED Postgres for this day, so the data is lost"
        elif not a.get("covered") and row["ok"] is False:
            row["ok"] = None                      # not needed: Postgres supplied that day instead
        rep.archive_rows.append(row)


def _attach_claims(rep: "_Report") -> None:
    """Give every non-OK row a 'backfill wrote X -> found Y' diagnosis."""
    idx: Dict[Tuple[str, str, str], list] = defaultdict(list)
    for c in rep.claims:
        idx[(c["dataset"], c["symbol"], c["day"])].append(c)
        idx[(c["dataset"], c["symbol"], "*")].append(c)
    for r in rep.rows:
        if r["status"] not in (PARTIAL, MISSING):
            r["claim"] = ""
            continue
        cs = idx.get((r["dataset"], r["symbol"], r["day"])) or (
            idx.get((r["dataset"], r["symbol"], "*")) if r["dataset"] == "daily" else None)
        if not cs:
            r["claim"] = "backfill did not write anything for this"
        else:
            claimed, stored = sum(c["claimed"] for c in cs), sum(c["stored"] for c in cs)
            bad = sorted({c["verdict"] for c in cs if c["verdict"] != VERIFIED})
            r["claim"] = f"backfill wrote {claimed:,} rows -> found {stored:,}" + (f" ({', '.join(bad)})" if bad else "")


# -----------------------------------------------------------------------------
# result and rendering
# -----------------------------------------------------------------------------
def problems(rep: _Report) -> List[str]:
    out = []
    bad = [r for r in rep.rows if r["status"] in (PARTIAL, MISSING)]
    if bad:
        out.append(f"{len(bad)} symbol-day(s) with missing data")
    badc = [c for c in rep.claims if c["verdict"] != VERIFIED]
    if badc:
        out.append(f"{len(badc)} backfill write(s) not (fully) stored")
    bada = [a for a in rep.archive_rows if a["ok"] is False]
    if bada:
        out.append(f"{len(bada)} Parquet file(s) missing/unreadable")
    if not rep.run.get("finished"):
        out.append("backfill did not finish")
    return out


def exit_code(rep: _Report) -> int:
    return 1 if problems(rep) else 0


def _table(headers, rows):
    rows = [[str(c) for c in r] for r in rows]
    w = [max(len(h), *(len(r[i]) for r in rows)) if rows else len(h) for i, h in enumerate(headers)]
    line = lambda r: "  ".join(c.ljust(w[i]) for i, c in enumerate(r)).rstrip()
    return "\n".join([line(headers), line(["-" * x for x in w])] + [line(r) for r in rows])


def _summarise(rep: _Report):
    """{dataset: {day: {status: count}}}"""
    out = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))
    for r in rep.rows:
        out[r["dataset"]][r["day"]][r["status"]] += 1
    return out


def _claim_summary(rep: _Report):
    out = defaultdict(lambda: defaultdict(int))
    for c in rep.claims:
        o = out[c["dataset"]]
        o["tables-days"] += 1
        o[c["verdict"] if c["verdict"] in (VERIFIED, SHORT, LOST, TABLE_MISSING, RANGE) else "FAILED"] += 1
        o["claimed"] += c["claimed"]
        o["stored"] += c["stored"]
    return out


def render_text(rep: _Report) -> str:
    tot = defaultdict(int)
    for r in rep.rows:
        tot[r["status"]] += 1
    probs = problems(rep)
    run = rep.run
    L = []
    L.append("X9 DATA VERIFIER REPORT")
    L.append(f"RESULT         : {'FAIL - ' + '; '.join(probs) if probs else 'PASS - every needed minute is present'}")
    L.append(f"verified at    : {rep.now.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    L.append(f"backfill report: {rep.manifest_path}")
    L.append(f"backfill run   : {run.get('started', '?')} -> {run.get('finished') or 'NOT FINISHED'}   mode: {run.get('mode', '?')}")
    L.append(f"symbols        : {len(rep.symbols)}")
    L.append(f"local db       : postgresql://{rep.db_label}")
    L.append("symbol-days    : " + ("  ".join(f"{k}={tot[k]}" for k in (OK, PARTIAL, MISSING, PENDING) if tot[k]) or "-"))
    nbad = sum(1 for c in rep.claims if c["verdict"] != VERIFIED)
    L.append(f"backfill writes: {len(rep.claims)} table-day(s) recorded, {len(rep.claims) - nbad} verified" + (f", {nbad} NOT" if nbad else ""))
    L.append("")
    L.append("1. WHAT WAS NEEDED")
    L.append("")
    L.extend("  " + x for x in rep.derivation)
    L.append("")
    L.append(_table(["dataset", "window checked"], [[d, rep.windows.get(d, "")] for d in DATASETS if d in rep.windows]))
    L.append("")
    L.append("2. WHERE EACH DATA LIVES (minutes of data found; rows for daily)")
    L.append("")
    items = []
    for dset in DATASETS:
        for (d, store, where), e in sorted(rep.locations.items(), key=lambda kv: kv[0][2]):
            if d != dset:
                continue
            if store == "parquet":
                state = "present" if e["exists"] else "NOT FOUND"
                cov = f"{len(e['symbols'])} symbols" if e["exists"] else "-"
            elif store == "postgres":
                state = f"{e['found']}/{e['expected']} tables" if e["expected"] is not None else "-"
                cov = f"{len(e['symbols'])} symbols"
            else:
                state, cov = "in memory", f"{len(e['symbols'])} symbols"
            span = f"{_fmt_ms(e['first'])} -> {_fmt_ms(e['last'])}" if e["first"] is not None else ""
            items.append([d, store, where, state, cov, f"{e['amount']:,}", span])
    L.append(_table(["dataset", "store", "location", "state", "coverage", "found", "first -> last (IST)"], items))
    L.append("")
    L.append("3. RESULT PER DATASET AND DAY")
    L.append("")
    summ = _summarise(rep)
    srows = []
    for d in DATASETS:
        for day in sorted(summ.get(d, {})):
            c = summ[d][day]
            srows.append([d, day, f"{c.get(OK, 0)}/{sum(c.values())}", c.get(PARTIAL, 0), c.get(MISSING, 0), c.get(PENDING, 0)])
    L.append(_table(["dataset", "day", "OK", "PARTIAL", "MISSING", "PENDING"], srows))
    L.append("")
    L.append("4. QUIET MINUTES (a symbol had no tick but the feed was alive - allowed, listed for transparency)")
    L.append("")
    qrows = []
    for d in ("quote", "depth"):
        rs = [r for r in rep.rows if r["dataset"] == d and r["quiet"]]
        if rs:
            top = sorted(rs, key=lambda r: -r["quiet"])[:5]
            qrows.append([d, sum(r["quiet"] for r in rs), len({r["symbol"] for r in rs}),
                          ", ".join(f"{r['symbol']}({r['quiet']})" for r in top)])
    L.append(_table(["dataset", "quiet minutes", "symbols", "most quiet"], qrows) if qrows else "none.")
    L.append("")
    L.append("5. DID THE BACKFILL'S WRITES LAND? (what it recorded writing vs what is stored now)")
    L.append("")
    cs = _claim_summary(rep)
    crow = []
    for d in CLAIM_DATASETS:
        if d in cs:
            o = cs[d]
            crow.append([d, o["tables-days"], o[VERIFIED], o[SHORT], o[LOST], o[TABLE_MISSING], o[RANGE] + o["FAILED"],
                         f"{o['claimed']:,}", f"{o['stored']:,}"])
    L.append(_table(["dataset", "table-days", "VERIFIED", "SHORT", "LOST", "NO TABLE", "OTHER", "rows claimed", "rows stored"], crow)
             if crow else "the backfill recorded no database writes.")
    L.append("")
    L.append("   Parquet files the backfill downloaded / checked:")
    L.append("")
    arows = [[a["kind"], a["day"], a.get("fetched", "-"), a.get("verify", "-"),
              ("yes - Postgres skipped" if a.get("covered") else "no - Postgres supplied"),
              f"{a['rows']:,}" if a.get("rows") is not None else "-", a["state"], a.get("path") or "-"]
             for a in rep.archive_rows]
    L.append(_table(["kind", "day", "fetched", "verify", "trusted", "rows", "on disk", "path"], arows)
             if arows else "   none recorded (the backfill report has no archive entries).")
    L.append("")
    L.append("   OpenAlgo candle repairs (minutes the backfill fetched from the history API):")
    L.append("")
    if rep.repairs:
        fetched = sum(len(r.get("fetched") or []) for r in rep.repairs)
        empty = sum(len(r.get("api_empty") or []) for r in rep.repairs)
        unres = sum(len(r.get("unresolved") or []) for r in rep.repairs)
        L.append(f"   {len(rep.repairs)} symbol-day(s) asked; {fetched} candle(s) fetched; "
                 f"{empty} minute(s) OpenAlgo has none for (accepted); {unres} minute(s) unresolved")
        L.append("")
        rrows = []
        for r in rep.repairs[:60]:
            def hm(ms):
                ms = ms or []
                return ", ".join(f"{m // 60:02d}:{m % 60:02d}" for m in ms[:4]) + (f" (+{len(ms) - 4})" if len(ms) > 4 else "") if ms else "-"
            rrows.append([r.get("target", "?"), r.get("day", "?"), r.get("symbol", "?"), hm(r.get("fetched")),
                          hm(r.get("api_empty")), hm(r.get("unresolved")), r.get("attempts", 0),
                          "yes" if r.get("rewritten") else "-", r.get("error") or r.get("note") or ""])
        L.append(_table(["target", "day", "symbol", "fetched", "API has none", "unresolved", "tries", "file rewritten", "note"], rrows))
        if len(rep.repairs) > 60:
            L.append(f"   ... {len(rep.repairs) - 60} more in the backfill report")
    else:
        L.append("   none (no candle needed repair, or the backfill report has no repair entries).")
    L.append("")
    L.append("6. PROBLEMS (everything that is not OK: what is missing, what the backfill did, where it was looked for)")
    L.append("")
    bad = [r for r in rep.rows if r["status"] in (PARTIAL, MISSING)]
    badc = [c for c in rep.claims if c["verdict"] != VERIFIED]
    bada = [a for a in rep.archive_rows if a["ok"] is False]
    if not (bad or badc or bada) and run.get("finished"):
        L.append("none.")
    groups = defaultdict(list)
    for r in bad:
        groups[(r["dataset"], r["day"], r["status"])].append(r)
    for (d, day, status), rs in sorted(groups.items()):
        L.append(f"{d}  {day}  {status}  ({len(rs)} symbol(s))")
        for r in rs:
            L.append(f"    {r['symbol']:<14} {r['note'] or '-'}")
            L.append(f"    {'':<14} backfill: {r['claim']}")
            L.append(f"    {'':<14} found in: {r['locations'] if r['locations'] != '-' else 'nothing for the needed range'}")
    if badc:
        L.append("")
        L.append("writes the backfill recorded that are not (fully) stored:")
        for c in badc:
            L.append(f"    {c['dataset']:<16} {c['symbol']:<14} {c['day']}  {c['verdict']:<13} wrote {c['claimed']:,} -> "
                     f"found {c['stored']:,}   [{c['table']}, via {c['source']}]")
    if bada:
        L.append("")
        L.append("Parquet files:")
        for a in bada:
            L.append(f"    {a['kind']:<9} {a['day']}  {a['state']}   {a.get('path') or '-'}")
    if rep.notes:
        L.append("")
        L.append("7. NOTES")
        L.append("")
        L.extend(f"  - {n}" for n in rep.notes)
    L.append("")
    return "\n".join(L)


def write_report(rep: _Report, out_dir: str) -> str:
    """Writes data_verifier_<time>.txt (+ a data_verifier_latest.txt copy). Returns the path."""
    os.makedirs(out_dir, exist_ok=True)
    stamp = rep.now.strftime("%Y%m%d_%H%M%S")
    txt = os.path.join(out_dir, f"data_verifier_{stamp}.txt")
    with open(txt, "w", encoding="utf-8") as f:
        f.write(render_text(rep))
    shutil.copyfile(txt, os.path.join(out_dir, "data_verifier_latest.txt"))
    try:
        keep = max(1, int(os.getenv("DATA_VERIFIER_KEEP", "30")))
        for p in sorted(glob.glob(os.path.join(out_dir, "data_verifier_2*.txt")))[:-keep]:
            os.remove(p)
    except Exception:
        pass
    return txt


def _default_out_dir() -> str:
    root = os.path.dirname(os.path.abspath(__file__))          # data_verifier.py sits in the repo root
    return os.getenv("DATA_VERIFIER_DIR") or os.path.join(root, "reports")


def run_data_verifier(manifest_path: Optional[str] = None, out_dir: Optional[str] = None,
                      now: Optional[datetime] = None, tick_writer=None, depth_store=None):
    """Read the backfill report, verify, write the text report, print a console summary.
    Returns (txt_path, exit_code): 0 PASS, 1 FAIL, 2 could not run (txt_path None). Never raises."""
    try:
        path = manifest_path or default_manifest_path()
        manifest = load_manifest(path)
        if tick_writer is not None:                       # make sure queued backfill writes have landed
            try:
                tick_writer.flush_and_wait()
            except Exception as exc:
                print(f"[VERIFIER][WARN] could not flush the tick writer first: {exc}", flush=True)
        rep = build_report(manifest, now=now, depth_store=depth_store)
        rep.manifest_path = path
        txt = write_report(rep, out_dir or _default_out_dir())
        summ = _summarise(rep)
        for d in DATASETS:
            if d not in summ:
                continue
            c = defaultdict(int)
            for day in summ[d].values():
                for k, v in day.items():
                    c[k] += v
            extra = "".join(f", {c[k]} {k}" for k in (PARTIAL, MISSING, PENDING) if c[k])
            print(f"[VERIFIER] {d:<10} {c[OK]}/{sum(c.values())} OK{extra}", flush=True)
        nbad = sum(1 for c in rep.claims if c["verdict"] != VERIFIED)
        print(f"[VERIFIER] backfill writes: {len(rep.claims) - nbad}/{len(rep.claims)} verified in the database", flush=True)
        probs = problems(rep)
        print(f"[VERIFIER] RESULT: {'FAIL - ' + '; '.join(probs) if probs else 'PASS'}", flush=True)
        print(f"[VERIFIER] report written: {txt}", flush=True)
        return txt, (1 if probs else 0)
    except Exception as exc:
        print(f"[VERIFIER][WARN] data verifier could not run: {exc}", flush=True)
        if not isinstance(exc, (FileNotFoundError, ValueError)):
            traceback.print_exc()
        return None, 2


def start_data_verifier_thread(manifest_path: Optional[str] = None, tick_writer=None, depth_store=None):
    """Fire-and-forget: run the check on a daemon thread so startup / live data never wait on it."""
    if os.getenv("DATA_VERIFIER", "1").strip().lower() in ("0", "false", "no", "off", ""):
        return None
    t = threading.Thread(target=run_data_verifier, kwargs=dict(manifest_path=manifest_path, tick_writer=tick_writer,
                                                               depth_store=depth_store),
                         name="data-verifier", daemon=True)
    t.start()
    return t


if __name__ == "__main__":
    try:
        from dotenv import load_dotenv
        load_dotenv()
    except Exception:
        pass
    _, code = run_data_verifier(sys.argv[1] if len(sys.argv) > 1 else None)
    sys.exit(code)
