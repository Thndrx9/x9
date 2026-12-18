"""
archive_sync.py — bulk-load a COMPLETED trading day's ticks from the
upstream server's Parquet archive instead of querying its Postgres.

Upstream (x9_data_fetcher) publishes two combined files per day, all
symbols in each, with a `symbol` column:

    <ARCHIVE_BASE_PATH>/<DD-MM-YYYY>/<DD-MM-YYYY>_quote.parquet
    <ARCHIVE_BASE_PATH>/<DD-MM-YYYY>/<DD-MM-YYYY>_depth.parquet

Both come down in ONE rsync call (one SSH session). rsync's own
size/mtime quick-check makes a repeat call a near no-op, and it writes
to a temp file and renames on completion, so a half-transferred file is
never visible under its final name.

Only completed days belong here. Today's data (live session, mid-session
auto-heal, gap fills) stays on Postgres — a Parquet snapshot is only
valid once the day is over.

The readers below return per-symbol DataFrames already shaped like what
BackfillManager._fetch_ticks_batch()/_fetch_depth_batch() hand to
tick_writer.enqueue_backfill_rows(), so everything downstream (local
mirror DB, gap detection, candle building) is untouched.

Quote archive rows come in three record_types — "trade", "full",
"daily_close". Every "full" row carries every column the local schema
needs (ltp, ltt, volume, oi, circuits) with no nulls, exactly one per
broker packet; "trade" rows are the same packet's other half and
"daily_close" is an end-of-day summary, not a tick. Only "full" is read.

Environment (all optional except a reachable host):
    ARCHIVE_SYNC_ENABLED   default "1"   — "0" disables this whole path
    ARCHIVE_SSH_HOST       default $PG_HOST (same box as the main db)
    ARCHIVE_SSH_USER       default "ubuntu"
    ARCHIVE_SSH_PORT       default "22"
    ARCHIVE_SSH_KEY        default unset — path to a private key; unset
                           means ssh's normal keys/agent are used
    ARCHIVE_BASE_PATH      default "/home/ubuntu/x9_data_fetcher/archive"
    ARCHIVE_LOCAL_DIR      default "<project root>/archive_cache"
    ARCHIVE_RSYNC_TIMEOUT  default "120" (seconds of I/O inactivity)
"""

import os
import shutil
import subprocess
import sys
import threading
import time
from datetime import date, datetime, timedelta, time as dtime
from typing import Dict, Iterable, List, Optional

import pandas as pd
import pyarrow.parquet as pq

from candles.gap_detector import is_market_hours_weekday_vectorized
from engine.fo_symbols import get_fo_underlyings
from engine.market_time import tz_kolkata, is_trading_day
from storage.tick_writer import DEPTH_LEVEL_COLUMNS, QUOTE_EXTRA_COLUMNS, _safe_symbol

KINDS = ("quote", "depth", "candle1m")

# candle1m file: one row per symbol per minute. Same layout as the upstream
# candle1m_<symbol> tables (ts_ms, open, high, low, close, volume) plus a
# `symbol` column. The timestamp column may be called ts_ms / timestamp / ts.
_CANDLE_TS_NAMES = ("ts_ms", "timestamp", "ts")
_CANDLE_VALUE_COLUMNS = ["open", "high", "low", "close", "volume"]

# Columns actually read from each file — everything else in the archive
# (open/high/low/close daily snapshots, trade-only fields, ...) is never
# used downstream, so it is never even decoded.
_QUOTE_READ_COLUMNS = ["symbol", "record_type", "timestamp", "ltp"] + [
    c for c in QUOTE_EXTRA_COLUMNS
]


def _depth_source_columns() -> Dict[str, str]:
    """{archive column -> local column}. The archive numbers levels 1..5
    and puts the level last (buy_price_1); the local schema numbers them
    0..4 with the level in the middle (buy0_price). Level 1 is the best
    price on both sides (verified against real data: bids descend and
    asks ascend from level 1), so it maps to level 0."""
    out = {}
    for side in ("buy", "sell"):
        for lvl in range(5):
            for field in ("price", "qty", "orders"):
                out[f"{side}_{field}_{lvl + 1}"] = f"{side}{lvl}_{field}"
    return out


_DEPTH_COLUMN_MAP = _depth_source_columns()
assert set(_DEPTH_COLUMN_MAP.values()) == set(DEPTH_LEVEL_COLUMNS), (
    "archive depth column mapping no longer matches tick_writer.DEPTH_LEVEL_COLUMNS"
)


def _int_if_clean(s: pd.Series) -> pd.Series:
    """Whole-number column -> int64 when nothing is missing, otherwise
    float64 with NaN (same dtypes the Postgres fetch path produces, and
    what the writers' own NULL-safe cleaning already expects)."""
    s = pd.to_numeric(s, errors="coerce")
    if s.isna().any():
        return s.astype("float64")
    return s.round().astype("int64")


class ArchiveSync:
    def __init__(self):
        self.enabled = os.getenv("ARCHIVE_SYNC_ENABLED", "1").strip() not in ("0", "false", "False", "")
        raw_host = (os.getenv("ARCHIVE_SSH_HOST") or os.getenv("PG_HOST") or "").strip().strip("'\"")
        raw_port = os.getenv("ARCHIVE_SSH_PORT", "").strip()
        # PG_HOST is written for psycopg2, which sometimes gets it as
        # "host:port" (psycopg2 itself only uses the host part), or with a
        # "postgresql://"/"ssh://" scheme, a trailing "/", or odd internal
        # whitespace from a copy-paste. ssh/rsync want a bare hostname and
        # the port separately, so all of that is stripped here rather than
        # passed through — any of it left in is what actually produces
        # rsync's "hostname contains invalid characters". An explicit
        # ARCHIVE_SSH_PORT always wins over a port found this way.
        for scheme in ("ssh://", "rsync://", "postgresql://", "postgres://"):
            if raw_host.lower().startswith(scheme):
                raw_host = raw_host[len(scheme):]
        raw_host = raw_host.split("/", 1)[0]          # drop any trailing /path
        raw_host = "".join(raw_host.split())           # drop internal whitespace
        if "@" in raw_host:                            # tolerate a user@ already in the value
            raw_host = raw_host.rsplit("@", 1)[1]
        if ":" in raw_host:
            raw_host, _, sniffed_port = raw_host.partition(":")
            raw_port = raw_port or sniffed_port
        self.host = raw_host
        self.user = os.getenv("ARCHIVE_SSH_USER", "ubuntu")
        self.port = raw_port or "22"
        self.key = os.getenv("ARCHIVE_SSH_KEY") or ""
        self.base = os.getenv("ARCHIVE_BASE_PATH", "/home/ubuntu/x9_data_fetcher/archive").rstrip("/")
        self.local_dir = os.getenv(
            "ARCHIVE_LOCAL_DIR",
            os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "archive_cache"),   # project root
        )
        self.timeout = os.getenv("ARCHIVE_RSYNC_TIMEOUT", "120")
        if not self.host:
            self.enabled = False   # nothing to connect to
        self._symbol_maps: Dict[str, Dict[str, str]] = {}

    # ── paths ──────────────────────────────────────────────────────────
    @staticmethod
    def _d(day: date) -> str:
        return day.strftime("%d-%m-%Y")

    def remote_path(self, day: date, kind: str) -> str:
        d = self._d(day)
        return f"{self.base}/{d}/{d}_{kind}.parquet"

    def local_path(self, day: date, kind: str) -> str:
        d = self._d(day)
        return os.path.join(self.local_dir, d, f"{d}_{kind}.parquet")

    # ── download ───────────────────────────────────────────────────────
    def ensure_files(self, day: date, kinds: Iterable[str]) -> Dict[str, Optional[str]]:
        """ONE rsync call for every requested file of `day`. Returns
        {kind: local_path or None}. A file that could not be fetched but
        already exists locally from an earlier successful call is still
        returned (with a warning) — the network being down is no reason
        to ignore a good cached copy. Never raises."""
        kinds = [k for k in kinds if k in KINDS]
        result = {k: None for k in kinds}
        if not kinds or not self.enabled:
            return result

        dest_dir = os.path.join(self.local_dir, self._d(day))
        os.makedirs(dest_dir, exist_ok=True)

        ssh = ["ssh", "-p", str(self.port), "-o", "BatchMode=yes",
               "-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=15"]
        if self.key:
            ssh += ["-i", self.key]

        target = f"{self.user}@{self.host}"
        # Second and later sources use rsync's ":path" shorthand (same
        # host as the first) — accepted by every rsync version.
        sources = []
        for i, k in enumerate(kinds):
            rp = self.remote_path(day, k)
            sources.append(f"{target}:{rp}" if i == 0 else f":{rp}")

        cmd = ["rsync", "-a", "-i", "--partial", f"--timeout={self.timeout}",
               "-e", " ".join(ssh), *sources, dest_dir + "/"]
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=int(self.timeout) * 5)
            rc, err = proc.returncode, (proc.stderr or "").strip()
            # -i lines starting ">f" = file really transferred; none = rsync's
            # size/mtime check found the local copy identical (no download).
            sent = {ln.split(None, 1)[1].strip() for ln in (proc.stdout or "").splitlines()
                    if ln.startswith(">f") and len(ln.split(None, 1)) == 2}
            self.last_transferred = {k for k in kinds
                                     if os.path.basename(self.remote_path(day, k)) in sent}
        except FileNotFoundError:
            rc, err = -1, "rsync is not installed on this machine"
        except subprocess.TimeoutExpired:
            rc, err = -2, "rsync did not finish in time"
        except Exception as exc:
            rc, err = -3, str(exc)

        for k in kinds:
            p = self.local_path(day, k)
            if os.path.isfile(p) and os.path.getsize(p) > 0:
                result[k] = p
        if rc != 0:
            missing = [k for k in kinds if result[k] is None]
            have = [k for k in kinds if result[k] is not None]
            print(
                f"[ARCHIVE][WARN] rsync for {self._d(day)} exited {rc}"
                + (f": {err.splitlines()[0]}" if err else "")
                + f" | target={self.user}@{self.host}:{self.port}"
                + (f" | not available: {', '.join(missing)}" if missing else "")
                + (f" | using earlier local copy of: {', '.join(have)}" if have else ""),
                flush=True,
            )
        return result

    def discard_local(self, day: date, kind: str):
        """Drop a local copy that turned out unreadable so the next run
        downloads a fresh one."""
        try:
            os.remove(self.local_path(day, kind))
        except OSError:
            pass
        self._symbol_maps.pop(self.local_path(day, kind), None)

    # ── reading ────────────────────────────────────────────────────────
    def _symbol_map(self, path: str) -> Dict[str, str]:
        """{lookup key -> symbol exactly as stored in the file}. Two kinds
        of key per file symbol: its UPPERCASE form (exact, case-insensitive
        match) and its _safe_symbol() form (lowercase, special characters
        dropped). The second exists because every table in this codebase is
        named with _safe_symbol() — "M&M" lives in quote_mm_* — and the
        archive spells such names the same stripped way ("MM"), so matching
        the app's "M&M" against the archive's "MM" needs the same rule on
        both sides. The two key forms can't collide (upper vs lower case);
        if two file symbols ever strip to the same key, the first one wins."""
        m = self._symbol_maps.get(path)
        if m is None:
            col = pq.read_table(path, columns=["symbol"]).column("symbol")
            m = {}
            for s in col.unique().to_pylist():
                if s is None:
                    continue
                s = str(s)
                m.setdefault(s.upper(), s)
                m.setdefault(_safe_symbol(s), s)
            self._symbol_maps[path] = m
        return m

    @staticmethod
    def _resolve(smap: Dict[str, str], name) -> Optional[str]:
        """The file's spelling of `name` (app-side), or None."""
        return smap.get(str(name).upper()) or smap.get(_safe_symbol(name))

    def unmatched(self, path: str, names: Iterable[str]) -> List[str]:
        """App-side names that have no symbol in this archive file at all."""
        smap = self._symbol_map(path)
        return [n for n in names if self._resolve(smap, n) is None]

    def read_chunk(self, kind: str, path: str, names: List[str]) -> Dict[str, pd.DataFrame]:
        """Per-symbol DataFrames for `names` (app-side spelling), shaped
        for tick_writer.enqueue_backfill_rows() but WITHOUT the symbol
        column, ordered by timestamp. Symbols the file doesn't contain
        are simply absent from the result. Reads only the needed columns
        and only these symbols' rows, so memory is bounded by one chunk."""
        smap = self._symbol_map(path)
        file_to_app = {}
        for n in names:
            actual = self._resolve(smap, n)
            if actual is not None:
                file_to_app[actual] = n
        if not file_to_app:
            return {}

        filters = [("symbol", "in", list(file_to_app))]
        if kind == "quote":
            filters.append(("record_type", "==", "full"))
            cols = _QUOTE_READ_COLUMNS
        else:
            cols = ["symbol", "timestamp", "ltp"] + list(_DEPTH_COLUMN_MAP)

        df = pq.read_table(path, columns=cols, filters=filters).to_pandas()
        if df.empty:
            return {}
        if kind == "quote":
            df = df[df["ltp"].notna() & df["timestamp"].notna()]
            df = self._shape_quote(df)
        else:
            df = df[df["timestamp"].notna()]
            df = self._shape_depth(df)

        out = {}
        for file_sym, g in df.groupby("symbol", sort=False):
            g = g.drop(columns=["symbol"]).sort_values("timestamp", kind="stable").reset_index(drop=True)
            out[file_to_app[file_sym]] = g
        return out

    def read_candle1m(self, path: str, names: List[str]) -> Dict[str, pd.DataFrame]:
        """{app-side symbol -> DataFrame[timestamp, open, high, low, close,
        volume]} for `names`, from a <date>_candle1m.parquet file, ordered by
        timestamp (ms). The whole file is small (symbols x ~375 minutes), so
        it is read in one go. Symbols the file doesn't contain are absent.
        Returns {} (and prints one warning) if the file lacks the expected
        columns — callers then fall back to Postgres."""
        schema_names = set(pq.read_schema(path).names)
        ts_col = next((c for c in _CANDLE_TS_NAMES if c in schema_names), None)
        missing = [c for c in ["symbol"] + _CANDLE_VALUE_COLUMNS if c not in schema_names]
        if ts_col is None or missing:
            print(
                f"[ARCHIVE][WARN] {os.path.basename(path)}: unexpected columns "
                f"{sorted(schema_names)} (need symbol, a timestamp column "
                f"{_CANDLE_TS_NAMES}, {_CANDLE_VALUE_COLUMNS}) — ignoring this file",
                flush=True,
            )
            return {}

        smap = self._symbol_map(path)
        file_to_app = {}
        for n in names:
            actual = self._resolve(smap, n)
            if actual is not None:
                file_to_app[actual] = n
        if not file_to_app:
            return {}

        cols = ["symbol", ts_col] + _CANDLE_VALUE_COLUMNS
        df = pq.read_table(path, columns=cols, filters=[("symbol", "in", list(file_to_app))]).to_pandas()
        df = df[df[ts_col].notna()]
        if df.empty:
            return {}
        if pd.api.types.is_datetime64_any_dtype(df[ts_col]):
            ts = df[ts_col].astype("int64") // 1_000_000        # ns -> epoch ms
        else:
            ts = df[ts_col].astype("int64")
        df = df.assign(timestamp=ts)

        out = {}
        for file_sym, g in df.groupby("symbol", sort=False):
            g = (g[["timestamp"] + _CANDLE_VALUE_COLUMNS]
                 .sort_values("timestamp", kind="stable")
                 .drop_duplicates("timestamp", keep="last")
                 .reset_index(drop=True))
            out[file_to_app[file_sym]] = g
        return out

    @staticmethod
    def _shape_quote(df: pd.DataFrame) -> pd.DataFrame:
        out = pd.DataFrame({
            "symbol":    df["symbol"].to_numpy(),
            "timestamp": df["timestamp"].astype("int64").to_numpy(),
            "ltp":       df["ltp"].astype("float64").to_numpy(),
            # last_quantity is gone upstream; qty is kept only as a
            # constant so consumers that expect the key keep working.
            "qty":       0,
        })
        for c in QUOTE_EXTRA_COLUMNS:
            if c not in df.columns:
                out[c] = None
            elif c in ("upper_circuit", "lower_circuit"):
                out[c] = df[c].astype("float64").to_numpy()
            else:
                out[c] = _int_if_clean(df[c]).to_numpy()
        return out

    @staticmethod
    def _shape_depth(df: pd.DataFrame) -> pd.DataFrame:
        out = pd.DataFrame({
            "symbol":    df["symbol"].to_numpy(),
            "timestamp": df["timestamp"].astype("int64").to_numpy(),
            "ltp":       df["ltp"].astype("float64").to_numpy(),
        })
        for src, dst in _DEPTH_COLUMN_MAP.items():
            out[dst] = df[src].to_numpy() if src in df.columns else None
        # local column order, exactly as _fetch_depth_batch produces it
        return out[["symbol", "timestamp", "ltp"] + list(DEPTH_LEVEL_COLUMNS)]


class ArchiveLoaderMixin:
    """
    Everything BackfillManager does with the Parquet archive, in one place:
    planning what the local cache still needs, downloading the day files
    (via ArchiveSync above), verifying them (parquet_verify.py), patching
    gap seconds from Postgres, and the background loader thread that feeds
    the local tick writer.

    BackfillManager inherits this and only calls it. Method bodies use
    `self.` exactly as they did when they lived in backfill_manager.py, so
    the host class must provide:

        attributes : _archive (ArchiveSync), tick_writer, tick_gaps,
                     gap_threshold_secs, conn, api_key
        methods    : _tier1_boundary_start, _compute_depth_lookback_start,
                     _compute_lookback_start, _day_bounds_ms, _progress,
                     _load_existing_tables, _existing_tables_or_empty,
                     _fetch_ticks_batch, _fetch_depth_batch

    State it creates on the host: _archive_bg, _archive_verified,
    _archive_gaps.
    """

    # ─────────────────────────────────────────────
    # Parquet archive preload (completed days only)
    #
    # The main db is still the source of truth for TODAY (live session,
    # mid-session auto-heal, mid-market start) and for gap resolution.
    # But a day that has already ended doesn't need a row-by-row Postgres
    # pull at all: upstream publishes it as two combined Parquet files
    # (quote + depth, every symbol), which come down in one rsync call
    # and are ~26x faster to turn into a DataFrame than a psycopg2 fetch
    # (see archive_sync.py). This step drops those rows into the local
    # cache through the same enqueue_backfill_rows() the Postgres fetch
    # uses, so the normal scan/top-up that runs right after simply finds
    # the completed day already covered and only pulls what's left
    # (today) from the main db.
    #
    # Duplicate safety: the local writer has no dedup-on-timestamp, so
    # each symbol is loaded for EXACTLY the range the normal path would
    # have fetched from the main db for it — [fetch_start_ms,
    # fetch_end_ms or end of day] as reported by scan_local_cache() —
    # never blindly re-inserting rows that are already cached.
    #
    # A completed day is considered "already covered" for a symbol once
    # its local cache reaches _ARCHIVE_COVERED_UNTIL. A symbol that
    # stops printing earlier than that just triggers a (harmless,
    # zero-row) archive read; the tail is left to the main-db top-up.
    #
    # Any failure here (host unreachable, file missing/corrupt, rsync
    # absent) is logged and swallowed — the main-db path covers it.
    # ─────────────────────────────────────────────
    _ARCHIVE_COVERED_UNTIL = dtime(15, 0)

    def _archive_needs(self, kind, symbols, window_start, day, chunk_size):
        """{symbol: (from_ms, to_ms)} still missing from the local cache
        for `day`, per scan_local_cache(). Empty = nothing to load."""
        start_ms   = int(window_start.timestamp() * 1000)
        covered_ms = int(datetime.combine(day, self._ARCHIVE_COVERED_UNTIL).replace(tzinfo=tz_kolkata).timestamp() * 1000)
        day_end_ms = self._day_bounds_ms(day)[1]

        conn = self.tick_writer.open_read_connection()
        try:
            gap_map = self.tick_gaps.scan_local_cache(
                symbols, self.tick_writer, start_ms, covered_ms,
                self.gap_threshold_secs, [], chunk_size=chunk_size, conn=conn, kind=kind,
            )
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception as exc:
                    print(f"[BACKFILL][WARN] closing archive cache-check connection failed: {exc}", flush=True)

        need = {}
        for symbol, e in gap_map.items():
            if e["fetch_start_ms"] is None:
                continue
            need[symbol] = (e["fetch_start_ms"], e.get("fetch_end_ms") or day_end_ms)
        return need

    def _load_archive_kind(self, kind, path, need, chunk_size, background: bool = False):
        """Read `need`'s symbols out of the archive file in chunks and
        enqueue them to the local writer. Returns (symbols_loaded, rows).

        background=True: running on the archive loader thread alongside
        the main-db fetch, so the in-place "\\r" progress bar is NOT
        used (two writers fighting over one terminal line garble it) —
        a plain line is printed at each 25% instead."""
        names = list(need)
        loaded, rows_total = 0, 0
        next_mark = 25

        # Say which symbols the archive file doesn't contain at all, rather
        # than leaving a bare "195/199" to puzzle over. They are not lost —
        # the normal main-db path below picks them up.
        missing = self._archive.unmatched(path, names)
        if missing:
            shown = ", ".join(missing[:10])
            more = f" (+{len(missing) - 10} more)" if len(missing) > 10 else ""
            print(
                f"[BACKFILL][ARCHIVE][WARN] {kind}: {len(missing)} symbol(s) not found "
                f"in the archive file, previous day falls back to history 1m candles: {shown}{more}",
                flush=True,
            )

        for i in range(0, len(names), chunk_size):
            chunk = names[i:i + chunk_size]
            frames = self._archive.read_chunk(kind, path, chunk)
            for symbol, g in frames.items():
                lo, hi = need[symbol]
                g = g[(g["timestamp"] >= lo) & (g["timestamp"] <= hi)]
                if g.empty:
                    continue
                g = g.copy()
                g["ist_ts"] = pd.to_datetime(g["timestamp"], unit="ms", utc=True).dt.tz_convert(tz_kolkata)
                # Same market-hours/weekday filter the main-db fetch applies.
                g = g[is_market_hours_weekday_vectorized(g["ist_ts"])]
                if g.empty:
                    continue
                if kind == "depth":
                    g = g.drop(columns=["ist_ts"])   # depth path never carried it
                self.tick_writer.enqueue_backfill_rows(symbol, g.reset_index(drop=True), kind=kind)
                _rep = getattr(self, "report", None)
                if _rep is not None:
                    _rep.frame(kind, symbol, f"{kind}_{_safe_symbol(symbol)}_backfill", g, "parquet_load")
                loaded += 1
                rows_total += len(g)
            del frames
            done_n = min(i + chunk_size, len(names))
            if not background:
                self._progress(f"Loading {kind} archive", done_n, len(names))
            elif names and done_n * 100 >= next_mark * len(names):
                print(
                    f"[BACKFILL][ARCHIVE] (background) loading {kind} archive: "
                    f"{done_n}/{len(names)} symbols",
                    flush=True,
                )
                while next_mark <= done_n * 100 // len(names):
                    next_mark += 25
        return loaded, rows_total

    def _archive_today_eligible(self, now) -> bool:
        """True once TODAY's session is over and upstream has published
        today's Parquet files: a trading day, and now >= ARCHIVE_TODAY_AFTER
        (default 16:00 IST). Set ARCHIVE_TODAY_AFTER=off to disable."""
        raw = os.getenv("ARCHIVE_TODAY_AFTER", "16:00").strip().lower()
        if raw in ("off", "0", "no", "false", ""):
            return False
        try:
            hh, mm = raw.split(":")
            cutoff = dtime(int(hh), int(mm))
        except Exception:
            cutoff = dtime(16, 0)
        return bool(is_trading_day(now.date())) and now.time() >= cutoff

    def _archive_plan_kind(self, kind, window_start, symbols, now, chunk_size: int, allow_today: bool = False):
        """What does the local cache still need from the archive for
        `kind`? Returns (day, need) or None when there is nothing to
        load (window is today, or nothing missing locally). Local-cache
        read only — fast, no network. allow_today=True is only passed
        once today's file is published (see _archive_today_eligible)."""
        day = window_start.date()
        if day >= now.date() and not allow_today:
            return None  # today is never served from the archive mid-session
        need = self._archive_needs(kind, symbols, window_start, day, chunk_size)
        return (day, need) if need else None

    @staticmethod
    def _archive_load_enabled() -> bool:
        """Whether downloaded Parquet files are LOADED into the local db.
        Default OFF: the archive step only downloads and VERIFIES coverage
        (ticks per second, candles per minute); the local db is then filled
        by the normal Postgres/local paths. ARCHIVE_LOAD_TO_DB=1 restores
        the old load-from-parquet behaviour."""
        return os.getenv("ARCHIVE_LOAD_TO_DB", "0").strip().lower() in ("1", "true", "yes", "on")

    def _archive_download_and_verify(self, symbols, now, candle_start):
        """Download-and-verify archive step (no loading into the local db).

        Order, one rsync per file and never in parallel:
          1. the previous trading day's TICK file (quote);
          2. straight on to the 1m CANDLE files (<date>_candle1m.parquet) for
             every rollover day, i.e. trading day -2 and older back to the
             1m window start;
          3. the previous day's depth file (and, once the session is over —
             >= ARCHIVE_TODAY_AFTER — today's quote/depth).
        Then ONE background thread verifies every downloaded file —
        parquet_verify.py (ticks/depth: every second 09:15-15:30) and
        the same script's candle mode (candles: every minute, 15:15 for CAS symbols) — and
        prints a PASS/FAIL line per file. Only the downloads block."""
        today = now.date()
        _pk = os.getenv("ARCHIVE_PREV_DAY_KINDS", "quote,depth").strip().lower()
        prev_kinds = set() if _pk in ("off", "none", "0", "") else {k.strip() for k in _pk.split(",")}

        wanted = []                                       # (kind, day)
        tier1_day = self._tier1_boundary_start(now).date()
        if "quote" in prev_kinds and tier1_day < today:
            wanted.append(("quote", tier1_day))

        if os.getenv("ARCHIVE_CANDLE_PARQUET", "1").strip().lower() not in ("0", "false", "no", "off", ""):
            d = candle_start.date()
            while d < tier1_day:
                if is_trading_day(d):
                    wanted.append(("candle1m", d))
                d += timedelta(days=1)

        depth_day = self._compute_depth_lookback_start(now).date()
        if "depth" in prev_kinds and depth_day < today:
            wanted.append(("depth", depth_day))
        if self._archive_today_eligible(now):
            wanted += [("quote", today), ("depth", today)]

        verify_jobs = []
        for kind, day in wanted:
            try:
                path = self._archive.ensure_files(day, [kind]).get(kind)
            except Exception as exc:
                print(f"[BACKFILL][ARCHIVE][WARN] {kind} {day} download failed: {exc}", flush=True)
                continue
            if path is None:
                print(f"[BACKFILL][ARCHIVE][WARN] no {kind} archive for {day}", flush=True)
                self._report_archive(kind, day, path="", fetched="missing", covered=False)
                continue
            verify_jobs.append((kind, day, path))
            fresh = kind in getattr(self._archive, "last_transferred", set())
            self._report_archive(kind, day, path=path, fetched="downloaded" if fresh else "cached")
            print(f"[BACKFILL][ARCHIVE] {kind} {day}: "
                  + ("downloaded (new/changed on server)" if fresh else "already cached locally — unchanged on server, not re-downloaded"),
                  flush=True)

        if not verify_jobs:
            print("[BACKFILL][ARCHIVE] nothing to download/verify from the Parquet archive", flush=True)
            return
        print(
            f"[BACKFILL][ARCHIVE] checked {len(verify_jobs)} file(s) "
            f"({', '.join(f'{k} {d}' for k, d, _ in verify_jobs)}) — verifying "
            f"(a file that verifies replaces its Postgres fetch; not loaded into the local db)",
            flush=True,
        )

        # Verification is SYNCHRONOUS here: the Postgres fetch decisions in
        # run_backfill depend on it. A (kind, day) counts as covered only if
        # (a) its verify PASSed — every second (ticks/depth) / every minute of
        # every symbol (candles) of market hours — and (b) for ticks/depth,
        # every symbol of the universe is present in the file (the tick check
        # is on the whole file's timeline, so a symbol absent from it would
        # otherwise go unnoticed). Anything else falls back to Postgres.
        try:
            passed = self._verify_archive_files(verify_jobs, symbols=symbols)
        except Exception as exc:
            print(f"[ARCHIVE][VERIFY][WARN] verification skipped: {exc} — Postgres will supply these periods", flush=True)
            passed = []
        names = [s["symbol"] for s in symbols]
        paths = {(k, d): p for k, d, p in verify_jobs}
        for kind, day in passed:
            if kind in ("quote", "depth"):
                try:
                    missing = self._archive.unmatched(paths[(kind, day)], names)
                except Exception:
                    missing = names
                if missing:
                    shown = ", ".join(missing[:10]) + (f" (+{len(missing) - 10} more)" if len(missing) > 10 else "")
                    print(
                        f"[ARCHIVE][VERIFY][WARN] {kind} {day}: {len(missing)} symbol(s) absent from the file "
                        f"({shown}) — treated as NOT covered, Postgres will supply it",
                        flush=True,
                    )
                    continue
            self._archive_verified.add((kind, day))
        # Failed tick/depth files whose only problem is gap seconds: ask main
        # Postgres for JUST those seconds instead of re-fetching the whole day.
        for (kind, day), gl in sorted(getattr(self, "_archive_gaps", {}).items()):
            if (kind, day) in self._archive_verified or (kind, day) not in paths:
                continue
            try:
                if self._archive.unmatched(paths[(kind, day)], names):
                    continue          # symbols missing from the file -> whole-day fallback
            except Exception:
                continue
            try:
                if self._patch_archive_gaps(kind, day, gl, symbols):
                    self._archive_verified.add((kind, day))
            except Exception as exc:
                print(f"[ARCHIVE][PATCH][WARN] {kind} {day}: gap patch failed ({exc}) — whole day from Postgres", flush=True)

        _passed = set(passed)
        for (_k, _d) in paths:
            _gl = getattr(self, "_archive_gaps", {}).get((_k, _d)) or []
            self._report_archive(_k, _d, verify="PASS" if (_k, _d) in _passed else "FAIL",
                                 covered=(_k, _d) in self._archive_verified, gaps=len(_gl))

        covered = sorted(f"{k} {d}" for k, d in self._archive_verified)
        print(
            "[BACKFILL][ARCHIVE] covered by verified Parquet (no Postgres fetch): "
            + (", ".join(covered) if covered else "none — Postgres supplies everything"),
            flush=True,
        )

    def _report_archive(self, kind, day, **fields):
        """Record one parquet file in the backfill report (never raises)."""
        rep = getattr(self, "report", None)
        if rep is not None:
            rep.archive(kind, day, **fields)

    def _patch_archive_gaps(self, kind, day, gaps, symbols) -> bool:
        """A tick/depth parquet failed verification only because of gap
        seconds. Ask main Postgres for ticks (or depth rows) of EVERY symbol
        inside just those windows and write them to the local db; the rest
        of the day stays covered by the parquet. Returns True when the
        windows were queried successfully (a window Postgres also has no
        rows for is a genuine feed gap — nothing to recover), False to fall
        back to fetching the whole day.

        ARCHIVE_GAP_PATCH (1) enables it; ARCHIVE_GAP_PATCH_MAX_SECS (3600)
        is the total gap length above which the whole day is fetched
        instead (a truncated file is cheaper to refetch in one go)."""
        if os.getenv("ARCHIVE_GAP_PATCH", "1").strip().lower() in ("0", "false", "no", "off", ""):
            return False
        if self.conn is None:
            return False
        try:
            max_secs = int(os.getenv("ARCHIVE_GAP_PATCH_MAX_SECS", "3600"))
        except ValueError:
            max_secs = 3600
        total = sum(int(g["seconds"]) for g in gaps)
        if total > max_secs:
            print(
                f"[ARCHIVE][PATCH] {kind} {day}: {len(gaps)} gap(s), {total}s missing "
                f"(> {max_secs}s) — fetching the whole day from Postgres instead",
                flush=True,
            )
            return False

        tbls = self._existing_tables_or_empty(
            self._load_existing_tables(self.conn, prefix=kind), kind, f"archive gap patch {kind}"
        )
        if not tbls:
            return False
        names = [s["symbol"] for s in symbols]
        fetch = self._fetch_ticks_batch if kind == "quote" else self._fetch_depth_batch
        got_total, windows_with_data = 0, 0
        for g in gaps:
            w_start = datetime.fromtimestamp(int(g["_s"]), tz_kolkata)
            # inclusive of the last missing second (ms resolution in Postgres)
            w_end = datetime.fromtimestamp(int(g["_e"]) + 1, tz_kolkata) - timedelta(milliseconds=1)
            res = fetch({n: w_start for n in names}, tbls, fetch_ends={n: w_end for n in names})
            if getattr(self, "_last_fetch_failed_symbols", None):
                print(f"[ARCHIVE][PATCH][WARN] {kind} {day} {g['from']}-{g['to']}: Postgres query failed — whole day instead", flush=True)
                return False
            n_rows = sum(len(v) for v in res.values())
            got_total += n_rows
            windows_with_data += 1 if n_rows else 0
            print(
                f"[ARCHIVE][PATCH] {kind} {day} {g['from']}-{g['to']} ({g['seconds']}s): "
                f"{n_rows} row(s) from Postgres for {len(res)} symbol(s)"
                + ("" if n_rows else " — none there either (feed gap)"),
                flush=True,
            )
        if self.tick_writer is not None:
            self.tick_writer.flush_and_wait()
        print(
            f"[ARCHIVE][PATCH] {kind} {day}: {len(gaps)} gap window(s) checked, {windows_with_data} had data "
            f"({got_total} row(s) pulled) — rest of the day stays on Parquet",
            flush=True,
        )
        return True

    # ── OpenAlgo candle repair ────────────────────────────────────────────
    def _get_candle_filler(self):
        """One CandleFiller per backfill run (client, retry budget and circuit breaker are shared)."""
        f = getattr(self, "_candle_filler", None)
        if f is None:
            from backfill.candle_history_fill import CandleFiller
            f = self._candle_filler = CandleFiller()
            if not f.available():
                print(f"[CANDLE-FILL] OpenAlgo candle repair unavailable: {f.reason}", flush=True)
        return f

    def _candle_api_tried(self):
        """{(day, app symbol): minutes the API already could not supply this run} — the Postgres
        path never asks again for those."""
        t = getattr(self, "_candle_api_tried_map", None)
        if t is None:
            t = self._candle_api_tried_map = {}
        return t

    def _repair_candle_parquet(self, day, path, symbols, missing_file, accept_file) -> bool:
        """A candle Parquet failed only because some symbols lack some minutes: fetch exactly
        those minutes from the OpenAlgo history API, add them to the file (zstd, atomic) and
        note the minutes the API also lacks — accepted for THIS startup only (the list is deleted
        at the next startup, which asks the API again). Returns True when the file or the accepted-empty
        list changed (the caller then verifies again)."""
        import json
        from backfill.candle_history_fill import fill_enabled, max_missing_per_symbol_day, hhmm
        from backfill.parquet_writer import append_candles

        if not fill_enabled():
            return False
        try:
            with open(missing_file, encoding="utf-8") as fh:
                miss = json.load(fh)
        except Exception:
            return False                                   # verifier gave no machine-readable list
        missing, absent = miss.get("missing") or {}, miss.get("absent") or []
        if absent:
            print(f"[ARCHIVE][REPAIR] candle1m {day}: {len(absent)} symbol(s) absent from the file — "
                  f"file is too incomplete to patch, Postgres will supply it", flush=True)
            return False
        if not missing:
            return False

        filler = self._get_candle_filler()
        if not filler.available():
            print(f"[ARCHIVE][REPAIR] candle1m {day}: API fill not available ({filler.reason or 'API unreachable'})", flush=True)
            return False

        norm = lambda x: "".join(ch for ch in str(x) if ch.isalnum()).upper()
        app_of = {norm(s["symbol"]): s["symbol"] for s in (symbols or [])}
        cap = max_missing_per_symbol_day()
        rep = getattr(self, "report", None)
        print(f"[ARCHIVE][REPAIR] candle1m {day}: {len(missing)} symbol(s) with missing minutes — asking OpenAlgo history", flush=True)

        known = {}
        try:
            with open(accept_file, encoding="utf-8") as fh:
                known = json.load(fh)
        except Exception:
            pass
        frames, new_empty, outcomes = [], {}, []
        for name, minutes in sorted(missing.items()):
            if len(minutes) > cap:
                print(f"[ARCHIVE][REPAIR] {name}: {len(minutes)} minutes missing (> {cap}) — too many, left to Postgres", flush=True)
                continue
            app_name = app_of.get(norm(name), name)
            res = filler.fill(app_name, day, minutes)
            outcomes.append((name, res))
            self._candle_api_tried()[(day, app_name)] = set(res.api_empty) | set(res.unresolved)
            if not res.rows.empty:
                f = res.rows.copy()
                f.insert(0, "symbol", name)
                frames.append(f)
            if res.api_empty:
                new_empty[name] = res.api_empty

        rewritten = False
        if frames:
            out = append_candles(path, pd.concat(frames, ignore_index=True))
            rewritten = out["added"] > 0
            print(f"[ARCHIVE][REPAIR] candle1m {day}: {out['added']} candle(s) added from OpenAlgo, "
                  f"file rewritten (zstd), {out['total']} rows", flush=True)
        accept_changed = False
        if new_empty:
            for name, mins in new_empty.items():
                merged = sorted({int(m) for m in known.get(name, [])} | {int(m) for m in mins})
                accept_changed = accept_changed or merged != known.get(name)
                known[name] = merged
            tmp = accept_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(known, fh)
            os.replace(tmp, accept_file)
            shown = "; ".join(f"{n} {', '.join(hhmm(m) for m in ms[:3])}" for n, ms in list(new_empty.items())[:6])
            print(f"[ARCHIVE][REPAIR] candle1m {day}: OpenAlgo has no candle either for {shown} — accepted as API-confirmed-empty", flush=True)
        for name, res in outcomes:
            if res.unresolved:
                print(f"[ARCHIVE][REPAIR][WARN] {name}: {len(res.unresolved)} minute(s) could not be fetched "
                      f"after {res.attempts} attempt(s): {res.error}", flush=True)
            if rep is not None:
                rep.repair("parquet", day, name, str(path), wanted=res.wanted, fetched=res.fetched,
                           api_empty=sorted({int(m) for m in known.get(name, [])} | set(res.api_empty)), unresolved=res.unresolved, attempts=res.attempts,
                           error=res.error, rewritten=bool(res.fetched) and rewritten)
        if rep is not None and rewritten:
            self._report_archive("candle1m", day, repaired=sum(len(r.fetched) for _, r in outcomes))
        return rewritten or accept_changed

    def _archive_day_verified(self, kind, day) -> bool:
        """True if `kind`'s Parquet file for `day` was downloaded AND verified
        complete this run, i.e. Postgres need not supply that period."""
        return (kind, day) in getattr(self, "_archive_verified", set())

    def _archive_download_kind(self, kind, day, need):
        """Download ONE kind's Parquet file (its own rsync call). Returns
        a job dict for the loader, or None if the file isn't available
        (the previous day then falls back to the history db's 1m candles)."""
        path = self._archive.ensure_files(day, [kind]).get(kind)
        if path is None:
            print(
                f"[BACKFILL][ARCHIVE][WARN] no {kind} archive for {day} — "
                f"{len(need)} symbol(s) fall back to the history db's 1m candles",
                flush=True,
            )
            return None
        return {"kind": kind, "day": day, "path": path, "need": need}

    def _archive_worker(self, jobs: list, chunk_size: int, done: dict, incomplete: dict):
        """Background loader thread: loads the downloaded archive files
        into the local db (read parquet -> enqueue_backfill_rows), quote
        then depth, while the main thread carries on with the main-db
        fetch for today. Never raises. A kind is flagged `incomplete` if
        its load failed or the file lacked some symbols — run_backfill
        only reports that (history 1m candles cover it; no Postgres
        previous-day pull). `done[kind]` is always set, success or not."""
        verify_jobs = []   # files that loaded OK — verified once ALL loads are done
        # A kind can now have two jobs (previous day + today): only set its
        # `done` event after the LAST one, or waiters would resume early.
        remaining = {}
        for j in jobs:
            remaining[j["kind"]] = remaining.get(j["kind"], 0) + 1
        for job in jobs:
            kind, day = job["kind"], job["day"]
            try:
                if self._archive.unmatched(job["path"], list(job["need"])):
                    incomplete[kind] = True   # (_load_archive_kind prints which)
                loaded, rows = self._load_archive_kind(
                    kind, job["path"], job["need"], chunk_size, background=True
                )
                # Committed before `done` is set: whoever waits on this
                # kind re-scans the local cache right after.
                self.tick_writer.flush_and_wait()
                print(
                    f"[BACKFILL][ARCHIVE] {kind} {day}: {loaded}/{len(job['need'])} symbol(s) "
                    f"loaded from Parquet ({rows} row(s))",
                    flush=True,
                )
                verify_jobs.append((kind, day, job["path"]))
            except Exception as exc:
                # Unreadable/truncated file — drop it so the next run
                # re-downloads, and let the main db cover it.
                incomplete[kind] = True
                self._archive.discard_local(day, kind)
                print(
                    f"[BACKFILL][ARCHIVE][WARN] could not read {kind} archive for {day} "
                    f"({exc}) — discarded local copy; history 1m candles will cover it",
                    flush=True,
                )
            finally:
                remaining[kind] -= 1
                if remaining[kind] <= 0:
                    done[kind].set()

        # Both daily files are now loaded (every `done` event is set, so the
        # main thread is not waiting on anything below): verify them.
        # Informational only — must never break or delay the backfill.
        if verify_jobs:
            try:
                self._verify_archive_files(verify_jobs)
            except Exception as exc:
                print(f"[ARCHIVE][VERIFY][WARN] verification skipped: {exc}", flush=True)

    def _verify_archive_files(self, verify_jobs, symbols=None):
        """
        Per-second completeness check of the daily Parquet files that were
        just loaded (parquet_verify.py: every second 09:15–15:30 IST must
        have data; short gaps are tolerated; with --check-ltt each gap is
        labelled "late arrival" vs "feed gap").

        Runs parquet_verify.py as a SEPARATE low-priority process, one file
        at a time (quote, then depth): the check is CPU/RAM heavy on a
        multi-million-row file, and in-process it would compete with the
        live WebSocket loop for the GIL. The full report is saved next to
        the file as <name>_verify.txt; the log gets a summary.

        Env: ARCHIVE_VERIFY_ENABLED (1), ARCHIVE_VERIFY_CHECK_LTT (1),
             ARCHIVE_VERIFY_MAX_GAP (3 s), ARCHIVE_VERIFY_TIMEOUT (1800 s).
        """
        def _env_on(name, default="1"):
            return os.getenv(name, default).strip().lower() not in ("0", "false", "no", "off", "")

        passed = []     # [(kind, day)] whose verifier exited 0 — returned to the caller
        self._archive_gaps = {}   # (kind, day) -> real gap windows of a FAILED tick/depth file
        if not _env_on("ARCHIVE_VERIFY_ENABLED"):
            return passed
        script = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "backfill", "parquet_verify.py")
        if not os.path.isfile(script):
            print("[ARCHIVE][VERIFY][WARN] backfill/parquet_verify.py not found — skipping", flush=True)
            return passed
        check_ltt = _env_on("ARCHIVE_VERIFY_CHECK_LTT")
        max_gap = os.getenv("ARCHIVE_VERIFY_MAX_GAP", "3").strip() or "3"
        try:
            timeout = int(os.getenv("ARCHIVE_VERIFY_TIMEOUT", "1800"))
        except ValueError:
            timeout = 1800
        nice = ["nice", "-n", "10"] if shutil.which("nice") else []

        # parquet_verify.py checks candle files (*_candle1m.parquet) per
        # MINUTE per symbol (every expected symbol must have a candle for
        # every minute 09:15..15:29; for days before the revised CAS of
        # 2026-12-07 only, ..15:14 for 15:15-CAS symbols — the script picks
        # the rule from the file's date) and ticks/depth per SECOND — it
        # picks the mode from the file name.
        candle_gap = os.getenv("ARCHIVE_VERIFY_CANDLE_MAX_GAP", "0").strip() or "0"
        cas_csv = expect_csv = ""
        if any(k == "candle1m" for k, _, _ in verify_jobs):
            try:
                cas_csv = ",".join(sorted(get_fo_underlyings(self.api_key))) if self.api_key else ""
            except Exception:
                cas_csv = ""
            expect_csv = ",".join(s["symbol"] for s in (symbols or []))

        for kind, day, path in verify_jobs:
            missing_file = accept_file = None
            if kind == "candle1m":
                missing_file = os.path.splitext(str(path))[0] + "_missing.json"
                accept_file = os.path.splitext(str(path))[0] + "_apiempty.json"
                try:
                    if os.path.exists(missing_file):
                        os.remove(missing_file)
                except OSError:
                    pass
                try:                         # never carry API-empty answers over from an earlier startup:
                    if os.path.exists(accept_file):      # every startup asks OpenAlgo again
                        os.remove(accept_file)
                except OSError:
                    pass
                cmd = nice + [sys.executable, script, str(path), "--candle-max-gap", candle_gap,
                              "--candle-missing-json", missing_file, "--candle-accept-json", accept_file]
                if cas_csv:
                    cmd += ["--cas-symbols", cas_csv]
                else:
                    cmd.append("--no-cas-list")      # never fail CAS symbols on a guess
                if expect_csv:
                    cmd += ["--expect-symbols", expect_csv]
            else:
                cmd = nice + [sys.executable, script, str(path), "--max-ignored-gap", max_gap]
                if check_ltt:
                    cmd.append("--check-ltt")
                gaps_file = os.path.splitext(str(path))[0] + "_gaps.json"
                try:
                    if os.path.exists(gaps_file):
                        os.remove(gaps_file)
                except OSError:
                    pass
                cmd += ["--gaps-json", gaps_file]
            t0 = time.time()
            try:
                proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            except subprocess.TimeoutExpired:
                print(f"[ARCHIVE][VERIFY][WARN] {kind} {day}: still running after {timeout}s — gave up", flush=True)
                continue
            except Exception as exc:
                print(f"[ARCHIVE][VERIFY][WARN] {kind} {day}: could not run verifier ({exc})", flush=True)
                continue

            if kind == "candle1m" and proc.returncode == 1:
                # Some minutes have no candle: ask the OpenAlgo history API for just those,
                # rewrite the Parquet (zstd) and verify again. Never blocks the backfill on failure.
                try:
                    changed = self._repair_candle_parquet(day, path, symbols, missing_file, accept_file)
                except Exception as exc:
                    changed = False
                    print(f"[ARCHIVE][REPAIR][WARN] candle1m {day}: repair failed ({exc}) — file stays as downloaded", flush=True)
                if changed:
                    print(f"[ARCHIVE][REPAIR] candle1m {day}: verifying the repaired file again", flush=True)
                    try:
                        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
                    except Exception as exc:
                        print(f"[ARCHIVE][REPAIR][WARN] candle1m {day}: re-verify could not run ({exc})", flush=True)
                        continue

            out = ((proc.stdout or "") + (("\n" + proc.stderr) if proc.stderr else "")).strip()
            report = os.path.splitext(str(path))[0] + "_verify.txt"
            try:
                with open(report, "w", encoding="utf-8") as fh:
                    fh.write(out + "\n")
            except OSError:
                report = None

            if proc.returncode == 0:
                verdict = "PASS"
                passed.append((kind, day))
            elif proc.returncode == 1:
                verdict = "FAIL"
                if kind != "candle1m":
                    try:
                        import json
                        with open(gaps_file, encoding="utf-8") as fh:
                            gl = json.load(fh)
                        if gl and all(str(g.get("verdict", "")).startswith("Late arrival") for g in gl):
                            # Only late-arrival gaps: ltt has every one of those
                            # seconds, so the ticks are in the file, stamped a few
                            # seconds later. Not a data loss -> counts as verified.
                            late_s = sum(int(g["seconds"]) for g in gl)
                            passed.append((kind, day))
                            print(
                                f"[ARCHIVE][VERIFY] {kind} {day}: PASS ({time.time() - t0:.0f}s) "
                                f"— {len(gl)} late-arrival gap(s), {late_s}s (ticks present, stamped late)",
                                flush=True,
                            )
                            continue
                        if gl:
                            self._archive_gaps[(kind, day)] = gl
                    except Exception:
                        pass            # no usable gap list -> whole-day fallback
            else:
                verdict = f"ERROR (exit {proc.returncode})"
            suffix = f" | report: {report}" if (report and proc.returncode != 0) else ""
            print(f"[ARCHIVE][VERIFY] {kind} {day}: {verdict} ({time.time() - t0:.0f}s){suffix}", flush=True)

            # Detail only when something is wrong; PASS stays a single line.
            if proc.returncode != 0:
                lines = out.splitlines()
                shown = lines[:10]
                for ln in shown:
                    print(f"[ARCHIVE][VERIFY]   {ln}", flush=True)
                if len(lines) > len(shown):
                    print(f"[ARCHIVE][VERIFY]   ... {len(lines) - len(shown)} more line(s) in report", flush=True)
        return passed

    def _preload_from_archive(self, symbols, now, chunk_size: int = 20, candle_start=None):
        """
        Parquet archive, so that Postgres never waits on a load:

          1. DOWNLOAD quote, then depth — one after the other (one rsync
             each, never in parallel), with nothing running in between.
             This is all run_backfill waits for.
          2. Only once BOTH downloads are complete, LOADING into the
             local db starts on ONE background thread (quote, then
             depth), while run_backfill goes straight on to fetch
             TODAY's session from Postgres for both quote and depth.

        The archive always holds the previous trading day complete, so
        Postgres only ever needs to supply today. Sets self._archive_bg:
        {"done": {kind: Event}, "loading": {kind...}, "incomplete": {kind: True}}.
        """
        done = {"quote": threading.Event(), "depth": threading.Event()}
        self._archive_bg = {"done": done, "loading": set(), "incomplete": {}, "today": set()}
        self._archive_verified = set()      # {(kind, day)} downloaded + verified complete this run
        if self.tick_writer is None or not getattr(self._archive, "enabled", False):
            done["quote"].set(); done["depth"].set()
            return

        if not self._archive_load_enabled():
            # Download + verify only: nothing is loaded, so nothing is
            # waited on and Postgres supplies the local db as usual.
            done["quote"].set(); done["depth"].set()
            try:
                if candle_start is None:
                    candle_start = self._compute_lookback_start()
                self._archive_download_and_verify(symbols, now, candle_start)
            except Exception as exc:
                print(f"[BACKFILL][ARCHIVE][WARN] archive download/verify skipped: {exc}", flush=True)
            return

        jobs = []
        try:
            # What's missing locally — quick, sequential (shares one writer / gap scanner).
            # Ordered list of (kind, day, need). Previous trading day first;
            # then — once the session is over and today's files are
            # published (>= 16:00 IST) — today as well, so Postgres has
            # (almost) nothing left to supply.
            plans = []
            # Previous trading day's TICK (quote) / depth data comes from
            # Parquet (candles come prebuilt from Postgres, but ticks and
            # depth do not). ARCHIVE_PREV_DAY_KINDS picks which kinds:
            # default "quote,depth"; "quote" for ticks only; "off" for none.
            _pk = os.getenv("ARCHIVE_PREV_DAY_KINDS", "quote,depth").strip().lower()
            prev_kinds = set() if _pk in ("off", "none", "0", "") else {k.strip() for k in _pk.split(",")}
            for kind, window_start in (
                ("quote", self._tier1_boundary_start(now)),
                ("depth", self._compute_depth_lookback_start(now)),
            ):
                if kind not in prev_kinds:
                    continue
                plan = self._archive_plan_kind(kind, window_start, symbols, now, chunk_size)
                if plan is not None:
                    plans.append((kind, plan[0], plan[1]))
            self._archive_bg["today"] = set()
            if self._archive_today_eligible(now):
                today_open_dt = datetime.combine(now.date(), dtime(9, 15, 0)).replace(tzinfo=tz_kolkata)
                for kind in ("quote", "depth"):
                    plan = self._archive_plan_kind(kind, today_open_dt, symbols, now, chunk_size, allow_today=True)
                    if plan is not None:
                        plans.append((kind, plan[0], plan[1]))
                        self._archive_bg["today"].add(kind)
                if self._archive_bg["today"]:
                    print(
                        f"[BACKFILL][ARCHIVE] session over (>= {os.getenv('ARCHIVE_TODAY_AFTER', '16:00')} IST) "
                        f"— also fetching TODAY's Parquet ({', '.join(sorted(self._archive_bg['today']))})",
                        flush=True,
                    )

            # Downloads run ONE AFTER ANOTHER (quote, then depth) — never at
            # the same time, so they don't split the bandwidth — and nothing
            # else runs between them: no loading, no Postgres. The plans
            # above were already computed, so depth's download starts the
            # moment quote's ends.
            results = []
            for kind, day, need in plans:
                try:
                    results.append((kind, day, self._archive_download_kind(kind, day, need)))
                except Exception as exc:
                    print(f"[BACKFILL][ARCHIVE][WARN] {kind} {day} archive download failed: {exc}", flush=True)
                    results.append((kind, day, None))
                    if day == now.date():
                        self._archive_bg["today"].discard(kind)

            for kind in ("quote", "depth"):
                kind_jobs = [j for k, d, j in results if k == kind and j is not None]
                if not kind_jobs:
                    done[kind].set()                 # nothing to wait for on this kind
                    if kind in self._archive_bg["today"]:
                        self._archive_bg["today"].discard(kind)   # today's file unavailable → Postgres path
                    continue
                jobs.extend(kind_jobs)
                self._archive_bg["loading"].add(kind)
            # A today-job whose download failed must not hold back the Postgres fetch.
            for k, d, j in results:
                if j is None and d == now.date():
                    self._archive_bg["today"].discard(k)

            if not jobs:
                print("[BACKFILL][ARCHIVE] nothing to load from the Parquet archive", flush=True)
                return
            loader = threading.Thread(
                target=self._archive_worker,
                args=(jobs, chunk_size, done, self._archive_bg["incomplete"]),
                name="archive-loader", daemon=True,
            )
            self._archive_bg["thread"] = loader
            loader.start()
            print(
                "[BACKFILL][ARCHIVE] downloads complete — loading into the local db "
                "in the background, continuing with today's main-db fetch",
                flush=True,
            )
        except Exception as exc:
            # Only reachable before the loader thread started (planning /
            # download bookkeeping) — fall back to the plain main-db path.
            print(f"[BACKFILL][ARCHIVE][WARN] archive preload skipped: {exc}", flush=True)
            self._archive_bg["loading"].clear()
            self._archive_bg["today"].clear()
            for ev in done.values():
                ev.set()

    def _archive_loading(self, kind) -> bool:
        """True if a background load was started for `kind` this run."""
        bg = getattr(self, "_archive_bg", None)
        return bool(bg) and kind in bg["loading"]

    def _archive_incomplete(self, kind) -> bool:
        """True if `kind`'s archive load failed or the file lacked symbols."""
        bg = getattr(self, "_archive_bg", None)
        return bool(bg) and bool(bg["incomplete"].get(kind))

    def _archive_wait(self, kind):
        """Block until `kind`'s background archive load has finished
        (immediately if none was started)."""
        bg = getattr(self, "_archive_bg", None)
        if not bg:
            return
        ev = bg["done"][kind]
        if not ev.is_set():
            print(f"[BACKFILL][ARCHIVE] waiting for background {kind} archive load to finish...", flush=True)
            ev.wait()
