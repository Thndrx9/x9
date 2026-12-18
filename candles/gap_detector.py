# gap_detector.py

import numpy as np
import pandas as pd
from datetime import date, datetime, timedelta
from engine.market_time import tz_kolkata, MARKET_OPEN, MARKET_CLOSE, is_trading_day

# 9:15:00 in seconds from midnight
MARKET_OPEN_SECS = MARKET_OPEN.hour * 3600 + MARKET_OPEN.minute * 60  # 33300
# 15:30:00 in seconds from midnight
MARKET_CLOSE_SECS = MARKET_CLOSE.hour * 3600 + MARKET_CLOSE.minute * 60  # 55800
# 15:15:00 in seconds from midnight — continuous-trading close for
# F&O-eligible stocks under NSE's ORIGINAL Closing Auction Session (CAS,
# live from August 3, 2026 through December 4, 2026: continuous trading
# to 15:15, auction 15:15-15:35). Non-F&O stocks always used
# MARKET_CLOSE_SECS (15:30). This constant is only valid for days BEFORE
# CAS_V2_START — use continuous_close_secs(day, is_cas_symbol) rather
# than choosing between the two constants directly.
CAS_CONTINUOUS_CLOSE_SECS = 15 * 3600 + 15 * 60  # 54900

# First trading day of the revised CAS (NSE "CAS 2.0", effective Monday
# December 7, 2026): ALL stocks, CAS-eligible ones included, trade
# continuously until 15:30; the closing auction then runs 15:30-15:40
# (matching 15:40-15:45). From this day on there is no per-symbol
# difference in the continuous-trading close.
CAS_V2_START = date(2026, 12, 7)


def continuous_close_secs(day, is_cas_symbol: bool) -> int:
    """
    Continuous-trading close, in seconds since IST midnight, for one
    symbol on one trading day.

        day < CAS_V2_START and is_cas_symbol  -> 15:15 (54900)
        otherwise                             -> 15:30 (55800)

    `day` is the IST calendar date the candles belong to (a date, or a
    datetime / pandas Timestamp, whose .date() is used). It must be the
    date of the DATA being checked or built — never today's date — so a
    pre-Dec-7 archive file keeps being verified against the old rule.
    """
    if isinstance(day, datetime):
        day = day.date()
    if is_cas_symbol and day < CAS_V2_START:
        return CAS_CONTINUOUS_CLOSE_SECS
    return MARKET_CLOSE_SECS

_CANDLE_COLUMNS = ["timestamp", "open", "high", "low", "close", "volume"]

_SEC_NS = 1_000_000_000
_DAY_NS = 86400 * _SEC_NS

# Asia/Kolkata has no DST — a single fixed UTC offset holds for every date,
# so it's safe to compute this once at import time rather than per call.
_IST_OFFSET_NS = int(pd.Timestamp.now(tz=tz_kolkata).utcoffset().total_seconds()) * _SEC_NS


def compute_bucket_vectorized(ist_ts: pd.Series, tf_seconds: int) -> pd.Series:
    """
    Vectorized (bulk) version of compute_bucket() — same market-open-aligned
    bucket math, applied to an entire pandas Series of tz-aware Asia/Kolkata
    timestamps at once via numpy int64 arithmetic, instead of one Python
    function call per row. This is the ONLY implementation of the bucket
    math; compute_bucket() (the scalar version below) just wraps this for
    single-timestamp callers, so the two can never drift out of sync.

    Avoids pandas' tz-aware `.dt.normalize()` / `.tz_localize()`, which are
    ~100-1000x slower than plain numpy int64 ops for this — they do
    per-element DST-safety checks that are pointless here since IST has no
    DST. We instead read the tz-aware Series' underlying UTC-epoch-ns
    values directly, do the offset/bucket math as plain integers, then
    reattach the tz once at the end.

    ist_ts must be a tz-aware Series (Asia/Kolkata). Returns a Series of
    the same length/index, same tz.
    """
    if ist_ts.empty:
        return ist_ts.copy()

    utc_ns = ist_ts.to_numpy(dtype="datetime64[ns]").view("int64")
    local_ns = utc_ns + _IST_OFFSET_NS

    secs_of_day = (local_ns // _SEC_NS) % 86400
    secs_since_open = np.clip(secs_of_day - MARKET_OPEN_SECS, 0, None)
    bucket_secs = MARKET_OPEN_SECS + (secs_since_open // tf_seconds) * tf_seconds

    day_start_local_ns = (local_ns // _DAY_NS) * _DAY_NS
    bucket_local_ns = day_start_local_ns + bucket_secs * _SEC_NS
    bucket_utc_ns = bucket_local_ns - _IST_OFFSET_NS

    bucket_index = (
        pd.DatetimeIndex(bucket_utc_ns.astype("datetime64[ns]"))
        .tz_localize("UTC")
        .tz_convert(ist_ts.dt.tz)
    )
    return pd.Series(bucket_index, index=ist_ts.index)


def _local_ns_and_secs_of_day(ist_ts: pd.Series):
    """
    Shared core for every vectorized time-of-day comparison in this module:
    tz-aware Series -> (local_ns int64 array, secs_of_day int64 array).

    Centralizes the UTC -> IST offset math (_IST_OFFSET_NS) so it's
    computed exactly one way — compute_bucket_vectorized(),
    is_at_or_after_market_open_vectorized(), and
    is_market_hours_weekday_vectorized() all agree on what "local time" a
    tick falls on because they'd all break together if this were wrong,
    rather than each reimplementing the offset arithmetic separately.

    Raises ValueError on a tz-naive Series. Silently accepting one is
    dangerous: verified that a naive 10:00 timestamp gets interpreted as
    already-UTC and then shifted forward by +5:30, landing on 15:30 and
    passing the market-hours check it should have failed — wrong, but not
    obviously wrong, so it's rejected outright rather than guessed at.
    Any tz-aware input is safe regardless of *which* tz it's labeled with
    (pandas stores tz-aware timestamps as UTC internally either way).
    """
    if ist_ts.dt.tz is None:
        raise ValueError(
            "expects a tz-aware Series (Asia/Kolkata); got tz-naive input, "
            "which would be silently misinterpreted as UTC rather than "
            "correctly filtered. Localize or convert it before calling."
        )
    utc_ns = ist_ts.to_numpy(dtype="datetime64[ns]").view("int64")
    local_ns = utc_ns + _IST_OFFSET_NS
    secs_of_day = (local_ns // _SEC_NS) % 86400
    return local_ns, secs_of_day


def is_at_or_after_market_open_vectorized(ist_ts: pd.Series) -> pd.Series:
    """
    Vectorized replacement for `ist_ts.dt.time >= MARKET_OPEN`.

    .dt.time builds a full array of Python datetime.time objects (one per
    row) and then compares them one at a time — the same anti-pattern that
    made the unvectorized compute_bucket() slow. This does the comparison
    as plain int64 seconds-of-day arithmetic instead (see
    _local_ns_and_secs_of_day()).

    NaT rows are explicitly forced to False, matching what
    `ist_ts.dt.time >= MARKET_OPEN` does for NaT. (The underlying int64
    arithmetic happens to also produce False for NaT's sentinel value on
    its own, but that's incidental to the current offset/threshold
    constants, not a guarantee — so it's masked explicitly here rather
    than relied upon.)

    ist_ts must be a tz-aware Series (Asia/Kolkata). Returns a boolean
    Series of the same length/index.
    """
    if ist_ts.empty:
        return pd.Series([], index=ist_ts.index, dtype=bool)

    _, secs_of_day = _local_ns_and_secs_of_day(ist_ts)
    result = (secs_of_day >= MARKET_OPEN_SECS) & ~ist_ts.isna().to_numpy()
    return pd.Series(result, index=ist_ts.index)


def is_before_continuous_close_vectorized(ist_ts: pd.Series, close_secs: int) -> pd.Series:
    """
    Vectorized `ist_ts.dt.time < <close time>`, parameterized by
    close_secs (seconds since IST midnight) rather than a fixed
    constant — continuous-trading close isn't the same for every
    symbol any more.

    From August 3, 2026 through December 4, 2026, F&O-eligible stocks
    stopped continuous trading at 15:15 (auction 15:15-15:35) while
    every other stock continued to 15:30. From December 7, 2026 (CAS
    2.0) every stock trades continuously until 15:30 and the 10-minute
    auction runs 15:30-15:40 — see CAS_V2_START and
    continuous_close_secs(), which picks the right cutoff for a given
    symbol and day; callers should pass its result as close_secs. The
    auction produces one single closing print, not continuous per-minute
    trading, so building a normal OHLC candle from ticks in that window
    would misrepresent it.

    NaT rows are explicitly forced to False (excluded), matching
    is_at_or_after_market_open_vectorized()'s NaT handling.

    ist_ts must be a tz-aware Series (Asia/Kolkata). Returns a boolean
    Series of the same length/index.
    """
    if ist_ts.empty:
        return pd.Series([], index=ist_ts.index, dtype=bool)

    _, secs_of_day = _local_ns_and_secs_of_day(ist_ts)
    result = (secs_of_day < close_secs) & ~ist_ts.isna().to_numpy()
    return pd.Series(result, index=ist_ts.index)


def compute_tick_volume_vectorized(ist_ts: pd.Series, cum_volume: pd.Series, tiebreaker: pd.Series = None) -> pd.Series:
    """
    Reconstruct each tick's OWN incremental volume contribution from
    the broker feed's CUMULATIVE "volume" (volume traded so far today)
    counter, by diffing consecutive readings — rather than trusting
    "qty" (== last_trade_quantity, the size of the last individual
    trade) directly.

    Why this matters: a tick isn't guaranteed to correspond to a new
    trade. A depth-only/quote-refresh update can re-broadcast the same
    last trade's size again with no new trade having actually
    happened, and naively summing last_trade_quantity across every
    tick double-counts those. The exchange's own cumulative counter
    only advances when a real trade occurs, so diffing it is immune to
    duplicate/re-broadcast ticks.

    Shared by every candle-building path (OHLCCollector's live and
    historical-rebuild aggregation, and CandleBuilder's RAM tick-buffer
    seeding) so the semantics stay identical everywhere a tick's
    volume gets derived.

    ist_ts, cum_volume, and (if given) tiebreaker must be aligned (same
    index, same row order representing the same ticks) but do NOT need
    to already be sorted chronologically — this sorts internally and
    returns a Series re-indexed back to cum_volume's original
    index/order, so callers can assign the result straight onto their
    own (possibly unsorted) DataFrame column.

    tiebreaker matters because ist_ts is commonly derived from "ltt"
    (last trade time), which is only SECOND-precision — multiple ticks
    can legitimately share an identical ist_ts while having genuinely
    different cumulative volume readings (several trades within the
    same second). Sorting by ist_ts alone can then shuffle those tied
    rows into an order that doesn't match their true sequence, which
    can turn a real (small, valid) diff into a spurious negative one
    that then gets clipped to 0 below — silently UNDERcounting that
    bucket's volume rather than just misordering it. Passing the
    original millisecond "timestamp" column as tiebreaker resolves
    ties in true arrival order and avoids that. If omitted, ties break
    in whatever order pandas' sort produces (fine when ist_ts is
    already at full tick-level precision and ties are genuinely rare).

    Exchange cumulative counters reset every trading day, so the diff
    is computed per calendar day (IST) rather than globally — a naive
    global diff would produce a large bogus negative value at every
    day boundary (new day's small cumulative volume minus the previous
    day's much larger end-of-day cumulative volume). A day's first
    tick has no prior row to diff against; the counter starts at 0 at
    day open, so that tick's own raw cumulative value already IS its
    full incremental contribution.

    Any resulting negative diff (out-of-order tick, or a counter reset
    mid-day) is clipped to 0 rather than allowed to produce negative
    candle volume. Returns 0 for every row if cum_volume is empty.
    """
    if ist_ts.empty:
        return pd.Series([], index=ist_ts.index, dtype=float)

    sort_key = pd.DataFrame({"a": ist_ts, "b": tiebreaker if tiebreaker is not None else ist_ts})
    order = sort_key.sort_values(["a", "b"]).index
    sorted_ts  = ist_ts.loc[order]
    sorted_vol = cum_volume.loc[order].fillna(0)

    day = sorted_ts.dt.date
    tick_volume = sorted_vol.groupby(day).diff()
    first_of_day = sorted_vol.groupby(day).transform("first")
    tick_volume = tick_volume.fillna(first_of_day)
    tick_volume = tick_volume.clip(lower=0).fillna(0)

    return tick_volume.reindex(cum_volume.index)


def is_market_hours_weekday_vectorized(ist_ts: pd.Series) -> pd.Series:
    """
    Vectorized replacement for the compound filter:
        (t >= MARKET_OPEN) & (t < MARKET_CLOSE) & (dayofweek < 5)

    Both .dt.time (object comparison) and .dt.dayofweek carry real cost at
    chunk scale (measured ~2.4s combined for 1.5M rows vs ~0.4s here).
    Weekday is derived as plain int64 math too: 1970-01-01 (Unix epoch) was
    a Thursday, so `(local_day_index + 3) % 7` gives Mon=0..Sun=6 without
    going through pandas' dayofweek accessor.

    NaT rows are explicitly forced to False, matching what the original
    `.dt.time` / `.dt.dayofweek` compound filter does for NaT — see the
    note in is_at_or_after_market_open_vectorized() about why this is
    explicit rather than left to incidental sentinel-value arithmetic.

    ist_ts must be a tz-aware Series (Asia/Kolkata). Returns a boolean
    Series of the same length/index.
    """
    if ist_ts.empty:
        return pd.Series([], index=ist_ts.index, dtype=bool)

    local_ns, secs_of_day = _local_ns_and_secs_of_day(ist_ts)
    day_idx = local_ns // _DAY_NS
    dow = (day_idx + 3) % 7  # epoch (1970-01-01) was a Thursday -> Mon=0

    mask = (
        (secs_of_day >= MARKET_OPEN_SECS)
        & (secs_of_day < MARKET_CLOSE_SECS)
        & (dow < 5)
        & ~ist_ts.isna().to_numpy()
    )
    return pd.Series(mask, index=ist_ts.index)


def compute_bucket(ist_ts: datetime, tf_seconds: int) -> datetime:
    """
    Return the candle-open timestamp for a given tick time and TF interval.
    All buckets are aligned to market open (9:15:00 IST) — not to midnight.

    Examples  (tf_seconds=5):   9:15:03 → 9:15:00 | 9:15:07 → 9:15:05
    Examples  (tf_seconds=300): 9:17:42 → 9:15:00 | 9:21:00 → 9:20:00

    Thin wrapper around compute_bucket_vectorized() (single source of
    truth — see its docstring). This scalar path is only ever called a
    handful of times per symbol (not once per tick), so the one-element
    Series overhead here is negligible.
    """
    s = pd.Series([pd.Timestamp(ist_ts)])
    return compute_bucket_vectorized(s, tf_seconds).iloc[0].to_pydatetime()


# ─────────────────────────────────────────────
# Connection-log-derived outage windows
#
# The only I/O in this file — everything else in gap_detector.py is
# pure in-memory logic (see GapDetector's docstring). Kept here rather
# than in connection_log.py because it's conceptually "what counts as
# missing," the same question GapDetector answers for candle buckets,
# just answered from a different, more authoritative source (the
# logged connect/disconnect history) instead of a heuristic scan of
# the tick data itself.
# ─────────────────────────────────────────────

def connection_outage_windows(conn_log_dir: str, day, mode: str):
    """
    Reads connection_log.db for `day` and `mode` ("Quote" or "Depth")
    and returns a list of (disconnect_dt, reconnect_dt) tz-aware
    datetime tuples — confirmed feed-outage windows for that mode.

    Pairing: a window opens at each DISCONNECTED event and closes at
    the next RECONNECTED/DAY_STARTED event for the SAME mode. If the
    log ends with an unmatched DISCONNECTED (feed still down, or the
    process died before logging a reconnect), the window is returned
    with reconnect_dt=None — callers should treat "now" as the
    effective end in that case.

    Returns [] if the log is empty/missing for that day/mode — this
    is expected and NOT an error (e.g. asking about a day before this
    feature existed, or a mode that never dropped).
    """
    from market_data import connection_log
    events = connection_log.get_events_for_day(conn_log_dir, day)
    mode_events = [(event, ts_ms) for event, ts_ms, m in events if m == mode]

    windows = []
    open_disconnect_ms = None

    for event, ts_ms in mode_events:
        if event == "DISCONNECTED":
            if open_disconnect_ms is None:
                open_disconnect_ms = ts_ms
            # a second DISCONNECTED before any reconnect shouldn't
            # normally happen — keep the earlier (true) start time
        elif event in ("RECONNECTED", "DAY_STARTED"):
            if open_disconnect_ms is not None:
                windows.append((open_disconnect_ms, ts_ms))
                open_disconnect_ms = None

    if open_disconnect_ms is not None:
        windows.append((open_disconnect_ms, None))

    result = []
    for start_ms, end_ms in windows:
        start_dt = datetime.fromtimestamp(start_ms / 1000, tz=tz_kolkata)
        end_dt = datetime.fromtimestamp(end_ms / 1000, tz=tz_kolkata) if end_ms is not None else None
        result.append((start_dt, end_dt))
    return result


def gap_matches_outage(gap_start: datetime, gap_end: datetime, outage_windows: list) -> bool:
    """
    True if [gap_start, gap_end] overlaps ANY logged outage window —
    i.e. this gap is a CONFIRMED real disconnect, not just a heuristic
    guess from sparse tick timestamps. An open-ended window
    (reconnect_dt=None — feed still down / never logged a reconnect)
    is treated as extending to "now" for this comparison.
    """
    for w_start, w_end in outage_windows:
        effective_end = w_end if w_end is not None else datetime.max.replace(tzinfo=w_start.tzinfo)
        if gap_start <= effective_end and gap_end >= w_start:
            return True
    return False


class GapDetector:
    """
    GapDetector — PURE LOGIC, NO DB / NO I/O
    ------------------------------------------
    • Knows the market-open-aligned bucket schedule for any TF
    • Diffs "what should exist" against "what we actually have"
    • Can derive a higher-TF candle from its constituent 1m candles
      (a self-contained, in-memory fallback — no external source needed)

    BackfillManager owns all DB connections / queries and calls into
    this class to figure out what's missing and to roll up 1m data.
    """

    # ─────────────────────────────────────────────
    # Expected bucket schedule
    # ─────────────────────────────────────────────

    def expected_buckets(self, start_ts: datetime, now: datetime, tf_seconds: int):
        """
        Every candle-open timestamp that SHOULD exist between start_ts and
        now, across all weekday trading sessions, for one timeframe.
        Excludes the still-forming candle, same as the aggregator does.
        """
        current_bucket = compute_bucket(now, tf_seconds)

        buckets = []
        day = start_ts.date()
        end_day = now.date()

        while day <= end_day:
            if is_trading_day(day):
                day_start = datetime.combine(day, MARKET_OPEN, tzinfo=tz_kolkata)
                day_end   = datetime.combine(day, MARKET_CLOSE, tzinfo=tz_kolkata)

                cur = day_start
                while cur < day_end:
                    if cur >= start_ts and cur < current_bucket:
                        buckets.append(cur)
                    cur += timedelta(seconds=tf_seconds)

            day += timedelta(days=1)

        return buckets

    # ─────────────────────────────────────────────
    # Diff expected vs. actual
    # ─────────────────────────────────────────────

    def find_missing(self, candles: pd.DataFrame, expected: list) -> list:
        """Sorted list of expected bucket timestamps not present in candles."""
        have = set(candles["timestamp"]) if candles is not None and not candles.empty else set()
        return sorted(b for b in expected if b not in have)

    # ─────────────────────────────────────────────
    # Derive higher-TF candles from finalized 1m data
    # ─────────────────────────────────────────────

    def derive_from_1m(self, base_1m: pd.DataFrame, missing_buckets: list, tf_seconds: int) -> pd.DataFrame:
        """
        Build a higher-TF candle from its constituent 1m candles.
        Only fills a bucket if ALL of its 1m sub-candles are present —
        a partial roll-up would silently understate the true high/low,
        so an incomplete bucket is left missing rather than guessed at.
        """
        empty = pd.DataFrame(columns=_CANDLE_COLUMNS)

        if base_1m is None or base_1m.empty or not missing_buckets:
            return empty

        lookup = base_1m.set_index("timestamp")
        n_sub  = tf_seconds // 60
        rows   = []

        for bucket in missing_buckets:
            sub_times = [bucket + timedelta(minutes=i) for i in range(n_sub)]
            if not all(t in lookup.index for t in sub_times):
                continue  # incomplete coverage — leave genuinely missing

            sub = lookup.loc[sub_times].sort_index()
            rows.append({
                "timestamp": bucket,
                "open":      float(sub.iloc[0]["open"]),
                "high":      float(sub["high"].max()),
                "low":       float(sub["low"].min()),
                "close":     float(sub.iloc[-1]["close"]),
                "volume":    float(sub["volume"].sum()),
            })

        return pd.DataFrame(rows) if rows else empty

    # ─────────────────────────────────────────────
    # Merge helper
    # ─────────────────────────────────────────────

    def merge_candles(self, candles: pd.DataFrame, extra: pd.DataFrame) -> pd.DataFrame:
        """Concat + de-dup (existing rows win) + re-sort by timestamp."""
        if extra is None or extra.empty:
            return candles
        if candles is None or candles.empty:
            candles = pd.DataFrame(columns=_CANDLE_COLUMNS)

        return (
            pd.concat([candles, extra], ignore_index=True)
            .drop_duplicates(subset="timestamp", keep="first")
            .sort_values("timestamp")
            .reset_index(drop=True)
        )
