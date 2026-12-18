"""
Add candles to an existing 1m candle Parquet file (<DD-MM-YYYY>_candle1m.parquet) and
save it again with zstd compression.

append_candles(path, df) merges `df` (columns symbol, timestamp [epoch ms], open, high, low,
close, volume) into the file:
  * the file's own schema is kept exactly — column order, types, timestamp unit; columns the new
    rows don't have (the API returns only OHLCV) are left empty;
  * a (symbol, minute) already in the file is never replaced, and duplicates within `df` are dropped;
  * rows are sorted by (symbol, time);
  * the new file is written next to the original and swapped in atomically (os.replace), after a
    row-count check — an interrupted write leaves the original untouched.
"""

import os
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

TS_NAMES = ("ts_ms", "timestamp", "ts")
_UNIT_PER_MS = {"s": 0.001, "ms": 1, "us": 1_000, "ns": 1_000_000}


def _int_unit(values: np.ndarray) -> str:
    """Guess the epoch unit of an integer timestamp column from its magnitude."""
    if len(values) == 0:
        return "ms"
    top = int(np.max(np.abs(values)))
    if top >= 10 ** 17:
        return "ns"
    if top >= 10 ** 14:
        return "us"
    if top >= 10 ** 11:
        return "ms"
    return "s"


def _to_ms(series: pd.Series) -> np.ndarray:
    if pd.api.types.is_datetime64_any_dtype(series):
        s = series.dt.tz_convert("UTC").dt.tz_localize(None) if getattr(series.dt, "tz", None) is not None else series
        return s.astype("datetime64[ns]").astype("int64").to_numpy() // 1_000_000
    v = series.astype("int64").to_numpy()
    unit = _int_unit(v)
    if unit == "ms":
        return v
    if unit == "s":
        return v * 1000
    return v // int(_UNIT_PER_MS[unit])


def _ts_array(ms: np.ndarray, typ: pa.DataType) -> pa.Array:
    """Epoch-ms values -> an array of the FILE's timestamp column type."""
    ms = np.asarray(ms, dtype="int64")
    if pa.types.is_timestamp(typ):
        scaled = ms * int(_UNIT_PER_MS[typ.unit]) if typ.unit != "s" else ms // 1000
        return pa.array(scaled, type=pa.int64()).cast(typ)
    if pa.types.is_integer(typ):
        # the file's own unit is unknown here; callers pass `unit` via the existing data (see append_candles)
        return pa.array(ms, type=pa.int64()).cast(typ)
    raise ValueError(f"unsupported timestamp column type {typ}")


def append_candles(path, df: pd.DataFrame, compression: str = "zstd",
                   compression_level: Optional[int] = None) -> dict:
    """Merge `df` into the Parquet file at `path`. Returns {"added": n, "total": rows, "path": path}."""
    path = str(path)
    existing = pq.read_table(path)
    schema = existing.schema
    names = set(schema.names)
    ts_col = next((c for c in TS_NAMES if c in names), None)
    if ts_col is None or "symbol" not in names:
        raise ValueError(f"{os.path.basename(path)}: need a 'symbol' column and one of {TS_NAMES}; has {sorted(names)}")
    if df is None or df.empty:
        return {"added": 0, "total": existing.num_rows, "path": path}

    keys = existing.select(["symbol", ts_col]).to_pandas()
    ex_ms = _to_ms(keys[ts_col])
    have = set(zip(keys["symbol"].astype(str), (ex_ms // 60_000).tolist()))

    new = df.copy()
    new["symbol"] = new["symbol"].astype(str)
    new["timestamp"] = new["timestamp"].astype("int64")
    new["_min"] = new["timestamp"] // 60_000
    new = new.drop_duplicates(["symbol", "_min"], keep="last")
    new = new[[(s, m) not in have for s, m in zip(new["symbol"], new["_min"])]]
    if new.empty:
        return {"added": 0, "total": existing.num_rows, "path": path}

    ts_type = schema.field(ts_col).type
    if pa.types.is_integer(ts_type):
        unit = _int_unit(keys[ts_col].astype("int64").to_numpy()) if len(keys) else "ms"
        factor = {"s": 0.001, "ms": 1, "us": 1_000, "ns": 1_000_000}[unit]
    cols = []
    for field in schema:
        if field.name == "symbol":
            arr = pa.array(new["symbol"].tolist(), type=pa.string()).cast(field.type)
        elif field.name == ts_col:
            if pa.types.is_integer(field.type):
                vals = (new["timestamp"].to_numpy() * factor).astype("int64") if factor != 0.001 else new["timestamp"].to_numpy() // 1000
                arr = pa.array(vals, type=pa.int64()).cast(field.type)
            else:
                arr = _ts_array(new["timestamp"].to_numpy(), field.type)
        elif field.name in new.columns:
            arr = pa.array(new[field.name].to_numpy(), from_pandas=True).cast(field.type, safe=False)
        else:
            arr = pa.nulls(len(new), type=field.type)
        cols.append(arr)
    addition = pa.Table.from_arrays(cols, schema=schema)

    table = pa.concat_tables([existing, addition])
    try:
        table = table.sort_by([("symbol", "ascending"), (ts_col, "ascending")])
    except Exception:
        pass                                              # keep append order if the types won't sort

    tmp = f"{path}.tmp-{os.getpid()}"
    try:
        kw = {"compression": compression}
        if compression_level is not None:
            kw["compression_level"] = compression_level
        pq.write_table(table, tmp, **kw)
        if pq.read_metadata(tmp).num_rows != existing.num_rows + len(new):
            raise IOError("row count after write does not match — original file left untouched")
        os.replace(tmp, path)
    finally:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
    return {"added": int(len(new)), "total": int(table.num_rows), "path": path}
