import asyncio
import json
import os
from datetime import timedelta
from typing import Awaitable, Callable, List, Optional

import websockets

from market_data import connection_log
from engine.event_bus import market_data_queue, depth_data_queue
from engine.market_time import now_kolkata, is_market_open

DEFAULT_WS_URL = "ws://127.0.0.1:8765"

# During market hours, a connection with no market_data for this long is
# treated as dead and rebuilt. The socket here goes to a LOCAL server, so
# it stays open (and answers pings) even when that server's own upstream
# broker feed has died — silence is the only symptom visible from here.
STALE_TIMEOUT_SECS = int(os.getenv("WS_STALE_TIMEOUT_SECS", "30"))
STALE_CHECK_SECS = 5


def _log_connected(conn_log_dir: str, mode_label: str) -> bool:
    """Log DAY_STARTED or RECONNECTED; True if it was a reconnect."""
    now = now_kolkata()
    is_reconnect = connection_log.has_event_today(
        conn_log_dir, "DAY_STARTED", now, mode=mode_label
    )
    event = "RECONNECTED" if is_reconnect else "DAY_STARTED"
    connection_log.log_event(conn_log_dir, event, now, mode=mode_label)
    return is_reconnect


async def websocket_client(
    ws_url: str | None,
    api_key: str,
    instruments: List[dict],
    mode: str,
    depth_levels: int = 5,
    conn_log_dir: Optional[str] = None,
    on_reconnect: Optional[Callable[[str, "datetime", "datetime"], Awaitable]] = None,
    background_tasks: Optional[set] = None,
):
    """
    WebSocket connection only:
    - authenticate
    - subscribe one mode per connection
    - forward incoming market_data packets to event_bus queue

    conn_log_dir: if set, DAY_STARTED / RECONNECTED / DISCONNECTED events are
    written to the connection log for this connection, tagged with this
    connection's own mode ("Quote" or "Depth") — both feeds pass this now,
    so BackfillManager can derive gap windows for either independently.

    on_reconnect: optional async callback, called (fire-and-forget, not
    awaited here — so a slow heal never blocks the live feed) as
    on_reconnect(mode_label, disconnect_dt, reconnect_dt) whenever market
    data resumes after a REAL mid-session drop or stall (never on the
    day's first connect — there's nothing to heal then, since nothing
    was ever missed).

    background_tasks: shared set the fire-and-forget heal task gets
    added to (see below for why). Optional only so this module still
    works standalone/in tests without engine_runtime.py wiring one up;
    production always passes one.
    """
    if not ws_url:
        ws_url = DEFAULT_WS_URL

    if not api_key:
        raise RuntimeError("API_KEY missing")

    mode_label = str(mode).strip().title()
    print(f"[WS] Connecting to {ws_url} | mode={mode_label}", flush=True)

    # Start of the current data gap: set on the first failure and kept
    # across repeated failed attempts, cleared only once market data is
    # actually flowing again (a successful connect alone proves nothing).
    gap_started_at = None
    # Wall-clock time of the last market_data packet on any connection.
    last_data_at = None

    while True:
        try:
            async with websockets.connect(ws_url) as ws:
                await ws.send(json.dumps({"action": "authenticate", "api_key": api_key}))
                print(f"[WS] Authentication sent | mode={mode_label}", flush=True)

                # With a gap pending, RECONNECTED waits for the first data
                # packet (see the read loop below).
                if conn_log_dir and gap_started_at is None:
                    _log_connected(conn_log_dir, mode_label)

                for inst in instruments:
                    payload = {
                        "action": "subscribe",
                        "exchange": inst["exchange"],
                        "symbol": inst["symbol"],
                        "mode": mode_label,
                    }
                    if mode_label == "Depth":
                        payload["depth"] = depth_levels
                    await ws.send(json.dumps(payload))

                # Log grouped subscription summary per exchange
                grouped = {}
                for inst in instruments:
                    ex = str(inst.get("exchange", "")).upper()
                    sym = str(inst.get("symbol", "")).upper()
                    if not ex or not sym:
                        continue
                    grouped.setdefault(ex, []).append(sym)

                for ex, symbols in grouped.items():
                    suffix = (
                        " (same universe as Quote)" if mode_label == "Depth" else ""
                    )
                    print(
                        f"[WS] Subscribed {mode_label} {ex}:{len(symbols)} symbols{suffix}",
                        flush=True,
                    )

                loop = asyncio.get_running_loop()
                last_rx_at = loop.time()

                # This connection is single-mode, so every tick it receives
                # goes to the same queue for the whole connection's lifetime.
                target_queue = depth_data_queue if mode_label == "Depth" else market_data_queue

                async def heartbeat():
                    while True:
                        await asyncio.sleep(60)
                        idle_sec = int(loop.time() - last_rx_at)
                        print(
                            f"[WS][HEARTBEAT] Connected | mode={mode_label} | idle={idle_sec}s | queue={target_queue.qsize()}",
                            flush=True,
                        )

                stale = False

                async def watchdog():
                    nonlocal stale
                    timeout = timedelta(seconds=STALE_TIMEOUT_SECS)
                    while True:
                        await asyncio.sleep(STALE_CHECK_SECS)
                        now = now_kolkata()
                        # The second check gives the feed a full timeout
                        # after the open before silence counts.
                        if not (is_market_open(now) and is_market_open(now - timeout)):
                            continue
                        if loop.time() - last_rx_at >= STALE_TIMEOUT_SECS:
                            stale = True
                            await ws.close()
                            return

                helpers = [
                    asyncio.create_task(heartbeat()),
                    asyncio.create_task(watchdog()),
                ]
                try:
                    async for message in ws:
                        try:
                            data = json.loads(message)
                        except json.JSONDecodeError:
                            continue

                        if data.get("type") == "market_data":
                            # Only market data counts as "alive" — acks and
                            # other control messages don't.
                            last_rx_at = loop.time()
                            last_data_at = now_kolkata()

                            if gap_started_at is not None:
                                if conn_log_dir:
                                    is_reconnect = _log_connected(conn_log_dir, mode_label)
                                    if is_reconnect and on_reconnect is not None:
                                        # Fire-and-forget so the heal never
                                        # blocks the live feed. The reference
                                        # kept in background_tasks lets
                                        # shutdown find and wait for it.
                                        heal_task = asyncio.create_task(
                                            on_reconnect(mode_label, gap_started_at, last_data_at)
                                        )
                                        if background_tasks is not None:
                                            background_tasks.add(heal_task)
                                            heal_task.add_done_callback(background_tasks.discard)
                                print(f"[WS] Data flowing again | mode={mode_label}", flush=True)
                                gap_started_at = None

                            data["_subscription_mode"] = mode_label
                            await target_queue.put(data)
                        elif data.get("status") == "error":
                            # A mid-session error — e.g. the broker session
                            # was invalidated after we'd already
                            # authenticated — is a real fault. Raising
                            # routes us into the except-Exception block
                            # below, which logs DISCONNECTED and retries.
                            raise RuntimeError(
                                f"server error message | mode={mode_label} data={data}"
                            )
                finally:
                    for t in helpers:
                        t.cancel()
                    await asyncio.gather(*helpers, return_exceptions=True)

                # A clean server-side close ends the loop without raising;
                # treat it like any other drop.
                if stale:
                    raise RuntimeError(f"no market data for {STALE_TIMEOUT_SECS}s")
                raise RuntimeError("connection closed by server")
        except asyncio.CancelledError:
            if conn_log_dir:
                connection_log.log_event(
                    conn_log_dir, "DISCONNECTED", now_kolkata(),
                    mode=mode_label, note="task cancelled (shutdown/session end)",
                )
            raise
        except Exception as exc:
            if gap_started_at is None:
                now = now_kolkata()
                # The gap began at the last packet received, not when the
                # failure was noticed (ignore a previous day's packet).
                if last_data_at is not None and last_data_at.date() == now.date():
                    gap_started_at = last_data_at
                else:
                    gap_started_at = now
                if conn_log_dir:
                    connection_log.log_event(
                        conn_log_dir, "DISCONNECTED", gap_started_at,
                        mode=mode_label, note=str(exc),
                    )
            print(f"[WS][ERROR] mode={mode_label} {exc}. Reconnecting in 2s...", flush=True)
            await asyncio.sleep(2)


async def run_market_data_feeds(
    api_key: str,
    instruments: List[dict],
    ws_url: str | None = None,
    conn_log_dir: Optional[str] = None,
    depth_levels: int = 5,
    on_reconnect: Optional[Callable[[str, "datetime", "datetime"], Awaitable]] = None,
    background_tasks: Optional[set] = None,
):
    """
    Single entry point that owns BOTH the Quote and Depth connections.

    - Quote connection: feeds market_data_queue, logs to conn_log_dir
      with mode="Quote".
    - Depth connection: feeds depth_data_queue, logs to conn_log_dir
      with mode="Depth" — same connection_log.db, distinguished by the
      `mode` column, so BackfillManager can derive gap windows for
      either feed independently (they can drop/reconnect at different
      times, unrelated to each other).

    on_reconnect: passed through to both connections unchanged — see
    websocket_client's docstring. Each connection calls it with its
    own mode_label, so a Quote reconnect only ever triggers a Quote
    heal and a Depth reconnect only ever triggers a Depth heal.

    background_tasks: shared set passed through to both connections
    unchanged, so a heal fired from either one lands in the SAME set
    engine_runtime.py watches at shutdown — see websocket_client's
    docstring for why this exists at all.

    Both connections retry independently forever (each has its own
    try/except + reconnect loop), so a Depth-side drop never affects
    the Quote side and vice versa. This coroutine itself only returns
    if both connections somehow return, which — by design — they don't.
    """
    await asyncio.gather(
        websocket_client(
            ws_url, api_key, instruments,
            mode="Quote",
            conn_log_dir=conn_log_dir,
            on_reconnect=on_reconnect,
            background_tasks=background_tasks,
        ),
        websocket_client(
            ws_url, api_key, instruments,
            mode="Depth",
            depth_levels=depth_levels,
            conn_log_dir=conn_log_dir,
            on_reconnect=on_reconnect,
            background_tasks=background_tasks,
        ),
    )
