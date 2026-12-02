import asyncio
from collections import Counter
from contextlib import asynccontextmanager, closing
import json
import sqlite3
from time import time_ns

import aiohttp


PRE_EVENT_MS = 10_000
CAPTURE_AFTER_MS = 310_000
MAX_PUBLICATION_AGE_MS = 360_000
MAX_EVENT_MARKETS = 20


def new_events(path, cursor):
    with closing(sqlite3.connect(path)) as db:
        return db.execute("""
            SELECT e.first_seen_ms, e.event_id, e.version, e.title, e.description
            FROM news_event_versions AS e
            WHERE (e.first_seen_ms, e.event_id, e.version) > (?, ?, ?)
              AND NOT EXISTS (
                  SELECT 1 FROM event_analysis AS a
                  WHERE a.event_id = e.event_id AND a.version = e.version
              )
              AND (e.version > 1 OR EXISTS (
                  SELECT 1 FROM news_observations AS o
                  WHERE o.event_id = e.event_id AND o.version = 1
                    AND unixepoch(o.published_utc) * 1000 BETWEEN
                        e.first_seen_ms - ? AND e.first_seen_ms + 1000
              ))
            ORDER BY e.first_seen_ms, e.event_id, e.version LIMIT 20
        """, (*cursor, MAX_PUBLICATION_AGE_MS)).fetchall()


class EventCapture:
    def __init__(self, store, states):
        self.store = store
        self.states = states
        self.until = {}
        self.stats = Counter()
        self.last_error = None

    def active(self, market, at):
        return self.until.get(market, 0) >= at

    def markets(self, at):
        self.until = {market: end for market, end in self.until.items() if end >= at}
        return set(self.until)

    def start(self, collected, coins, now):
        self.markets(now)
        end = collected + CAPTURE_AFTER_MS
        if now >= end:
            self.stats["expired_events"] += 1
            return
        for coin in coins:
            market = f"KRW-{coin}"
            if market not in self.until and len(self.until) >= MAX_EVENT_MARKETS:
                self.stats["skipped_market_capacity"] += 1
                continue
            self.until[market] = max(end, self.until.get(market, 0))
            self.stats["candidate_windows"] += 1
            state = self.states.get(market)
            if state is None:
                self.stats["windows_without_pre_event_trade"] += 1
                continue
            buffered = [trade for trade in state.trades
                        if trade["received_at_ms"] >= collected - PRE_EVENT_MS]
            if not any(trade["received_at_ms"] < collected for trade in buffered):
                self.stats["windows_without_pre_event_trade"] += 1
            for trade in buffered:
                self.stats["buffered_trades_queued"] += self.store.offer_trade(trade)


async def monitor(capture, port, get_markets, start_ms):
    from .analysis import analyze_event, initialize_analysis, save_result
    from .slm import local_model

    path = capture.store.path
    cursor = (start_ms - 1, 0, 0)
    initialized = False
    errors = (aiohttp.ClientError, OSError, sqlite3.Error, ValueError, KeyError, IndexError, TypeError)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
        while True:
            markets = get_markets()
            try:
                if markets:
                    if not initialized:
                        await asyncio.to_thread(initialize_analysis, path)
                        initialized = True
                    rows = await asyncio.to_thread(new_events, path, cursor)
                    if rows:
                        model = await local_model(session, port)
                        capture.last_error = None
                        symbols = {market.removeprefix("KRW-") for market in markets}
                        for collected, event, version, title, summary in rows:
                            if time_ns() // 1_000_000 >= collected + CAPTURE_AFTER_MS:
                                capture.stats["expired_events"] += 1
                                cursor = (collected, event, version)
                                continue
                            try:
                                result = await analyze_event(
                                    session, port, model, (event, version, title, summary), symbols,
                                )
                                capture.start(collected, json.loads(result[3])["coins"],
                                              time_ns() // 1_000_000)
                                capture.stats["results_saved"] += await asyncio.to_thread(
                                    save_result, path, result,
                                )
                            except errors as error:
                                capture.stats["analysis_errors"] += 1
                                capture.last_error = str(error) or type(error).__name__
                            cursor = (collected, event, version)
            except errors as error:
                capture.stats["monitor_errors"] += 1
                capture.last_error = str(error) or type(error).__name__
            await asyncio.sleep(2)


@asynccontextmanager
async def open_live_capture(store, states, port, get_markets, start_ms):
    capture = EventCapture(store, states) if port is not None else None
    task = asyncio.create_task(monitor(capture, port, get_markets, start_ms)) if capture else None
    try:
        yield capture
    finally:
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
