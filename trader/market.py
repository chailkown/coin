import asyncio
from collections import Counter, deque
import json
from math import ceil, isfinite
from time import monotonic, process_time, time_ns
from uuid import uuid4

import aiohttp

from .live_events import open_live_capture
from .market_state import MarketState, TRADE_WINDOW
from .news import open_news
from .storage import open_store


BASE_URL = "https://api.upbit.com"
STREAM_URL = "wss://api.upbit.com/websocket/v1"


async def list_markets(session):
    async with session.get(f"{BASE_URL}/v1/market/all") as response:
        response.raise_for_status()
        return {row["market"] for row in await response.json()
                if row["market"].startswith("KRW-")}


def subscription(markets, books):
    request = [
        {"ticket": str(uuid4())},
        {"type": "ticker", "codes": sorted(markets)},
        {"type": "trade", "codes": sorted(markets), "is_only_realtime": True},
    ]
    if books:
        request.append({"type": "orderbook", "codes": sorted(books)})
    return request


def book_summary(data):
    top = data["orderbook_units"][0]
    bid = top["bid_price"]
    ask = top["ask_price"]
    return {
        "bid": bid,
        "ask": ask,
        "spread_bps": round((ask - bid) / ((ask + bid) / 2) * 10_000, 3),
        "bid_size": top["bid_size"],
        "ask_size": top["ask_size"],
        "exchange_timestamp_ms": data["timestamp"],
        "received_at_ms": data["received_at_ms"],
    }


def valid_numbers(data, fields):
    return all((type(value) is int and value >= 0)
               or (type(value) is float and isfinite(value) and value >= 0)
               for value in (data.get(field) for field in fields))


def valid_message(kind, data):
    timestamp = data.get("timestamp")
    if type(timestamp) is not int or timestamp <= 0:
        return False
    if kind == "ticker":
        state = data.get("market_state")
        return (isinstance(state, str) and bool(state.strip())
                and valid_numbers(data, ("trade_price", "acc_trade_volume_24h")))
    if kind == "trade":
        return (data.get("ask_bid") in ("ASK", "BID")
                and all(type(data.get(field)) is int and data[field] > 0
                        for field in ("trade_timestamp", "sequential_id"))
                and valid_numbers(data, ("trade_price", "trade_volume"))
                and data["trade_price"] > 0 and data["trade_volume"] > 0)
    units = data.get("orderbook_units")
    return (isinstance(units, list) and bool(units)
            and all(isinstance(unit, dict)
                    and valid_numbers(unit, ("ask_price", "bid_price", "ask_size", "bid_size"))
                    and unit["ask_price"] >= unit["bid_price"] > 0 for unit in units))


def latency_summary(samples):
    ordered = sorted(samples)
    return {
        "samples": len(ordered),
        "mean": round(sum(ordered) / len(ordered), 2),
        **{f"p{p}": ordered[ceil(p * len(ordered) / 100) - 1] for p in (50, 95, 99)},
    }


async def stream_market(args):
    counts = Counter()
    states = {}
    duplicate_trades = 0
    errors = Counter()
    lags = {kind: deque(maxlen=4096) for kind in ("ticker", "trade", "orderbook")}
    start = monotonic()
    start_ms = time_ns() // 1_000_000
    cpu_start = process_time()
    markets = set()
    books = set()
    capture = {code.upper() for code in args.capture_trades or ()}
    backoff = 1
    fatal = False
    async with (
        open_store(args.db) as store,
        aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session,
        open_news(session, store, args.news or ()) as news,
        open_live_capture(store, states, args.event_model_port, lambda: markets, start_ms) as live,
    ):
        try:
            async with asyncio.timeout(args.seconds):
                while True:
                    try:
                        if not markets:
                            available = await list_markets(session)
                            if not available:
                                raise ConnectionError("No KRW markets returned")
                            markets = {code.upper() for code in args.markets} if args.markets else available
                            books = {code.upper() for code in args.orderbooks} & markets
                            invalid = (markets | {code.upper() for code in args.orderbooks}) - available
                            invalid |= capture - markets
                            if invalid:
                                errors[f"Unknown KRW markets: {', '.join(sorted(invalid))}"] += 1
                                fatal = True
                                break
                        async with session.ws_connect(
                            STREAM_URL, heartbeat=25,
                            timeout=aiohttp.ClientWSTimeout(ws_receive=45, ws_close=2),
                        ) as ws:
                            subscribed_books = books | live.markets(time_ns() // 1_000_000) if live else books
                            await ws.send_json(subscription(markets, subscribed_books))
                            next_subscription = monotonic() + 2
                            async for message in ws:
                                received_at = time_ns() // 1_000_000
                                if live and monotonic() >= next_subscription:
                                    desired_books = books | live.markets(received_at)
                                    if desired_books != subscribed_books:
                                        await ws.send_json(subscription(markets, desired_books))
                                        subscribed_books = desired_books
                                        live.stats["subscription_updates"] += 1
                                    next_subscription = monotonic() + 2
                                if message.type not in (aiohttp.WSMsgType.BINARY, aiohttp.WSMsgType.TEXT):
                                    raise ConnectionError(str(ws.exception() or message.type))
                                try:
                                    data = json.loads(message.data)
                                except (ValueError, UnicodeError):
                                    errors["Invalid JSON"] += 1
                                    continue
                                if not isinstance(data, dict):
                                    errors["Invalid message shape"] += 1
                                    continue
                                if "error" in data:
                                    if isinstance(data["error"], dict) and data["error"].get("name") == "TOO_MANY_REQUEST":
                                        raise ConnectionError("TOO_MANY_REQUEST")
                                    errors[str(data["error"])] += 1
                                    fatal = True
                                    break
                                code, kind = data.get("code"), data.get("type")
                                if (not isinstance(code, str) or code not in markets
                                        or not isinstance(kind, str) or kind not in lags):
                                    errors["Unexpected message"] += 1
                                    continue
                                if kind == "orderbook" and code not in subscribed_books:
                                    continue
                                if not valid_message(kind, data):
                                    errors[f"Invalid {kind} fields"] += 1
                                    continue
                                data["received_at_ms"] = received_at
                                state = states.get(code)
                                if state is None:
                                    state = states[code] = MarketState()
                                if not state.update(kind, data):
                                    duplicate_trades += 1
                                    continue
                                counts[kind] += 1
                                if store is not None and kind == "ticker":
                                    store.offer(data)
                                event_capture = live is not None and live.active(code, received_at)
                                if kind == "trade" and (code in capture or event_capture):
                                    store.offer_trade(data)
                                if (kind == "orderbook" and data.get("stream_type") == "REALTIME"
                                        and (event_capture or (args.capture_books and code in books))):
                                    store.offer_book(data)
                                if data.get("stream_type") == "REALTIME":
                                    lags[kind].append(received_at - data["timestamp"])
                                backoff = 1
                            if fatal:
                                break
                            raise ConnectionError(f"WebSocket closed ({ws.close_code})")
                    except (aiohttp.ClientError, TimeoutError, OSError) as error:
                        errors[str(error) or type(error).__name__] += 1
                        states.clear()
                        if getattr(error, "status", None) == 418:
                            fatal = True
                            break
                        limited = getattr(error, "status", None) == 429 or str(error) == "TOO_MANY_REQUEST"
                        delay = max(backoff, 5) if limited else backoff
                        await asyncio.sleep(delay)
                        backoff = min(delay * 2, 30)
        except TimeoutError:
            pass
    elapsed = monotonic() - start
    best_quotes = {}
    trade_windows = {}
    for code in sorted(books):
        state = states.get(code)
        if state is None:
            continue
        trade_windows[code] = state.trade_summary()
        book = state.latest.get("orderbook")
        if book is None:
            continue
        try:
            best_quotes[code] = book_summary(book)
        except (KeyError, IndexError, TypeError, ZeroDivisionError):
            errors["Invalid orderbook fields"] += 1
    print(json.dumps({
        "elapsed_seconds": round(elapsed, 2),
        "cpu_seconds": round(process_time() - cpu_start, 3),
        "markets": len(markets),
        "markets_in_memory": len(states),
        "trade_window_capacity_per_market": TRADE_WINDOW,
        "buffered_trades": sum(len(state.trades) for state in states.values()),
        "duplicate_trades": duplicate_trades,
        "recent_trades": trade_windows,
        "orderbooks": sorted(books),
        "latest_best_quotes": best_quotes,
        "messages": counts,
        "receive_lag_ms": {kind: latency_summary(samples)
                           for kind, samples in lags.items() if samples},
        "messages_per_second": round(counts.total() / elapsed, 2),
        "errors": errors,
        "storage": store.summary() if store is not None else None,
        "captured_trade_markets": sorted(capture),
        "news": news,
        "event_capture": {**live.stats, "last_error": live.last_error} if live else None,
    }, indent=2, ensure_ascii=False))
    expected = ("ticker", "trade", "orderbook") if books else ("ticker", "trade")
    return int(fatal or books != best_quotes.keys()
               or any(counts[kind] == 0 for kind in expected)
               or any(report.get("last_error") or not report.get("items") for report in news.values())
               or (live is not None and bool(live.stats["analysis_errors"] or live.last_error))
               or (store is not None and store.dropped > 0))
