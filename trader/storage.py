import asyncio
from contextlib import asynccontextmanager, closing
import json
import sqlite3
from time import monotonic

from .news_events import initialize_events, record_observation


@asynccontextmanager
async def open_store(path):
    if path is None:
        yield None
        return
    store = MarketStore(path)
    await asyncio.to_thread(store.initialize)
    worker = asyncio.create_task(store.run())
    try:
        yield store
    finally:
        await store.queue.put(None)
        await worker


class MarketStore:
    def __init__(self, path):
        self.path = path
        self.queue = asyncio.Queue(maxsize=4096)
        self.last_minute = {}
        self.saved = 0
        self.news_saved = 0
        self.news_observations = 0
        self.event_versions = 0
        self.trades_saved = 0
        self.books_saved = 0
        self.dropped = 0
        self.batches = 0
        self.write_ms = 0.0
        self.error = None

    def initialize(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as db, db:
            mode = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            if mode != "wal":
                raise sqlite3.OperationalError(f"Expected WAL, got {mode}")
            db.execute("""
                CREATE TABLE IF NOT EXISTS ticker_samples (
                    market TEXT NOT NULL,
                    minute INTEGER NOT NULL,
                    exchange_ms INTEGER NOT NULL,
                    received_ms INTEGER NOT NULL,
                    price REAL NOT NULL,
                    volume_24h REAL NOT NULL,
                    market_state TEXT NOT NULL,
                    PRIMARY KEY (market, minute)
                ) WITHOUT ROWID
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS news_items (
                    source TEXT NOT NULL,
                    item_id TEXT NOT NULL,
                    url TEXT NOT NULL,
                    title TEXT NOT NULL,
                    description TEXT NOT NULL,
                    published_utc TEXT,
                    collected_ms INTEGER NOT NULL,
                    PRIMARY KEY (source, item_id)
                ) WITHOUT ROWID
            """)
            db.execute("BEGIN IMMEDIATE")
            initialize_events(db)
            db.execute("""
                CREATE TABLE IF NOT EXISTS reaction_trades (
                    market TEXT NOT NULL,
                    trade_id INTEGER NOT NULL,
                    exchange_ms INTEGER NOT NULL,
                    received_ms INTEGER NOT NULL,
                    price REAL NOT NULL,
                    volume REAL NOT NULL,
                    side TEXT NOT NULL,
                    PRIMARY KEY (market, trade_id)
                ) WITHOUT ROWID
            """)
            db.execute("""
                CREATE INDEX IF NOT EXISTS reaction_trades_time
                ON reaction_trades (market, received_ms)
            """)
            db.execute("""
                CREATE TABLE IF NOT EXISTS paper_books (
                    id INTEGER PRIMARY KEY,
                    market TEXT NOT NULL,
                    exchange_ms INTEGER NOT NULL,
                    received_ms INTEGER NOT NULL,
                    depth_json TEXT NOT NULL,
                    UNIQUE (market, exchange_ms, depth_json)
                )
            """)
            db.execute("""
                CREATE INDEX IF NOT EXISTS paper_books_time
                ON paper_books (market, received_ms)
            """)

    def offer(self, ticker):
        if ticker.get("stream_type") != "REALTIME":
            return
        market = ticker["code"]
        minute = ticker["received_at_ms"] // 60_000
        if minute <= self.last_minute.get(market, -1):
            return
        row = (market, minute, ticker["timestamp"], ticker["received_at_ms"],
               ticker["trade_price"], ticker["acc_trade_volume_24h"], ticker["market_state"])
        if self.enqueue("ticker", row):
            self.last_minute[market] = minute

    def offer_news(self, row):
        return self.enqueue("news", row)

    def offer_trade(self, trade):
        return self.enqueue("reaction_trade", (
            trade["code"], trade["sequential_id"], trade["trade_timestamp"],
            trade["received_at_ms"], trade["trade_price"], trade["trade_volume"], trade["ask_bid"],
        ))

    def offer_book(self, book):
        return self.enqueue("paper_book", (
            book["code"], book["timestamp"], book["received_at_ms"], book["orderbook_units"],
        ))

    def enqueue(self, kind, row):
        try:
            self.queue.put_nowait((kind, row))
        except asyncio.QueueFull:
            self.dropped += 1
            return False
        return True

    def write(self, rows):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            ticker_count = db.executemany("""
                INSERT INTO ticker_samples VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (market, minute) DO NOTHING
            """, (row for kind, row in rows if kind == "ticker")).rowcount
            news_rows = [row for kind, row in rows if kind == "news"]
            news_count = db.executemany("""
                INSERT INTO news_items VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (source, item_id) DO NOTHING
            """, news_rows).rowcount
            observations = versions = 0
            for row in news_rows:
                added, versioned = record_observation(db, row)
                observations += added
                versions += versioned
            trades = db.executemany("""
                INSERT INTO reaction_trades VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (market, trade_id) DO NOTHING
            """, (row for kind, row in rows if kind == "reaction_trade")).rowcount
            book_rows = (row for kind, row in rows if kind == "paper_book")
            books = db.executemany("""
                INSERT INTO paper_books (market, exchange_ms, received_ms, depth_json)
                VALUES (?, ?, ?, ?) ON CONFLICT (market, exchange_ms, depth_json) DO NOTHING
            """, ((market, exchange, received, json.dumps(depth, separators=(",", ":")))
                  for market, exchange, received, depth in book_rows)).rowcount
            return ticker_count, news_count, observations, versions, trades, books

    async def run(self):
        while (first := await self.queue.get()) is not None:
            batch = [first]
            stop = False
            try:
                async with asyncio.timeout(1):
                    while len(batch) < 256:
                        row = await self.queue.get()
                        if row is None:
                            stop = True
                            break
                        batch.append(row)
            except TimeoutError:
                pass
            started = monotonic()
            try:
                tickers, news, observations, versions, trades, books = await asyncio.to_thread(self.write, batch)
                self.saved += tickers
                self.news_saved += news
                self.news_observations += observations
                self.event_versions += versions
                self.trades_saved += trades
                self.books_saved += books
            except (sqlite3.Error, OSError, OverflowError) as error:
                self.error = str(error)
                self.dropped += len(batch)
            finally:
                self.batches += 1
                self.write_ms += (monotonic() - started) * 1000
            if stop:
                return

    def summary(self):
        return {
            "path": str(self.path),
            "rows_inserted": self.saved,
            "news_inserted": self.news_saved,
            "news_observations_inserted": self.news_observations,
            "event_versions_inserted": self.event_versions,
            "reaction_trades_inserted": self.trades_saved,
            "paper_books_inserted": self.books_saved,
            "dropped": self.dropped,
            "batches": self.batches,
            "write_ms": round(self.write_ms, 2),
            "error": self.error,
        }
