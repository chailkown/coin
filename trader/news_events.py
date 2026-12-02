from hashlib import sha256
from html.parser import HTMLParser
import json
import unicodedata


class FeedText(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)


def content_hash(title, description):
    parser = FeedText()
    parser.feed(description)
    parser.close()
    fields = (title, " ".join(parser.parts))
    cleaned = [" ".join(unicodedata.normalize("NFKC", field).casefold().split())
               for field in fields]
    return sha256(json.dumps(cleaned, ensure_ascii=False).encode()).hexdigest()


def initialize_events(db):
    db.execute("""
        CREATE TABLE IF NOT EXISTS news_event_versions (
            event_id INTEGER NOT NULL,
            version INTEGER NOT NULL,
            content_hash TEXT NOT NULL,
            title TEXT NOT NULL,
            description TEXT NOT NULL,
            first_seen_ms INTEGER NOT NULL,
            PRIMARY KEY (event_id, version),
            UNIQUE (event_id, content_hash)
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS news_observations (
            source TEXT NOT NULL,
            item_id TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            published_utc TEXT,
            collected_ms INTEGER NOT NULL,
            url TEXT NOT NULL,
            event_id INTEGER NOT NULL,
            version INTEGER NOT NULL,
            PRIMARY KEY (source, item_id, content_hash)
        ) WITHOUT ROWID
    """)
    db.execute("""
        CREATE INDEX IF NOT EXISTS news_observations_match
        ON news_observations (content_hash, published_utc)
        WHERE published_utc IS NOT NULL
    """)
    db.execute("""
        CREATE INDEX IF NOT EXISTS news_event_first_seen
        ON news_event_versions (first_seen_ms, event_id, version)
    """)
    db.execute("""
        CREATE INDEX IF NOT EXISTS news_observations_event
        ON news_observations (event_id, version, published_utc)
    """)
    rows = db.execute("""
        SELECT source, item_id, url, title, description, published_utc, collected_ms
        FROM news_items AS item
        WHERE NOT EXISTS (
            SELECT 1 FROM news_observations
            WHERE source = item.source AND item_id = item.item_id
        )
        ORDER BY collected_ms, source, item_id
    """)
    for row in rows:
        record_observation(db, row)


def record_observation(db, row):
    source, item_id, url, title, description, published, collected = row
    digest = content_hash(title, description)
    if db.execute("""
        SELECT 1 FROM news_observations
        WHERE source = ? AND item_id = ? AND content_hash = ?
    """, (source, item_id, digest)).fetchone():
        return 0, 0

    existing = db.execute("""
        SELECT event_id FROM news_observations
        WHERE source = ? AND item_id = ? LIMIT 1
    """, (source, item_id)).fetchone()
    if existing is None and published is not None:
        existing = db.execute("""
            SELECT event_id FROM news_observations
            WHERE content_hash = ? AND published_utc = ?
            ORDER BY event_id LIMIT 1
        """, (digest, published)).fetchone()

    event_id = existing[0] if existing else db.execute("""
        SELECT coalesce(max(event_id), 0) + 1 FROM news_event_versions
    """).fetchone()[0]
    version = db.execute("""
        SELECT version FROM news_event_versions WHERE event_id = ? AND content_hash = ?
    """, (event_id, digest)).fetchone()
    if version is None:
        number = db.execute("""
            SELECT coalesce(max(version), 0) + 1 FROM news_event_versions WHERE event_id = ?
        """, (event_id,)).fetchone()[0]
        db.execute("""
            INSERT INTO news_event_versions VALUES (?, ?, ?, ?, ?, ?)
        """, (event_id, number, digest, title, description, collected))
    else:
        number = version[0]
    db.execute("""
        INSERT INTO news_observations VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (source, item_id, digest, published, collected, url, event_id, number))
    return 1, int(version is None)
