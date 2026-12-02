import asyncio
from contextlib import asynccontextmanager
from datetime import UTC
from email.utils import parsedate_to_datetime
import ssl
from time import time_ns
from urllib.parse import urlsplit
from xml.etree import ElementTree

import aiohttp
import truststore


FEEDS = {
    "fed": ("https://www.federalreserve.gov/feeds/press_monetary.xml", 60),
    "ecb": ("https://www.ecb.europa.eu/rss/press.html", 120),
    "bls-cpi": ("https://www.bls.gov/feed/cpi.rss", 300),
}
MAX_FEED_BYTES = 2 * 1024 * 1024


def publication_time(raw):
    if not raw:
        return None
    try:
        published = parsedate_to_datetime(raw)
        if published.tzinfo is not None:
            return published.astimezone(UTC).isoformat()
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def parse_feed(source, data, collected_ms):
    channel = ElementTree.fromstring(data).find("channel")
    if channel is None:
        raise ValueError("RSS channel missing")
    rows = []
    skipped = 0
    for item in channel.findall("item"):
        title = item.findtext("title", "").strip()
        link = item.findtext("link", "").strip()
        try:
            url = urlsplit(link)
            valid_link = url.scheme in ("http", "https") and bool(url.hostname)
        except ValueError:
            valid_link = False
        if not title or not valid_link:
            skipped += 1
            continue
        raw = item.findtext("pubDate", "").strip()
        item_id = item.findtext("guid", "").strip() or f"{link}|{raw or title}"
        rows.append((source, item_id, link, title, item.findtext("description", ""),
                     publication_time(raw), collected_ms))
    return rows, skipped


async def poll_feed(session, store, source, url, interval, report, tls):
    headers = {}
    while True:
        try:
            async with session.get(url, headers={} if store.error else headers, ssl=tls) as response:
                if response.status == 304:
                    report["not_modified"] = report.get("not_modified", 0) + 1
                else:
                    response.raise_for_status()
                    data = bytearray()
                    async for chunk in response.content.iter_chunked(65536):
                        data.extend(chunk)
                        if len(data) > MAX_FEED_BYTES:
                            raise ValueError("RSS feed exceeds size limit")
                    collected_ms = time_ns() // 1_000_000
                    rows, skipped = await asyncio.to_thread(parse_feed, source, data, collected_ms)
                    accepted = sum(store.offer_news(row) for row in rows)
                    report["items"] = report.get("items", 0) + len(rows)
                    report["skipped"] = report.get("skipped", 0) + skipped
                    if accepted == len(rows):
                        headers = {
                            request: response.headers[header]
                            for header, request in (("ETag", "If-None-Match"),
                                                    ("Last-Modified", "If-Modified-Since"))
                            if header in response.headers
                        }
                report["last_error"] = None
        except (aiohttp.ClientError, TimeoutError, ValueError, ElementTree.ParseError) as error:
            report["failures"] = report.get("failures", 0) + 1
            report["last_error"] = str(error) or type(error).__name__
        await asyncio.sleep(interval)


@asynccontextmanager
async def open_news(session, store, sources):
    reports = {source: {} for source in sources}
    tls = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT) if reports else None
    tasks = [
        asyncio.create_task(poll_feed(session, store, source, *FEEDS[source], reports[source], tls))
        for source in reports
    ]
    try:
        yield reports
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
