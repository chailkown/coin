from contextlib import closing
from datetime import datetime
import json
import sqlite3


OFFSETS = (1, 3, 5, 10, 30, 60, 300)


def measure_market(db, market, anchor, stale_ms, threshold, impact):
    baseline = db.execute("""
        SELECT price, exchange_ms, received_ms FROM reaction_trades
        WHERE market = ? AND received_ms >= ? AND received_ms < ?
          AND exchange_ms >= ? AND exchange_ms < ?
        ORDER BY received_ms DESC, exchange_ms DESC, trade_id DESC LIMIT 1
    """, (market, anchor - stale_ms, anchor, anchor - stale_ms, anchor)).fetchone()
    if baseline is None:
        return {"status": "missing_baseline"}
    price = baseline[0]
    trades = db.execute("""
        SELECT price, exchange_ms, received_ms FROM reaction_trades
        WHERE market = ? AND received_ms BETWEEN ? AND ?
          AND exchange_ms >= ? AND exchange_ms >= received_ms - ?
        ORDER BY received_ms, exchange_ms, trade_id
    """, (market, anchor, anchor + OFFSETS[-1] * 1000, anchor, stale_ms))
    points = dict.fromkeys(str(offset) for offset in OFFSETS)
    offset_index = 0
    last = baseline
    first_cross = None
    high = low = count = 0
    for trade in trades:
        while offset_index < len(OFFSETS) and trade[2] > anchor + OFFSETS[offset_index] * 1000:
            offset = OFFSETS[offset_index]
            if count and anchor + offset * 1000 - last[1] <= stale_ms:
                points[str(offset)] = last[0]
            offset_index += 1
        change = (trade[0] / price - 1) * 10_000
        high, low = max(high, change), min(low, change)
        count += 1
        direction = change * impact if impact else abs(change)
        if first_cross is None and direction + 1e-9 >= threshold:
            first_cross = {"received_ms_after": trade[2] - anchor,
                           "exchange_ms_after": trade[1] - anchor,
                           "move_bps": round(change, 3)}
        last = trade
    coverage = last[2]
    horizon = anchor + OFFSETS[-1] * 1000
    if count and last[2] < horizon and horizon - last[1] <= stale_ms:
        trailing = db.execute("""
            SELECT received_ms FROM reaction_trades
            WHERE market = ? AND received_ms BETWEEN ? AND ?
              AND exchange_ms >= received_ms - ?
            ORDER BY received_ms LIMIT 1
        """, (market, horizon, horizon + stale_ms, stale_ms)).fetchone()
        if trailing is not None:
            coverage = trailing[0]
    # A later observation confirms coverage, but its price is never used for an earlier offset.
    while offset_index < len(OFFSETS) and count and anchor + OFFSETS[offset_index] * 1000 <= coverage:
        offset = OFFSETS[offset_index]
        if anchor + offset * 1000 - last[1] <= stale_ms:
            points[str(offset)] = last[0]
        offset_index += 1
    return {
        "status": "observed" if count else "missing_post_event_trades",
        "baseline_price": price,
        "prices_after_seconds": points,
        "observed_trades": count,
        "last_received_ms_after": last[2] - anchor if count else None,
        "max_rise_bps": round(high, 3) if count else None,
        "max_fall_bps": round(low, 3) if count else None,
        "first_cross": first_cross,
    }


def build_report(db, args):
    row = db.execute("""
        SELECT a.result_json, e.first_seen_ms, (
            SELECT min(o.published_utc) FROM news_observations AS o
            WHERE o.event_id = e.event_id AND o.version = e.version
        )
        FROM news_event_versions AS e
        JOIN event_analysis AS a USING (event_id, version)
        WHERE e.event_id = ? AND e.version = ?
    """, (args.event, args.version)).fetchone()
    if row is None:
        raise ValueError("Event version has no saved analysis")
    result, collected, published = row
    result = json.loads(result)
    use_published = bool(published) and args.version == 1
    anchor = int(datetime.fromisoformat(published).timestamp() * 1000) if use_published else collected
    markets = {
        f"KRW-{coin}": measure_market(
            db, f"KRW-{coin}", anchor, args.stale_seconds * 1000, args.bps, result["impact"],
        )
        for coin in result["coins"]
    }
    ranking = sorted(
        (name for name, market in markets.items() if market.get("first_cross")),
        key=lambda name: (markets[name]["first_cross"]["received_ms_after"], name),
    )
    first = markets[ranking[0]]["first_cross"]["received_ms_after"] if ranking else None
    status = "no_related_markets"
    if markets:
        status = ("observed" if any(item["status"] == "observed" for item in markets.values())
                  else "insufficient_trade_data")
    return {
        "event_id": args.event, "version": args.version,
        "status": status,
        "anchor_ms": anchor, "anchor_source": "publication" if use_published else "collection",
        "threshold_bps": args.bps, "impact": result["impact"],
        "markets": markets,
        "observed_order": [
            {"market": name, "lag_from_first_ms": markets[name]["first_cross"]["received_ms_after"] - first}
            for name in ranking
        ],
    }


def report_reaction(args):
    try:
        with closing(sqlite3.connect(f"{args.db.resolve().as_uri()}?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            report = build_report(db, args)
    except (OSError, sqlite3.Error, ValueError) as error:
        print(f"가격 반응 분석 실패: {error}")
        return 1
    print(json.dumps(report, indent=2))
    return 0
