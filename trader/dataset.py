from collections import Counter
from contextlib import closing
from datetime import datetime
import json
import sqlite3
import sys

from .reaction import OFFSETS, measure_market


def timestamp(value):
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("시간 경계에는 Z 또는 UTC 오프셋이 필요합니다")
    return int(parsed.timestamp() * 1000)


def split_index(at, cutoffs):
    return sum(at >= cutoff for cutoff in cutoffs)


def write_rows(db, cutoffs, observed_until, stale_ms, label_bps, output):
    emitted = Counter(train=0, validation=0, test=0)
    skipped = Counter()
    rows = db.execute("""
        SELECT e.event_id, e.version, e.first_seen_ms, e.title, e.description,
               first.first_seen_ms, a.model, a.result_json
        FROM news_event_versions AS e
        JOIN news_event_versions AS first ON first.event_id = e.event_id AND first.version = 1
        LEFT JOIN event_analysis AS a ON a.event_id = e.event_id AND a.version = e.version
        ORDER BY e.first_seen_ms, e.event_id, e.version
    """)
    for event, version, collected, title, summary, first_seen, model, result_json in rows:
        index = split_index(collected, cutoffs)
        if split_index(first_seen, cutoffs) != index:
            skipped["event_crosses_split"] += 1
            continue
        label_until = collected + OFFSETS[-1] * 1000 + stale_ms
        if (index and collected - stale_ms < cutoffs[index - 1]) or (
            index < len(cutoffs) and label_until >= cutoffs[index]
        ):
            skipped["split_boundary"] += 1
            continue
        if observed_until is None or label_until > observed_until:
            skipped["observation_window_incomplete"] += 1
            continue
        if result_json is None:
            skipped["no_analysis"] += 1
            continue
        result = json.loads(result_json)
        if not result["coins"]:
            skipped["no_model_candidates"] += 1
            continue
        labels = {}
        for coin in result["coins"]:
            market = f"KRW-{coin}"
            reaction = measure_market(db, market, collected, stale_ms, label_bps, 0)
            price = reaction.get("prices_after_seconds", {}).get(str(OFFSETS[-1]))
            if price is None:
                skipped["market_missing_300s_price"] += 1
                continue
            move = (price / reaction["baseline_price"] - 1) * 10_000
            direction = (1 if move >= label_bps - 1e-9
                         else -1 if move <= -label_bps + 1e-9 else 0)
            labels[market] = {
                **reaction, "return_300s_bps": round(move, 6), "direction_300s": direction,
            }
        if not labels:
            skipped["no_observed_candidates"] += 1
            continue
        split = ("train", "validation", "test")[index]
        record = {
            "schema_version": 1, "split": split,
            "event_id": event, "event_version": version, "first_seen_ms": collected,
            "input": {"title": title, "rss_summary": summary},
            "model_output": {"model": model, "result": result},
            "market_labels": labels,
            "label_threshold_bps": label_bps,
        }
        print(json.dumps(record, ensure_ascii=False, allow_nan=False), file=output)
        emitted[split] += 1
    return {"emitted": dict(emitted), "skipped": dict(skipped), "observed_until_ms": observed_until}


def run_dataset(args):
    try:
        cutoffs = (timestamp(args.train_until), timestamp(args.validation_until))
        if cutoffs[0] >= cutoffs[1]:
            raise ValueError("학습 종료 시각은 검증 종료 시각보다 앞서야 합니다")
        requested_end = timestamp(args.observed_until) if args.observed_until else None
        with closing(sqlite3.connect(f"{args.db.resolve().as_uri()}?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            actual_end = db.execute("SELECT max(received_ms) FROM reaction_trades").fetchone()[0]
            end = min(requested_end, actual_end) if requested_end is not None and actual_end is not None else actual_end
            summary = write_rows(db, cutoffs, end, args.stale_seconds * 1000, args.label_bps, sys.stdout)
        print(json.dumps(summary, ensure_ascii=False), file=sys.stderr)
    except (OSError, sqlite3.Error, ValueError, KeyError, TypeError) as error:
        print(f"데이터셋 생성 실패: {error}", file=sys.stderr)
        return 1
    return 0
