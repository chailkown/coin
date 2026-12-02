from collections import Counter
import json
import re


SPLITS = ("train", "validation", "test")
DIRECTIONS = (-1, 0, 1)
POSITIVE = re.compile(r"\b(rate cut|cuts (?:interest )?rates|rate reduction|approves? (?:a |an |the )?(?:spot )?(?:bitcoin |ether )?etf|launches? trading)\b")
NEGATIVE = re.compile(r"\b(rate hike|raises? (?:interest )?rates|rate increase|rejects? (?:a |an |the )?(?:spot )?(?:bitcoin |ether )?etf|delist(?:s|ing)?|exploit|hack)\b")


def rules_direction(title):
    normalized = " ".join(title.casefold().split())
    return int(bool(POSITIVE.search(normalized))) - int(bool(NEGATIVE.search(normalized)))


def direction(value):
    if type(value) is not int or value not in DIRECTIONS:
        raise ValueError("방향은 -1, 0, 1 중 하나여야 합니다")
    return value


def tally(confusion):
    recall = {}
    for actual in DIRECTIONS:
        count = sum(confusion[actual, predicted] for predicted in DIRECTIONS)
        recall[str(actual)] = confusion[actual, actual] / count if count else None
    observed_recall = [value for value in recall.values() if value is not None]
    total = confusion.total()
    return {
        "accuracy": round(sum(confusion[value, value] for value in DIRECTIONS) / total, 6) if total else None,
        "balanced_accuracy_observed_classes": round(sum(observed_recall) / len(observed_recall), 6)
        if observed_recall else None,
        "recall": {key: round(value, 6) if value is not None else None for key, value in recall.items()},
        "confusion_actual_rows_predicted_columns": [
            [confusion[actual, predicted] for predicted in DIRECTIONS] for actual in DIRECTIONS
        ],
    }


def evaluate(lines, selected_split):
    event_splits = {}
    version_keys = set()
    split_times = {}
    versions = Counter({split: 0 for split in SPLITS})
    pairs = versions.copy()
    models = Counter()
    label_threshold = None
    methods = {method: Counter() for method in ("qwen", "headline_rules", "always_neutral")}
    for line_number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
            split = row["split"]
            event = row["event_id"]
            version = row["event_version"]
            at = row["first_seen_ms"]
            labels = row["market_labels"]
            if (row["schema_version"] != 1 or split not in SPLITS
                    or any(type(value) is not int or value <= 0 for value in (event, version, at))
                    or not isinstance(labels, dict) or not labels):
                raise ValueError("지원하지 않는 행 형식")
            if (event, version) in version_keys or event_splits.setdefault(event, split) != split:
                raise ValueError("중복 버전 또는 구간을 넘어간 사건")
            version_keys.add((event, version))
            start, end = split_times.get(split, (at, at))
            split_times[split] = min(start, at), max(end, at)
            versions[split] += 1
            pairs[split] += len(labels)
            if split != selected_split:
                continue
            threshold = row["label_threshold_bps"]
            if (type(threshold) is not int or threshold <= 0
                    or (label_threshold is not None and threshold != label_threshold)):
                raise ValueError("평가 구간의 방향 임계값이 올바르지 않거나 서로 다릅니다")
            label_threshold = threshold
            model = row["model_output"]
            rules = rules_direction(row["input"]["title"])
            prediction = direction(model["result"]["impact"])
            if not isinstance(model["model"], str) or not model["model"]:
                raise ValueError("모델 식별자가 없습니다")
            models[model["model"]] += len(labels)
            for label in labels.values():
                actual = direction(label["direction_300s"])
                methods["qwen"][actual, prediction] += 1
                methods["headline_rules"][actual, rules] += 1
                methods["always_neutral"][actual, 0] += 1
        except (AttributeError, KeyError, TypeError, ValueError) as error:
            raise ValueError(f"JSONL {line_number}행: {error}") from error
    previous_end = None
    for split in SPLITS:
        if split not in split_times:
            continue
        start, end = split_times[split]
        if previous_end is not None and start <= previous_end:
            raise ValueError("학습·검증·테스트 시각이 겹치거나 역순입니다")
        previous_end = end
    return {
        "status": "observed" if pairs[selected_split] else "insufficient_data",
        "evaluated_split": selected_split,
        "label_threshold_bps": label_threshold,
        "direction_values": list(DIRECTIONS),
        "event_versions_by_split": dict(versions),
        "event_market_pairs_by_split": dict(pairs),
        "evaluated_models": dict(models),
        "methods": {method: tally(confusion) for method, confusion in methods.items()},
    }


def run_evaluate(args):
    try:
        with args.dataset.open(encoding="utf-8-sig") as data:
            report = evaluate(data, args.split)
    except (OSError, ValueError) as error:
        print(f"기준선 비교 실패: {error}")
        return 1
    print(json.dumps(report, indent=2))
    return 0
