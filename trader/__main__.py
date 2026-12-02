import argparse
import asyncio
from contextlib import closing
import importlib.util
import json
from pathlib import Path
import platform
import shutil
import sqlite3
import subprocess
import sys
import tempfile


def doctor():
    root = Path(__file__).resolve().parent.parent
    report = {
        "os": platform.platform(),
        "python": platform.python_version(),
        "python_executable": sys.executable,
        "sqlite": sqlite3.sqlite_version,
        "aiohttp_installed": importlib.util.find_spec("aiohttp") is not None,
        "llama_server": shutil.which("llama-server"),
    }
    sqlite_ok = False
    try:
        report["disk_free_bytes"] = shutil.disk_usage(root).free
        with tempfile.TemporaryDirectory(prefix=".doctor-", dir=root) as work:
            with closing(sqlite3.connect(Path(work) / "probe.sqlite3")) as db:
                report["sqlite_journal_mode"] = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
                db.execute("CREATE TABLE probe (value INTEGER)")
                db.execute("INSERT INTO probe VALUES (1)")
                db.commit()
                sqlite_ok = (
                    report["sqlite_journal_mode"] == "wal"
                    and db.execute("SELECT value FROM probe").fetchone() == (1,)
                )
    except (OSError, sqlite3.Error) as error:
        report["storage_error"] = str(error)

    nvidia_smi = shutil.which("nvidia-smi")
    if nvidia_smi:
        try:
            result = subprocess.run(
                [nvidia_smi, "--query-gpu=name,memory.total,driver_version",
                 "--format=csv,noheader"],
                capture_output=True, text=True, timeout=5, check=True,
            )
            report["nvidia_gpu"] = result.stdout.splitlines()
        except (OSError, subprocess.SubprocessError) as error:
            report["nvidia_probe_error"] = str(error)
    else:
        report["nvidia_probe_error"] = "nvidia-smi not found on PATH"

    report["core_ready"] = sys.version_info >= (3, 11) and sqlite_ok
    print(json.dumps(report, indent=2))
    return 0 if report["core_ready"] else 1


def main():
    parser = argparse.ArgumentParser(description="로컬 시장조사 기반 가상매매 도구")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("doctor", help="실행 환경과 SQLite WAL 확인")
    slm = commands.add_parser("slm-bench", help="로컬 llama.cpp 추론 속도 측정")
    slm.add_argument("--port", type=int, default=8080)
    slm.add_argument("--runs", type=int, default=5)
    slm.add_argument("--timeout", type=int, default=120, help="요청별 제한 시간(초)")
    analyze = commands.add_parser("analyze", help="저장된 사건을 로컬 SLM으로 분석")
    analyze.add_argument("--db", type=Path, required=True)
    analyze.add_argument("--port", type=int, default=18080)
    analyze.add_argument("--limit", type=int, default=5)
    analyze.add_argument("--timeout", type=int, default=120)
    reaction = commands.add_parser("reaction", help="사건 전후 체결과 종목별 시차 측정")
    reaction.add_argument("--db", type=Path, required=True)
    reaction.add_argument("--event", type=int, required=True)
    reaction.add_argument("--version", type=int, default=1)
    reaction.add_argument("--bps", type=int, default=20, help="가격 반응 임계값(bp)")
    reaction.add_argument("--stale-seconds", type=int, default=10)
    dataset = commands.add_parser("dataset", help="사건과 시장 반응을 시간순 JSONL로 내보내기")
    dataset.add_argument("--db", type=Path, required=True)
    dataset.add_argument("--train-until", required=True, help="검증 구간 시작 시각(ISO 8601)")
    dataset.add_argument("--validation-until", required=True, help="테스트 구간 시작 시각(ISO 8601)")
    dataset.add_argument("--observed-until", help="시장 관측 종료 시각(ISO 8601)")
    dataset.add_argument("--stale-seconds", type=int, default=10)
    dataset.add_argument("--label-bps", type=int, default=20)
    evaluate = commands.add_parser("evaluate", help="Qwen 방향과 비-SLM 기준선 비교")
    evaluate.add_argument("--dataset", type=Path, required=True)
    evaluate.add_argument("--split", choices=["validation", "test"], default="validation")
    paper = commands.add_parser("paper", help="기록된 호가로 가상 주문 재생")
    paper.add_argument("--db", type=Path, required=True)
    paper.add_argument("--orders", type=Path, required=True)
    paper.add_argument("--fee-bps", required=True)
    paper.add_argument("--delay-ms", type=int, default=250)
    paper.add_argument("--wait-ms", type=int, default=2000)
    paper.add_argument("--target-bps", help="가상 자동 청산 목표 순수익률(bp)")
    paper.add_argument("--compare-targets", action="store_true", help="10·20·30·50·100bp 목표를 독립 원장으로 비교")
    paper.add_argument("--end-ms", type=int, help="재생 종료 시각(UTC 유닉스 밀리초)")
    paper.add_argument("--stop-bps", help="가상 자동 청산 손실 한도(bp)")
    paper.add_argument("--daily-loss-krw", help="일일 실현 손실 한도(원)")
    paper.add_argument("--max-order-krw", default="10000")
    paper.add_argument("--max-exposure-krw", default="50000")
    paper.add_argument("--max-positions", type=int, default=5)
    stream = commands.add_parser("stream", help="업비트 공개 KRW 시세 수신")
    stream.add_argument("--markets", nargs="+", help="생략하면 전체 KRW 마켓")
    stream.add_argument("--orderbooks", nargs="+", default=["KRW-BTC", "KRW-ETH"],
                        help="상세 호가를 구독할 마켓")
    stream.add_argument("--seconds", type=int, default=30, help="수신 시간(초)")
    stream.add_argument("--db", type=Path, help="분 단위 현재가 표본을 저장할 SQLite 경로")
    stream.add_argument("--capture-trades", nargs="+", help="원본 체결을 저장할 KRW 마켓")
    stream.add_argument("--capture-books", action="store_true", help="상세 대상의 실시간 호가 저장")
    stream.add_argument("--event-model-port", type=int, help="사건 자동 수집에 사용할 로컬 SLM 포트")
    stream.add_argument("--news", nargs="+", choices=["fed", "ecb", "bls-cpi"],
                        help="시세와 함께 수집할 공식 RSS 출처")
    args = parser.parse_args()
    if args.command == "doctor":
        return doctor()
    if args.command == "evaluate":
        from .evaluate import run_evaluate
        return run_evaluate(args)
    if args.command == "dataset":
        if min(args.stale_seconds, args.label_bps) <= 0:
            parser.error("신선도 한도와 가격 반응 임계값은 양수여야 합니다")
        from .dataset import run_dataset
        return run_dataset(args)
    if args.command == "paper":
        if args.delay_ms < 0 or args.wait_ms < 0 or args.max_positions <= 0:
            parser.error("지연·대기는 0 이상, 최대 보유 종목 수는 양수여야 합니다")
        if args.compare_targets and args.target_bps is not None:
            parser.error("--compare-targets와 --target-bps는 함께 사용할 수 없습니다")
        from .paper import run_paper
        return run_paper(args)
    if args.command == "reaction":
        if min(args.event, args.version, args.bps, args.stale_seconds) <= 0:
            parser.error("사건, 버전, 임계값과 신선도는 양수여야 합니다")
        from .reaction import report_reaction
        return report_reaction(args)
    if args.command == "slm-bench":
        if not 1 <= args.port <= 65535 or args.runs <= 0 or args.timeout <= 0:
            parser.error("SLM 포트는 1~65535, 실행 횟수와 제한 시간은 양수여야 합니다")
        try:
            from .slm import run_benchmark
        except ModuleNotFoundError as error:
            if error.name != "aiohttp":
                raise
            parser.exit(1, "의존성 설치 필요: python -m pip install -r requirements.txt\n")
        return run_benchmark(args)
    if args.command == "analyze":
        if not 1 <= args.port <= 65535 or args.limit <= 0 or args.timeout <= 0:
            parser.error("SLM 포트는 1~65535, 건수와 제한 시간은 양수여야 합니다")
        try:
            from .analysis import run_analysis
        except ModuleNotFoundError as error:
            if error.name not in ("aiohttp", "truststore"):
                raise
            parser.exit(1, "의존성 설치 필요: python -m pip install -r requirements.txt\n")
        return run_analysis(args)
    if args.seconds <= 0:
        parser.error("--seconds는 양수여야 합니다")
    if (args.news or args.capture_trades or args.capture_books) and args.db is None:
        parser.error("뉴스·체결·호가 저장 옵션에는 --db가 필요합니다")
    if args.event_model_port is not None and (
        not 1 <= args.event_model_port <= 65535 or args.db is None or not args.news
    ):
        parser.error("사건 자동 수집에는 1~65535 포트와 --db 및 --news가 필요합니다")
    try:
        from .market import stream_market
    except ModuleNotFoundError as error:
        if error.name not in ("aiohttp", "truststore"):
            raise
        parser.exit(1, "의존성 설치 필요: python -m pip install -r requirements.txt\n")
    try:
        return asyncio.run(stream_market(args))
    except KeyboardInterrupt:
        return 130
    except (OSError, sqlite3.Error) as error:
        parser.exit(1, f"저장 오류: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
