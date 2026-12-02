from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import date, timedelta
from decimal import Decimal, DecimalException, ROUND_DOWN
from heapq import heappop, heappush
import json
import sqlite3


ZERO = Decimal(0)
MIN_KRW = Decimal(5000)
QUANTITY_STEP = Decimal("0.00000001")
DEFAULT_CASH = Decimal(100000)
DAY_MS = 86_400_000
KST_OFFSET_MS = 9 * 3_600_000
QUOTE_FRESH_MS = 2000
COMPARISON_TARGETS = (10, 20, 30, 50, 100)


@dataclass(frozen=True)
class RiskLimits:
    target_bps: Decimal | None = None
    stop_bps: Decimal | None = None
    daily_loss_krw: Decimal | None = None
    max_order_krw: Decimal = Decimal(10000)
    max_positions: int = 5
    max_exposure_krw: Decimal = Decimal(50000)


def kst_day(timestamp):
    return (timestamp + KST_OFFSET_MS) // DAY_MS


def number(value):
    result = Decimal(str(value))
    if not result.is_finite() or result < 0:
        raise ValueError("Expected a finite nonnegative number")
    return result


def parse_orders(data):
    if not isinstance(data, list):
        raise ValueError("Expected a JSON array of orders")
    orders = []
    for index, row in enumerate(data):
        at = row["at_ms"]
        market = row["market"]
        side = row["side"]
        if (type(at) is not int or not 0 < at < 10**14 or not isinstance(market, str)
                or not market.startswith("KRW-") or not market[4:].isalnum()
                or market != market.upper() or side not in ("buy", "sell")):
            raise ValueError(f"Invalid order at index {index}")
        amount = row.get("krw", 10000) if side == "buy" else row.get("quantity")
        orders.append((at, index, market, side, number(amount) if amount is not None else None))
    return sorted(orders)


def find_book(db, market, requested, latency, wait, end_ms):
    ready = requested + latency
    return db.execute("""
        SELECT id, received_ms, exchange_ms, depth_json FROM paper_books
        WHERE market = ? AND received_ms BETWEEN ? AND ?
          AND exchange_ms >= ? AND exchange_ms >= received_ms - ?
        ORDER BY received_ms, id LIMIT 1
    """, (market, ready, min(ready + wait, end_ms), requested, QUOTE_FRESH_MS)).fetchone()


def walk_book(depth, side, amount, used):
    prefix = "ask" if side == "buy" else "bid"
    buying = side == "buy"
    sizes = defaultdict(Decimal)
    for row in depth:
        sizes[row[f"{prefix}_price"]] += row[f"{prefix}_size"]
    levels = sorted(sizes.items(), reverse=not buying)
    best = levels[0][0]
    remaining = amount
    quantity = gross = ZERO
    for price, size in levels:
        available = max(ZERO, size - used[price])
        wanted = remaining / price if buying else remaining
        take = min(wanted, available).quantize(QUANTITY_STEP, rounding=ROUND_DOWN)
        if not take:
            continue
        value = take * price
        used[price] += take
        quantity += take
        gross += value
        remaining -= value if buying else take
        if remaining <= 0:
            break
    complete = remaining < (best * QUANTITY_STEP if buying else QUANTITY_STEP)
    return quantity, gross, best, complete


def replay(db, orders, fee, latency, wait, limits=RiskLimits(), end_ms=None):
    if end_ms is None:
        last_book = db.execute("SELECT max(received_ms) FROM paper_books").fetchone()[0]
        end_ms = max(last_book or 0, orders[-1][0] if orders else 0)
    if orders and orders[-1][0] > end_ms:
        raise ValueError("재생 종료 시각 이후의 주문이 있습니다")
    cash = DEFAULT_CASH
    reserved_cash = fees = ZERO
    holds = defaultdict(Decimal)
    basis = defaultdict(Decimal)
    realized = defaultdict(Decimal)
    halted_days = set()
    pending_buys = defaultdict(int)
    reserved_assets = defaultdict(Decimal)
    consumed = defaultdict(lambda: defaultdict(Decimal))
    outcomes = {}
    pending = []

    def settle(until):
        nonlocal cash, reserved_cash, fees
        while pending and pending[0][0] <= until:
            when, index, amount, book = heappop(pending)
            outcome = outcomes[index]
            market, side = outcome["market"], outcome["side"]
            buying = side == "buy"
            if buying:
                reserved_cash -= amount * (1 + fee)
                pending_buys[market] -= 1
                if kst_day(when) in halted_days:
                    outcome.update(status="rejected", reason="daily_loss_limit")
                    continue
            else:
                reserved_assets[market] -= amount
            if book is None:
                outcome.update(status="unfilled", reason="no_fresh_book")
                continue
            book_id, received, exchange, data = book
            depth = json.loads(data, parse_float=Decimal, parse_int=Decimal)
            if not buying and amount * max(level["bid_price"] for level in depth) < MIN_KRW:
                outcome.update(status="rejected", reason="below_minimum_krw")
                continue
            qty, gross, best, complete = walk_book(depth, side, amount, consumed[book_id, side])
            if not qty:
                outcome.update(status="unfilled", reason="no_available_depth")
                continue
            cost = gross * fee
            fees += cost
            cash += -(gross + cost) if buying else gross - cost
            if buying:
                basis[market] += gross + cost
            else:
                allocated = basis[market] if qty == holds[market] else basis[market] * qty / holds[market]
                basis[market] -= allocated
                profit = gross - cost - allocated
                day = kst_day(received)
                realized[day] += profit
                if limits.daily_loss_krw is not None and realized[day] <= -limits.daily_loss_krw:
                    halted_days.add(day)
                outcome["realized_pnl_krw"] = profit
            holds[market] += qty if buying else -qty
            average = gross / qty
            slippage = (average / best - 1) * (10000 if buying else -10000)
            outcome.update(status="filled" if complete else "partial",
                           fill_ms=received, book_exchange_ms=exchange,
                           quantity=qty, gross_krw=gross, fee_krw=cost,
                           average_price=average, depth_slippage_bps=slippage,
                           depth_slippage_krw=abs(gross - best * qty))

    def submit(at, index, market, side, amount, trigger=None):
        nonlocal reserved_cash
        outcome = outcomes[index] = {"order": index + 1, "at_ms": at, "market": market, "side": side}
        if trigger is not None:
            outcome["trigger"] = trigger
        if side == "buy":
            if amount is None or amount < MIN_KRW:
                outcome.update(status="rejected", reason="below_minimum_krw")
                return
            if amount > limits.max_order_krw:
                outcome.update(status="rejected", reason="max_order_krw")
                return
            if kst_day(at) in halted_days:
                outcome.update(status="rejected", reason="daily_loss_limit")
                return
            active = {coin for coin, qty in holds.items() if qty}
            active.update(coin for coin, count in pending_buys.items() if count)
            if market not in active and len(active) >= limits.max_positions:
                outcome.update(status="rejected", reason="max_positions")
                return
            debit = amount * (1 + fee)
            if sum(basis.values(), ZERO) + reserved_cash + debit > limits.max_exposure_krw * (1 + fee):
                outcome.update(status="rejected", reason="max_exposure_krw")
                return
            if debit > cash - reserved_cash:
                outcome.update(status="rejected", reason="insufficient_cash")
                return
            reserved_cash += debit
            pending_buys[market] += 1
        else:
            available = holds[market] - reserved_assets[market]
            amount = available if amount is None else amount
            if amount < QUANTITY_STEP or amount > available:
                outcome.update(status="rejected", reason="insufficient_asset")
                return
            if amount != amount.quantize(QUANTITY_STEP, rounding=ROUND_DOWN):
                outcome.update(status="rejected", reason="invalid_quantity_precision")
                return
            reserved_assets[market] += amount
        book = find_book(db, market, at, latency, wait, end_ms)
        if book is None and at + latency + wait > end_ms:
            outcome["window_truncated"] = True
        heappush(pending, (book[1] if book else at + latency + wait, index, amount, book))

    order_iter = iter(orders)
    order = next(order_iter, None)
    auto_index = len(orders)
    if order is not None and (limits.target_bps is not None or limits.stop_bps is not None):
        markets = sorted({row[2] for row in orders if row[3] == "buy"})
        if markets:
            placeholders = ",".join("?" for _ in markets)
            books = db.execute(f"""
                SELECT market, id, received_ms, depth_json FROM paper_books
                WHERE market IN ({placeholders}) AND received_ms BETWEEN ? AND ?
                  AND exchange_ms >= received_ms - ?
                ORDER BY received_ms, id
            """, (*markets, order[0], end_ms, QUOTE_FRESH_MS))
            for market, book_id, at, data in books:
                while order is not None and order[0] <= at:
                    settle(order[0])
                    submit(*order)
                    order = next(order_iter, None)
                settle(at)
                if not holds[market] or reserved_assets[market]:
                    continue
                depth = json.loads(data, parse_float=Decimal, parse_int=Decimal)
                used = defaultdict(Decimal, consumed.get((book_id, "sell"), {}))
                qty, gross, best, complete = walk_book(depth, "sell", holds[market], used)
                if not qty or holds[market] * best < MIN_KRW:
                    continue
                cost = basis[market] * qty / holds[market]
                net_bps = (gross * (1 - fee) / cost - 1) * 10000
                trigger = None
                if limits.stop_bps is not None and net_bps <= -limits.stop_bps:
                    trigger = "stop_loss"
                elif complete and limits.target_bps is not None and net_bps >= limits.target_bps:
                    trigger = "net_profit_target"
                if trigger is not None:
                    submit(at, auto_index, market, "sell", None, trigger)
                    outcomes[auto_index]["estimated_net_bps"] = net_bps
                    auto_index += 1
    while order is not None:
        settle(order[0])
        submit(*order)
        order = next(order_iter, None)
    settle(float("inf"))
    positions = {market: quantity for market, quantity in holds.items() if quantity}
    equity = cash
    unpriced = []
    for market, quantity in positions.items():
        book = db.execute("""
            SELECT id, depth_json FROM paper_books
            WHERE market = ? AND received_ms BETWEEN ? AND ? AND exchange_ms >= ?
            ORDER BY received_ms DESC, id DESC LIMIT 1
        """, (market, end_ms - QUOTE_FRESH_MS, end_ms, end_ms - QUOTE_FRESH_MS)).fetchone()
        if book is None:
            unpriced.append(market)
            continue
        book_id, data = book
        used = defaultdict(Decimal, consumed.get((book_id, "sell"), {}))
        depth = json.loads(data, parse_float=Decimal, parse_int=Decimal)
        _, gross, _, complete = walk_book(depth, "sell", quantity, used)
        if not complete or gross < MIN_KRW:
            unpriced.append(market)
            continue
        equity += gross * (1 - fee)
    return {
        "initial_krw": DEFAULT_CASH,
        "end_ms": end_ms,
        "cash_krw": cash,
        "final_net_pnl_krw": equity - DEFAULT_CASH if not unpriced else None,
        "unpriced_positions": sorted(unpriced),
        "fees_krw": fees,
        "realized_pnl_krw": sum(realized.values(), ZERO),
        "realized_pnl_by_kst_day": {
            (date(1970, 1, 1) + timedelta(days=day)).isoformat(): pnl
            for day, pnl in sorted(realized.items())
        },
        "positions": positions,
        "orders": [outcomes[index] for index in sorted(outcomes)],
    }


def summarize_run(report):
    orders = report["orders"]
    fills = sorted((order for order in orders if "fill_ms" in order),
                   key=lambda order: (order["fill_ms"], order["order"]))
    closes = [order["realized_pnl_krw"] for order in fills if order["side"] == "sell"]
    gains = [pnl for pnl in closes if pnl > 0]
    losses = [pnl for pnl in closes if pnl < 0]
    cumulative = peak = drawdown = ZERO
    for pnl in closes:
        cumulative += pnl
        peak = max(peak, cumulative)
        drawdown = max(drawdown, peak - cumulative)
    return {
        "orders": len(orders),
        "filled_buys": len(fills) - len(closes),
        "filled_sells": len(closes),
        "partial_fills": sum(order["status"] == "partial" for order in fills),
        "wins": len(gains),
        "losses": len(losses),
        "win_rate_pct": round(Decimal(len(gains)) * 100 / len(closes), 4) if closes else None,
        "average_win_krw": sum(gains, ZERO) / len(gains) if gains else None,
        "average_loss_krw": sum(losses, ZERO) / len(losses) if losses else None,
        "max_realized_drawdown_krw": drawdown,
        "fees_krw": report["fees_krw"],
        "depth_slippage_krw": sum((order["depth_slippage_krw"] for order in fills), ZERO),
        "realized_pnl_krw": report["realized_pnl_krw"],
        "final_net_pnl_krw": report["final_net_pnl_krw"],
        "open_positions": report["positions"],
        "unpriced_positions": report["unpriced_positions"],
    }


def run_paper(args):
    try:
        fee_bps = number(args.fee_bps)
        if fee_bps >= 10000:
            raise ValueError("수수료는 10,000bp 미만이어야 합니다")
        optional = [
            number(value) if value is not None else None
            for value in (args.target_bps, args.stop_bps, args.daily_loss_krw)
        ]
        maximum = number(args.max_order_krw)
        exposure = number(args.max_exposure_krw)
        if ZERO in optional or min(maximum, exposure) < MIN_KRW:
            raise ValueError("목표와 손실 한도는 양수, 주문·보유 한도는 5,000원 이상이어야 합니다")
        limits = RiskLimits(*optional, maximum, args.max_positions, exposure)
        orders = parse_orders(json.loads(args.orders.read_text(encoding="utf-8-sig"), parse_float=Decimal))
        if args.end_ms is not None and not 0 < args.end_ms < 10**14:
            raise ValueError("잘못된 재생 종료 시각")
        with closing(sqlite3.connect(f"{args.db.resolve().as_uri()}?mode=ro", uri=True)) as db:
            db.execute("BEGIN")
            if args.compare_targets:
                runs = []
                for target in COMPARISON_TARGETS:
                    result = replay(db, orders, fee_bps / 10000, args.delay_ms, args.wait_ms,
                                    replace(limits, target_bps=Decimal(target)), args.end_ms)
                    runs.append({"target_bps": target, **summarize_run(result)})
                report = {"end_ms": result["end_ms"], "strategies": runs}
            else:
                report = replay(db, orders, fee_bps / 10000, args.delay_ms, args.wait_ms, limits, args.end_ms)
                report["metrics"] = summarize_run(report)
        report.update(fee_bps=fee_bps, delay_ms=args.delay_ms, wait_ms=args.wait_ms,
                      target_bps=limits.target_bps, stop_bps=limits.stop_bps,
                      daily_loss_krw=limits.daily_loss_krw, max_order_krw=limits.max_order_krw,
                      max_exposure_krw=limits.max_exposure_krw, max_positions=limits.max_positions)
        print(json.dumps(report, default=lambda value: format(value, "f"), indent=2))
    except (OSError, sqlite3.Error, ValueError, DecimalException, KeyError, TypeError, AttributeError) as error:
        print(f"가상매매 재생 실패: {error}")
        return 1
    return 0
