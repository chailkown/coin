from collections import deque
from dataclasses import dataclass, field


TRADE_WINDOW = 256


@dataclass(slots=True)
class MarketState:
    latest: dict = field(default_factory=dict)
    trades: deque = field(default_factory=lambda: deque(maxlen=TRADE_WINDOW))
    trade_ids: set = field(default_factory=set)
    volume: float = 0.0
    buy_volume: float = 0.0
    turnover_krw: float = 0.0

    def update(self, kind, data):
        if kind == "trade":
            trade_id = data["sequential_id"]
            if trade_id in self.trade_ids:
                return False
            if len(self.trades) == self.trades.maxlen:
                old = self.trades.popleft()
                self.trade_ids.remove(old["sequential_id"])
                self.adjust_totals(old, -1)
            self.trades.append(data)
            self.trade_ids.add(trade_id)
            self.adjust_totals(data, 1)
        self.latest[kind] = data
        return True

    def adjust_totals(self, trade, direction):
        change = direction * trade["trade_volume"]
        self.volume += change
        self.turnover_krw += change * trade["trade_price"]
        if trade["ask_bid"] == "BID":
            self.buy_volume += change

    def trade_summary(self):
        buy_share = None
        if self.volume > 0:
            buy_share = min(1.0, max(0.0, self.buy_volume / self.volume))
        return {
            "trades": len(self.trades),
            "volume": round(self.volume, 8),
            "turnover_krw": round(self.turnover_krw, 4),
            "buy_volume_share": round(buy_share, 6) if buy_share is not None else None,
        }
