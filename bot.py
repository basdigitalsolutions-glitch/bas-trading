"""BAS Trading - paper-trading agent team on live crypto + global stock/ETF prices.

Six agents run in a loop:
  SCANNER    finds breakouts (price over 20-bar high on a volume spike)
  RISK CHECK filters closed markets, thin volume, wild volatility, overlap
  SIZER      risks a fixed % of equity per trade, capped per position
  EXECUTOR   simulates fills with fees + slippage, manages exits
  LOGGER     writes every decision with a reason
  EQUITY     marks to market, enforces the daily loss stop

No real money is ever used. Prices are live from Coinbase (crypto) and
Yahoo Finance (stocks/ETFs).
"""
from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import requests

TZ = ZoneInfo("America/Toronto")
STATE_FILE = os.environ.get("STATE_FILE", "state.json")

# ---------------------------------------------------------------- settings
START_BALANCE = float(os.environ.get("START_BALANCE", "141"))   # CAD
RISK_PER_TRADE = float(os.environ.get("RISK_PER_TRADE", "0.01"))  # 1% of equity at risk
MAX_POSITION = float(os.environ.get("MAX_POSITION", "0.25"))      # max 25% of equity per position
MAX_POSITIONS = int(os.environ.get("MAX_POSITIONS", "5"))
def _loss_stop(raw: str) -> float:
    """Daily loss stop as a fraction (0.20 = -20%). Accepts "20" or "20%" as 20%.
    Anything that isn't a loss between 0% and 100% falls back to 20%, so a bad
    setting (e.g. 0) can't halt the bot before it has lost anything."""
    try:
        v = float(str(raw).strip().rstrip("%"))
    except ValueError:
        return 0.20
    if 1 <= v < 100:
        v /= 100
    return v if 0 < v < 1 else 0.20


DAILY_LOSS_STOP = _loss_stop(os.environ.get("DAILY_LOSS_STOP", "0.20"))  # pause after -20% in a day
LOOP_SECONDS = int(os.environ.get("LOOP_SECONDS", "60"))
STOCK_EVERY = int(os.environ.get("STOCK_EVERY", "300"))            # stocks refresh every 5 min

# fee = commission/spread per side, slip = slippage per side
COSTS = {
    "crypto": {"fee": 0.006, "slip": 0.001},   # Coinbase-like taker fee
    "stock": {"fee": 0.0, "slip": 0.0005},
    "usd_fx": 0.015,                            # Wealthsimple-style FX on USD stocks, per side
}

CRYPTO = ["BTC-USD", "ETH-USD", "SOL-USD", "XRP-USD", "DOGE-USD",
          "AVAX-USD", "LINK-USD", "ADA-USD", "SUI-USD", "PEPE-USD"]

# symbol -> (overlap group, currency). Same group = never held together.
STOCKS = {
    "SPY": ("us-large", "USD"), "VFV.TO": ("us-large", "CAD"), "XEQT.TO": ("global", "CAD"),
    "QQQ": ("us-tech", "USD"), "XQQ.TO": ("us-tech", "CAD"),
    "XIC.TO": ("canada", "CAD"), "RY.TO": ("cdn-bank", "CAD"), "SHOP.TO": ("shop", "CAD"),
    # developed markets ex-North America (one at a time; Japan/Germany are inside them)
    "XEF.TO": ("developed", "CAD"), "VIU.TO": ("developed", "CAD"), "ZEA.TO": ("developed", "CAD"),
    "EWJ": ("developed", "USD"), "EWG": ("developed", "USD"),
    # emerging markets (one at a time; India is inside them)
    "XEC.TO": ("emerging", "CAD"), "VEE.TO": ("emerging", "CAD"), "ZEM.TO": ("emerging", "CAD"),
    "EEM": ("emerging", "USD"), "INDA": ("emerging", "USD"),
    "GLD": ("gold", "USD"),
    "NVDA": ("nvda", "USD"), "AAPL": ("aapl", "USD"), "MSFT": ("msft", "USD"),
    "ASML": ("semis-eu", "USD"), "TSM": ("semis-asia", "USD"),
}
CRYPTO_GROUP = {"BTC-USD": "btc", "ETH-USD": "eth"}  # others: own group


def now() -> datetime:
    return datetime.now(TZ)


# ---------------------------------------------------------------- data
class Market:
    def __init__(self):
        self.bars: dict[str, list[dict]] = {}   # symbol -> bars oldest..newest
        self.kind: dict[str, str] = {}
        self.usdcad = 1.37
        self._last_stock = 0.0
        self.errors: list[str] = []
        self.s = requests.Session()
        self.s.headers["User-Agent"] = "BAS-Trading/1.0"

    def refresh(self):
        self.errors = []
        for sym in CRYPTO:
            try:
                r = self.s.get(f"https://api.exchange.coinbase.com/products/{sym}/candles",
                               params={"granularity": 900}, timeout=10)
                r.raise_for_status()
                rows = sorted(r.json())  # [time, low, high, open, close, volume]
                self.bars[sym] = [{"t": x[0], "l": x[1], "h": x[2], "o": x[3], "c": x[4], "v": x[5]}
                                  for x in rows]
                self.kind[sym] = "crypto"
            except Exception as e:  # keep running on any single failure
                self.errors.append(f"{sym}: {e}")
        if time.time() - self._last_stock >= STOCK_EVERY:
            self._refresh_stocks()

    def _refresh_stocks(self):
        try:
            import yfinance as yf
            tickers = list(STOCKS) + ["CAD=X"]
            df = yf.download(tickers, period="5d", interval="15m", group_by="ticker",
                             progress=False, threads=True, auto_adjust=False)
            for sym in tickers:
                try:
                    d = df[sym].dropna()
                except KeyError:
                    continue
                if d.empty:
                    continue
                bars = [{"t": int(ts.timestamp()), "o": float(r.Open), "h": float(r.High),
                         "l": float(r.Low), "c": float(r.Close), "v": float(r.Volume)}
                        for ts, r in d.iterrows()]
                if sym == "CAD=X":
                    self.usdcad = bars[-1]["c"]
                else:
                    self.bars[sym] = bars
                    self.kind[sym] = "stock"
            self._last_stock = time.time()
        except Exception as e:
            self.errors.append(f"stocks: {e}")

    def price(self, sym):
        b = self.bars.get(sym)
        return b[-1]["c"] if b else None

    def currency(self, sym):
        return "CAD" if STOCKS.get(sym, ("", "USD"))[1] == "CAD" else "USD"

    def to_cad(self, sym, amount):
        return amount if self.currency(sym) == "CAD" else amount * self.usdcad


def atr(bars, n=14):
    trs = []
    for i in range(1, len(bars)):
        h, l, pc = bars[i]["h"], bars[i]["l"], bars[i - 1]["c"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    trs = trs[-n:]
    return sum(trs) / len(trs) if trs else 0.0


# ---------------------------------------------------------------- bot
class Bot:
    AGENTS = ["scanner", "risk", "sizer", "executor", "logger", "equity"]

    def __init__(self, market: Market | None = None):
        self.m = market or Market()
        self.lock = threading.Lock()
        self.st = self._load()

    # ---- persistence
    def _fresh(self):
        t = now()
        return {
            "started_at": t.isoformat(), "start_balance": START_BALANCE, "cash": START_BALANCE,
            "positions": {}, "trades": [], "log": [], "curve": [[int(t.timestamp()), START_BALANCE]],
            "day": t.date().isoformat(), "day_start_equity": START_BALANCE,
            "halted_until": None, "paused": False, "flow": [], "last_trade": None,
            "agents": {a: "starting" for a in self.AGENTS}, "counts": {"filtered": 0, "skipped": 0},
        }

    def _load(self):
        try:
            with open(STATE_FILE) as f:
                return json.load(f)
        except Exception:
            return self._fresh()

    def save(self):
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.st, f)
        os.replace(tmp, STATE_FILE)

    def reset(self):
        with self.lock:
            self.st = self._fresh()
            self.save()

    # ---- helpers
    def log(self, kind, sym, msg, reason=""):
        e = {"ts": now().strftime("%m-%d %H:%M"), "kind": kind, "sym": sym, "msg": msg, "reason": reason}
        self.st["log"].append(e)
        self.st["log"] = self.st["log"][-400:]
        self.st["agents"]["logger"] = f"line #{len(self.st['trades']) + len(self.st['log'])}"

    def flow(self, sym, tag):
        self.st["flow"] = ([{"sym": sym, "tag": tag}] + [f for f in self.st["flow"] if f["sym"] != sym])[:8]

    def equity(self):
        eq = self.st["cash"]
        for sym, p in self.st["positions"].items():
            px = self.m.price(sym) or p["entry"]
            eq += self.m.to_cad(sym, px * p["qty"]) * (1 - self._exit_cost(sym))
        return eq

    def _exit_cost(self, sym):
        k = self.m.kind.get(sym, "crypto")
        c = COSTS[k]["fee"] + COSTS[k]["slip"]
        if k == "stock" and self.m.currency(sym) == "USD":
            c += COSTS["usd_fx"]
        return c

    def group(self, sym):
        if sym in STOCKS:
            return STOCKS[sym][0]
        return CRYPTO_GROUP.get(sym, sym)

    # ---- one cycle
    def step(self):
        self.m.refresh()          # network calls happen outside the lock
        with self.lock:
            st = self.st
            self._roll_day()
            self._manage_exits()
            eq = self.equity()
            self._daily_stop(eq)
            if not st["paused"] and not self._halted():
                self._scan_and_enter(eq)
            elif st["paused"]:
                st["agents"]["scanner"] = "paused by you"
            eq = self.equity()
            t = int(time.time())
            if t - st["curve"][-1][0] >= 300:
                st["curve"].append([t, round(eq, 2)])
                st["curve"] = st["curve"][-2000:]
            st["agents"]["equity"] = f"${eq:,.2f}"
            st["equity_now"] = round(eq, 2)
            st["usdcad"] = self.m.usdcad
            st["errors"] = self.m.errors[-5:]
            st["updated"] = now().isoformat()
            self.save()

    def _roll_day(self):
        st = self.st
        today = now().date().isoformat()
        if st["day"] != today:
            st["day"] = today
            st["day_start_equity"] = self.equity()
            if st["halted_until"]:
                self.log("info", "-", "daily loss stop cleared", "new trading day")
            st["halted_until"] = None

    def _halted(self):
        h = self.st["halted_until"]
        return bool(h) and now() < datetime.fromisoformat(h)

    def _daily_stop(self, eq):
        st = self.st
        if self._halted():
            st["agents"]["risk"] = "DAILY STOP - paused till midnight"
            return
        start = st["day_start_equity"]
        if start > 0 and eq < start and eq <= start * (1 - DAILY_LOSS_STOP):
            for sym in list(st["positions"]):
                self._close(sym, self.m.price(sym) or st["positions"][sym]["entry"], "daily loss stop")
            midnight = (now() + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
            st["halted_until"] = midnight.isoformat()
            self.log("halt", "-", f"DAILY LOSS STOP: down {DAILY_LOSS_STOP:.0%} today",
                     "all positions closed, no new trades until midnight")

    def _manage_exits(self):
        for sym, p in list(self.st["positions"].items()):
            bars = self.m.bars.get(sym)
            if not bars:
                continue
            px = bars[-1]["c"]
            p["high"] = max(p["high"], px)
            p["stop"] = max(p["stop"], p["high"] - 2 * p["atr"])
            r = p["entry"] - p["init_stop"]
            age_h = (time.time() - p["opened"]) / 3600
            reason = None
            if px <= p["stop"]:
                reason = "trailing stop hit" if p["stop"] > p["init_stop"] else "stop loss hit"
            elif r > 0 and px >= p["entry"] + 3 * r:
                reason = "take-profit 3R"
            elif age_h > 24 and px < p["entry"] + 0.5 * r:
                reason = "time stop 24h, no follow-through"
            if reason:
                self._close(sym, px, reason)
            else:
                self.st["last_trade"] = self._trade_card(sym, p, px, live=True)

    def _close(self, sym, px, reason):
        st = self.st
        p = st["positions"].pop(sym)
        proceeds = self.m.to_cad(sym, px * p["qty"]) * (1 - self._exit_cost(sym))
        st["cash"] += proceeds
        pnl = proceeds - p["cost_cad"]
        tr = {"sym": sym, "entry": p["entry"], "exit": px, "pnl": round(pnl, 2),
              "pct": round(pnl / p["cost_cad"] * 100, 2), "reason": reason,
              "opened": p["opened"], "closed": int(time.time()), "why": p["why"]}
        st["trades"].append(tr)
        st["trades"] = st["trades"][-500:]
        st["last_trade"] = self._trade_card(sym, p, px, live=False, pnl=pnl)
        st["agents"]["executor"] = f"closed {sym} {'+' if pnl >= 0 else ''}{pnl:.2f}"
        self.log("exit", sym, f"EXIT {'+' if pnl >= 0 else ''}${pnl:.2f}", reason)

    def _trade_card(self, sym, p, px, live, pnl=None):
        chg = (px / p["entry"] - 1) * 100
        return {"sym": sym, "kind": self.m.kind.get(sym), "entry": p["entry"], "exit": px,
                "live": live, "chg": round(chg, 2), "size_pct": p["size_pct"],
                "pnl": round(pnl, 2) if pnl is not None else None, "why": p["why"],
                "stop": round(p["stop"], 6)}

    def _scan_and_enter(self, eq):
        st = self.st
        cands = []
        for sym, bars in self.m.bars.items():
            if len(bars) < 25:
                continue
            last, done = bars[-1], bars[-2]       # done = last completed bar
            hi20 = max(b["h"] for b in bars[-22:-2])
            vavg = sum(b["v"] for b in bars[-22:-2]) / 20 or 1
            vspike = done["v"] / vavg
            if last["c"] > hi20 and vspike >= 1.8:
                cands.append((vspike, sym, hi20))
        cands.sort(reverse=True)
        st["agents"]["scanner"] = (f"{len(cands)} breakout(s) in {len(self.m.bars)} markets"
                                   if cands else f"watching {len(self.m.bars)} markets")
        for vspike, sym, hi20 in cands[:5]:
            if sym in st["positions"]:
                continue
            ok, why = self._risk_check(sym)
            if not ok:
                seen = st.setdefault("seen", {})
                if time.time() - seen.get(sym, 0) < 900:   # log each filter once per 15 min
                    continue
                seen[sym] = time.time()
                st["counts"]["filtered"] += 1
                st["agents"]["risk"] = f"filtered {sym}"
                self.flow(sym, "filtered")
                self.log("filter", sym, "FILTERED", why)
                continue
            st["agents"]["risk"] = f"passed {sym}"
            self._enter(sym, eq, f"breakout over 20-bar high, volume {vspike:.1f}x avg")

    def _risk_check(self, sym):
        st, bars = self.st, self.m.bars[sym]
        if sym in st["positions"]:
            return False, "already holding"
        if len(st["positions"]) >= MAX_POSITIONS:
            return False, f"max {MAX_POSITIONS} positions open"
        if time.time() - bars[-1]["t"] > 45 * 60:
            return False, "market closed / stale price"
        held = {self.group(s) for s in st["positions"]}
        if self.group(sym) in held:
            return False, f"overlaps a holding ({self.group(sym)})"
        a = atr(bars)
        px = bars[-1]["c"]
        if a / px > 0.04:
            return False, f"too volatile (ATR {a / px:.1%} per 15 min)"
        k = self.m.kind.get(sym, "crypto")
        round_trip = 2 * (COSTS[k]["fee"] + COSTS[k]["slip"] +
                          (COSTS["usd_fx"] if k == "stock" and self.m.currency(sym) == "USD" else 0))
        if 6 * a / px < 2 * round_trip:
            return False, f"target {6 * a / px:.1%} < 2x round-trip costs ({round_trip:.1%})"
        if self.m.kind.get(sym) == "stock" and sum(b["v"] for b in bars[-20:]) < 50_000:
            return False, "thin volume"
        return True, ""

    def _enter(self, sym, eq, why):
        st = self.st
        bars = self.m.bars[sym]
        a = atr(bars)
        k = self.m.kind[sym]
        px = bars[-1]["c"] * (1 + COSTS[k]["slip"])
        stop = px - 2 * a
        risk_per_unit_cad = self.m.to_cad(sym, px - stop)
        if risk_per_unit_cad <= 0:
            return
        qty = (eq * RISK_PER_TRADE) / risk_per_unit_cad
        max_qty = (eq * MAX_POSITION) / self.m.to_cad(sym, px)
        qty = min(qty, max_qty)
        entry_cost = COSTS[k]["fee"] + (COSTS["usd_fx"] if k == "stock" and self.m.currency(sym) == "USD" else 0)
        cost = self.m.to_cad(sym, px * qty) * (1 + entry_cost)
        if cost > st["cash"]:
            qty *= st["cash"] / cost * 0.99
            cost = self.m.to_cad(sym, px * qty) * (1 + entry_cost)
        if cost < 1:
            st["counts"]["skipped"] += 1
            self.log("skip", sym, "SKIP", "not enough cash")
            return
        size_pct = round(cost / eq * 100, 1)
        st["cash"] -= cost
        st["positions"][sym] = {"qty": qty, "entry": px, "stop": stop, "init_stop": stop, "atr": a,
                                "high": px, "opened": int(time.time()), "cost_cad": cost,
                                "size_pct": size_pct, "why": why}
        st["agents"]["sizer"] = f"{size_pct}% eq (${cost:,.2f})"
        st["agents"]["executor"] = f"LONG {sym}"
        self.flow(sym, "live")
        st["last_trade"] = self._trade_card(sym, st["positions"][sym], px, live=True)
        self.log("enter", sym, f"ENTER size {size_pct}%", why)

    # ---- public view
    def view(self):
        with self.lock:
            st = dict(self.st)
            tr = st["trades"]
            st["wins"] = sum(1 for t in tr if t["pnl"] > 0)
            st["losses"] = sum(1 for t in tr if t["pnl"] <= 0)
            st["n_trades"] = len(tr)
            st["equity_now"] = round(self.equity(), 2)
            st["open"] = [{"sym": s, "entry": p["entry"], "now": self.m.price(s), "size_pct": p["size_pct"],
                           "chg": round(((self.m.price(s) or p["entry"]) / p["entry"] - 1) * 100, 2)}
                          for s, p in st["positions"].items()]
            st["log"] = st["log"][-60:]
            st["halted"] = self._halted()
            st["settings"] = {"daily_loss_stop": DAILY_LOSS_STOP, "risk": RISK_PER_TRADE,
                              "max_pos": MAX_POSITION, "markets": len(self.m.bars)}
            return st


def run_forever(bot: Bot):
    while True:
        try:
            bot.step()
        except Exception as e:
            with bot.lock:
                bot.log("error", "-", "cycle error", str(e)[:200])
        time.sleep(LOOP_SECONDS)
