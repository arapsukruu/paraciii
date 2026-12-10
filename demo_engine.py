#!/usr/bin/env python3
"""
Canli Hibrit Demo (Paper Trading) Motoru
========================================
Gercek mainnet emir defterleri (Bybit, Gate.io, MEXC) ve gercek fonlama odemeleriyle
calisan, kalici (persistent) sanal demo hesap motoru.

Mimari ($10,000 Varsayilan Demo Sermaye):
  - Motor 1 (%60 = $6,000): Delta-Notr Borsalar Arasi Vadeli Fonlama Arbitraji
      * Gate.io Futures <-> Bybit Futures (varsayilan, API dostu) ve MEXC <-> Bybit
      * Max 2.5x kaldirac, %30 nakit yedek teminat, ±%15 eszamanli sikisma kalkani
      * Giris: Gunluk fonlama farki >= %0.30/gun, Basis >= -%0.10, Cift taraf ±%0.3 derinlik >= $2,000
  - Motor 2 (%40 = $4,000): Mid-Cap Altcoin Volatilite-Agirlikli Donchian(20/10) Trend (L+S)
      * Bybit Futures likit orta olcekli altcoin evreni (25 coin, 1.5x max kaldirac)
      * Giris: 20 gunluk kanal kirilimi (Long > High20, Short < Low20)
      * Cikis: 10 gunluk ters kanal trailing stop (Long < Low10, Short > High10)

Gercekcilik Kurallari:
  - Tum emirler CANLI L2 emir defteri (order book) yuruyusuyle gercek VWAP fiyattan dolar.
  - Acik pozisyonlar orta fiyattan degil, anlik kapatma fiyatindan (Long=Bid, Short=Ask) degerlenir.
  - Gerceklesen fonlama odemeleri borsalarin gercek funding history API'lerinden cekilip islenir.
  - Yalnizca herkese acik (public) piyasa verisi okur; API anahtari gerektirmez, gercek para riske atmaz.

Kullanim:
    python demo_engine.py --reset --capital 10000 --ticks 4 --interval 15
    python demo_engine.py --once
    python demo_engine.py --loop 300
    python demo_engine.py --status
"""

import argparse
import csv
import json
import math
import os
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", BASE_DIR)
os.makedirs(DATA_DIR, exist_ok=True)
STATE_PATH = os.path.join(DATA_DIR, "demo_state.json")
TRADES_CSV = os.path.join(DATA_DIR, "demo_trades.csv")
EQUITY_CSV = os.path.join(DATA_DIR, "demo_equity.csv")
DASHBOARD_HTML = os.path.join(DATA_DIR, "demo_dashboard.html")

# Gercekci muhafazakar komisyon oranlari (%)
# Engine 1: Sig borsada Maker limit, Bybit hedge'de Taker (en gercekci hibrit giris/cikis!)
# Engine 2: Bybit Taker (%0.055)
FEE_RATES = {
    "bybit_mk": 0.020,
    "bybit_tk": 0.055,
    "gate_mk":  0.020,
    "gate_tk":  0.050,
    "mexc_mk_web": 0.010,
    "mexc_mk_api": 0.060,
    "mexc_tk_api": 0.080,
}


def fetch_json(url, timeout=12):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def sf(x, default=0.0):
    try:
        v = float(x)
        return default if (math.isnan(v) or math.isinf(v)) else v
    except Exception:
        return default


def std(a):
    if len(a) < 2:
        return 0.0
    m = sum(a) / len(a)
    return math.sqrt(sum((x - m) ** 2 for x in a) / (len(a) - 1))


def utc_str(ts_ms=None):
    dt = datetime.fromtimestamp((ts_ms or int(time.time() * 1000)) / 1000.0, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S UTC")


# =============================================================================
# LIVE MARKET DATA & L2 ORDER BOOK EXECUTION SIMULATOR
# =============================================================================
class MarketClient:
    def __init__(self):
        self.bybit_iv = {}
        self.gate_specs = {}
        self.mexc_specs = {}
        self.refresh_specs()

    def refresh_specs(self):
        try:
            bi = fetch_json("https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000")["result"]["list"]
            self.bybit_iv = {x["symbol"]: sf(x.get("fundingInterval"), 480) / 60.0 for x in bi}
        except Exception:
            pass
        try:
            gi = fetch_json("https://api.gateio.ws/api/v4/futures/usdt/contracts")
            self.gate_specs = {x["name"]: (sf(x.get("funding_interval"), 28800) / 3600.0, sf(x.get("quanto_multiplier"), 1.0)) for x in gi}
        except Exception:
            pass
        try:
            mi = fetch_json("https://contract.mexc.com/api/v1/contract/detail")["data"]
            self.mexc_specs = {x["symbol"]: sf(x.get("contractSize"), 1.0) for x in mi}
        except Exception:
            pass

    def get_all_tickers(self):
        bybit = {x["symbol"]: x for x in fetch_json("https://api.bybit.com/v5/market/tickers?category=linear")["result"]["list"]}
        gate = {x["contract"]: x for x in fetch_json("https://api.gateio.ws/api/v4/futures/usdt/tickers")}
        mexc = {x["symbol"]: x for x in fetch_json("https://contract.mexc.com/api/v1/contract/ticker")["data"]}
        return bybit, gate, mexc

    def get_orderbook(self, venue, base):
        """Returns (bids, asks) as list of (price, base_qty_in_coin)."""
        if venue == "bybit":
            d = fetch_json(f"https://api.bybit.com/v5/market/orderbook?category=linear&symbol={base}USDT&limit=25")["result"]
            return [(sf(p), sf(q)) for p, q in d.get("b", [])], [(sf(p), sf(q)) for p, q in d.get("a", [])]
        elif venue == "gate":
            _, qm = self.gate_specs.get(f"{base}_USDT", (8.0, 1.0))
            d = fetch_json(f"https://api.gateio.ws/api/v4/futures/usdt/order_book?contract={base}_USDT&limit=25")
            return [(sf(x["p"]), sf(x["s"]) * qm) for x in d.get("bids", [])], [(sf(x["p"]), sf(x["s"]) * qm) for x in d.get("asks", [])]
        elif venue == "mexc":
            cs = self.mexc_specs.get(f"{base}_USDT", 1.0)
            d = fetch_json(f"https://contract.mexc.com/api/v1/contract/depth/{base}_USDT?limit=25")["data"]
            return [(sf(x[0]), sf(x[1]) * cs) for x in d.get("bids", [])], [(sf(x[0]), sf(x[1]) * cs) for x in d.get("asks", [])]
        return [], []

    def simulate_fill(self, venue, base, side, usd_notional, order_type="taker"):
        """
        Walks the LIVE L2 order book for exact execution price & slippage.
        side: 'BUY' or 'SELL'
        order_type: 'maker' (fills at best bid/ask, 0 slippage vs top-of-book) or 'taker' (walks book)
        Returns dict {price, mid, slip_pct, depth_03_usd} or None.
        """
        bids, asks = self.get_orderbook(venue, base)
        if not bids or not asks:
            return None
        b0, a0 = bids[0][0], asks[0][0]
        if b0 <= 0 or a0 <= 0 or a0 < b0:
            return None
        mid = (b0 + a0) / 2.0
        d03_b = sum(p * q for p, q in bids if (mid - p) / mid <= 0.003)
        d03_a = sum(p * q for p, q in asks if (p - mid) / mid <= 0.003)
        depth_03 = min(d03_b, d03_a)

        if order_type == "maker":
            # Realistic passive fill at top-of-book (Buy at Best Bid, Sell at Best Ask)
            px = b0 if side == "BUY" else a0
            slip = ((px - mid) / mid * 100.0) if side == "BUY" else ((mid - px) / mid * 100.0)
            return {"price": px, "mid": mid, "bid": b0, "ask": a0, "slip_pct": slip, "depth_03_usd": depth_03}

        levels = asks if side == "BUY" else bids
        rem = usd_notional
        cost = 0.0
        qty = 0.0
        for p, q in levels:
            lvl_usd = p * q
            if lvl_usd >= rem:
                qty += rem / p
                cost += rem
                rem = 0.0
                break
            else:
                qty += q
                cost += lvl_usd
                rem -= lvl_usd
        if rem > 1e-3 or qty <= 0:
            return None
        vwap = cost / qty
        slip = ((vwap - mid) / mid * 100.0) if side == "BUY" else ((mid - vwap) / mid * 100.0)
        return {"price": vwap, "mid": mid, "bid": b0, "ask": a0, "slip_pct": slip, "depth_03_usd": depth_03}

    def get_mexc_funding_live(self, base):
        d = fetch_json(f"https://contract.mexc.com/api/v1/contract/funding_rate/{base}_USDT")["data"]
        return {
            "rate_pct": sf(d.get("fundingRate")) * 100.0,
            "cycle_h": sf(d.get("collectCycle"), 8.0),
            "next_ts": int(d.get("nextSettleTime") or 0),
        }

    def get_settled_funding_since(self, venue, base, since_ts_ms):
        """Returns list of (settle_ts_ms, rate_pct) strictly after since_ts_ms."""
        res = []
        try:
            if venue == "bybit":
                d = fetch_json(f"https://api.bybit.com/v5/market/funding/history?category=linear&symbol={base}USDT&limit=10")["result"]["list"]
                for x in d:
                    ts = int(x["fundingRateTimestamp"])
                    if ts > since_ts_ms:
                        res.append((ts, sf(x["fundingRate"]) * 100.0))
            elif venue == "gate":
                d = fetch_json(f"https://api.gateio.ws/api/v4/futures/usdt/funding_rate?contract={base}_USDT&limit=10")
                for x in d:
                    ts = int(x["t"]) * 1000
                    if ts > since_ts_ms:
                        res.append((ts, sf(x["r"]) * 100.0))
            elif venue == "mexc":
                d = fetch_json(f"https://contract.mexc.com/api/v1/contract/funding_rate/history?symbol={base}_USDT&page_num=1&page_size=10")["data"]["resultList"]
                for x in d:
                    ts = int(x["settleTime"])
                    if ts > since_ts_ms:
                        res.append((ts, sf(x["fundingRate"]) * 100.0))
        except Exception:
            pass
        res.sort(key=lambda z: z[0])
        return res

    def get_bybit_daily_klines(self, base, limit=25):
        rows = fetch_json(f"https://api.bybit.com/v5/market/kline?category=linear&symbol={base}USDT&interval=D&limit={limit}")["result"]["list"]
        kl = sorted(
            [{"ts": int(x[0]), "o": sf(x[1]), "h": sf(x[2]), "l": sf(x[3]), "c": sf(x[4]), "v": sf(x[6])} for x in rows if sf(x[4]) > 0],
            key=lambda z: z["ts"],
        )
        return kl


# =============================================================================
# PERSISTENT HYBRID DEMO ACCOUNT ENGINE
# =============================================================================
class HybridDemoEngine:
    def __init__(self, initial_capital=10000.0, reset=False, allow_mexc=True):
        self.mc = MarketClient()
        self.allow_mexc = allow_mexc
        if reset or not os.path.exists(STATE_PATH):
            self.state = self._init_state(initial_capital)
            self._init_csvs()
            self.save()
        else:
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                self.state = json.load(f)

    def _init_state(self, capital):
        now_ms = int(time.time() * 1000)
        return {
            "created_ms": now_ms,
            "last_update_ms": now_ms,
            "initial_capital": capital,
            "engine1_alloc": capital * 0.60,   # $6,000 Delta-Neutral Funding Arb
            "engine2_alloc": capital * 0.40,   # $4,000 Donchian(20/10) Vol-Weighted Trend
            "engine1_cash": capital * 0.60,
            "engine2_cash": capital * 0.40,
            "engine1_positions": {},           # key: "BASE:venueA-venueB"
            "engine2_positions": {},           # key: "BASE"
            "realized_pnl_e1": 0.0,
            "realized_pnl_e2": 0.0,
            "funding_pnl_e1": 0.0,
            "funding_pnl_e2": 0.0,
            "fees_paid_e1": 0.0,
            "fees_paid_e2": 0.0,
            "closed_trades": [],
            "tick_count": 0,
            "equity_history": [],
        }

    def _init_csvs(self):
        with open(TRADES_CSV, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["timestamp_utc", "engine", "action", "symbol", "details", "notional_usd", "fee_usd", "realized_pnl_usd"])
        with open(EQUITY_CSV, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(["timestamp_utc", "total_equity", "total_pnl_usd", "total_pnl_pct", "e1_equity", "e2_equity", "e1_open", "e2_open", "funding_cum_usd", "fees_cum_usd"])

    def log_trade(self, engine, action, symbol, details, notional, fee, rpnl=0.0):
        with open(TRADES_CSV, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([utc_str(), engine, action, symbol, details, f"{notional:.2f}", f"{fee:.4f}", f"{rpnl:.4f}"])

    def save(self):
        with open(STATE_PATH, "w", encoding="utf-8") as f:
            json.dump(self.state, f, indent=2)

    # -------------------------------------------------------------------------
    # ENGINE 1: DELTA-NEUTRAL CROSS-EXCHANGE PERPETUAL FUNDING ARBITRAGE
    # -------------------------------------------------------------------------
    def run_engine1(self, bybit_t, gate_t, mexc_t):
        now_ms = int(time.time() * 1000)
        e1_pos = self.state["engine1_positions"]

        # 1. Credit/Debit REAL settled funding & check exit triggers on open positions
        to_close = []
        for key, pos in list(e1_pos.items()):
            base = pos["base"]
            v_long = pos["venue_long"]
            v_short = pos["venue_short"]
            notional = pos["notional_usd"]

            # Real settled funding on Long leg (Long receives negative FR -> -rate)
            for fts, rate in self.mc.get_settled_funding_since(v_long, base, pos["last_fr_ts_long"]):
                pay = notional * (-rate / 100.0)
                pos["funding_earned_usd"] += pay
                self.state["funding_pnl_e1"] += pay
                self.state["engine1_cash"] += pay
                pos["last_fr_ts_long"] = fts
                self.log_trade("E1_FUND_ARB", "FUNDING", base, f"LONG {v_long} settled {rate:+.4f}%", notional, 0.0, pay)

            # Real settled funding on Short leg (Short receives positive FR -> +rate)
            for fts, rate in self.mc.get_settled_funding_since(v_short, base, pos["last_fr_ts_short"]):
                pay = notional * (rate / 100.0)
                pos["funding_earned_usd"] += pay
                self.state["funding_pnl_e1"] += pay
                self.state["engine1_cash"] += pay
                pos["last_fr_ts_short"] = fts
                self.log_trade("E1_FUND_ARB", "FUNDING", base, f"SHORT {v_short} settled {rate:+.4f}%", notional, 0.0, pay)

            # Live mark-to-market & exit condition check
            px_l_bid, px_l_ask, fr_l_d = self._get_leg_live(v_long, base, bybit_t, gate_t, mexc_t)
            px_s_bid, px_s_ask, fr_s_d = self._get_leg_live(v_short, base, bybit_t, gate_t, mexc_t)
            if px_l_bid <= 0 or px_s_ask <= 0:
                continue

            # Conservative liquidation mark-to-market (close Long at Bid, close Short at Ask)
            pnl_l = notional * (px_l_bid - pos["entry_long"]) / pos["entry_long"]
            pnl_s = notional * (pos["entry_short"] - px_s_ask) / pos["entry_short"]
            pos["mtm_pnl_usd"] = pnl_l + pnl_s
            pos["live_daily_carry_pct"] = fr_s_d - fr_l_d
            pos["leg_move_pct"] = max(
                abs((px_l_bid - pos["entry_long"]) / pos["entry_long"] * 100.0),
                abs((px_s_ask - pos["entry_short"]) / pos["entry_short"] * 100.0),
            )

            # Exit Rules:
            # (a) ±15% Squeeze Protection Shield
            if pos["leg_move_pct"] >= 15.0:
                to_close.append((key, f"SQUEEZE_SHIELD (±{pos['leg_move_pct']:.1f}%)"))
            # (b) Carry disappeared (< +0.05%/d) for 2 consecutive checks
            elif pos["live_daily_carry_pct"] < 0.05:
                pos["low_carry_streak"] = pos.get("low_carry_streak", 0) + 1
                if pos["low_carry_streak"] >= 2:
                    to_close.append((key, f"CARRY_EXHAUSTED ({pos['live_daily_carry_pct']:+.2f}%/d)"))
            else:
                pos["low_carry_streak"] = 0

        for key, reason in to_close:
            self._close_e1(key, reason)

        # 2. Scan for new Engine 1 entries if slots available (max 3 concurrent arb slots)
        max_slots = 3
        if len(e1_pos) >= max_slots:
            return

        # Active bases already held
        held_bases = {p["base"] for p in e1_pos.values()}
        candidates = self._scan_e1_candidates(bybit_t, gate_t, mexc_t)

        # Position sizing: 70% of E1 capital active * 2.5x leverage across 3 slots
        # Each leg notional = (engine1_alloc * 0.70 / 2) * 2.5 / 3  (~$1,750/slot per side, capped at 25% of ±0.3% depth)
        target_notional = (self.state["engine1_alloc"] * 0.70 / 2.0) * 2.5 / max_slots  # ~$1,750/side

        for cand in candidates:
            if len(e1_pos) >= max_slots:
                break
            if cand["base"] in held_bases:
                continue
            # Cap notional at 25% of thinner side's ±0.3% depth so we never move the book!
            notional = min(target_notional, cand["min_depth_03"] * 0.25)
            if notional < 300.0:
                continue
            # Margin locked across both venues at 2.5x leverage = notional / 2.5 * 2
            margin_needed = (notional / 2.5) * 2.0
            if self.state["engine1_cash"] < margin_needed + self.state["engine1_alloc"] * 0.25:
                continue

            # Execute LIVE L2 Order Book fills:
            # Passive leg (Gate or MEXC) = Maker limit fill; Liquid hedge (Bybit) = Taker book-walk fill!
            v_l, v_s = cand["venue_long"], cand["venue_short"]
            ot_l = "taker" if v_l == "bybit" else "maker"
            ot_s = "taker" if v_s == "bybit" else "maker"
            f_l = self.mc.simulate_fill(v_l, cand["base"], "BUY", notional, order_type=ot_l)
            f_s = self.mc.simulate_fill(v_s, cand["base"], "SELL", notional, order_type=ot_s)
            if not f_l or not f_s:
                continue

            # Verify live entry basis STILL >= -0.10% at actual fill prices!
            actual_basis = (f_s["price"] - f_l["price"]) / f_l["price"] * 100.0
            if actual_basis < -0.10:
                continue

            fee_l = notional * (self._fee(v_l, ot_l) / 100.0)
            fee_s = notional * (self._fee(v_s, ot_s) / 100.0)
            tot_fee = fee_l + fee_s

            self.state["engine1_cash"] -= (margin_needed + tot_fee)
            self.state["fees_paid_e1"] += tot_fee

            key = f"{cand['base']}:{v_l}-{v_s}"
            e1_pos[key] = {
                "base": cand["base"],
                "venue_long": v_l,
                "venue_short": v_s,
                "entry_ts": now_ms,
                "last_fr_ts_long": now_ms,
                "last_fr_ts_short": now_ms,
                "notional_usd": notional,
                "margin_locked_usd": margin_needed,
                "entry_long": f_l["price"],
                "entry_short": f_s["price"],
                "entry_basis_pct": actual_basis,
                "entry_daily_carry_pct": cand["daily_carry"],
                "live_daily_carry_pct": cand["daily_carry"],
                "cycle_long_h": cand["cycle_long_h"],
                "cycle_short_h": cand["cycle_short_h"],
                "next_settle_info": cand["next_settle_info"],
                "entry_fee_usd": tot_fee,
                "funding_earned_usd": 0.0,
                "mtm_pnl_usd": 0.0,
                "leg_move_pct": 0.0,
                "low_carry_streak": 0,
            }
            held_bases.add(cand["base"])
            self.log_trade(
                "E1_FUND_ARB", "OPEN", cand["base"],
                f"LONG {v_l}@{f_l['price']:.6g}({ot_l}) + SHORT {v_s}@{f_s['price']:.6g}({ot_s}) | Carry:+{cand['daily_carry']:.2f}%/d Basis:{actual_basis:+.2f}%",
                notional, tot_fee, 0.0,
            )
            print(f"  [E1 OPEN] {cand['base']:6s} | LONG {v_l:5s}@{f_l['price']:.6g} + SHORT {v_s:5s}@{f_s['price']:.6g} | Size=${notional:,.0f}/leg | Carry=+{cand['daily_carry']:.2f}%/d | Basis={actual_basis:+.2f}% | Fee=${tot_fee:.2f}", flush=True)

    def _close_e1(self, key, reason):
        pos = self.state["engine1_positions"].pop(key)
        base, v_l, v_s, notional = pos["base"], pos["venue_long"], pos["venue_short"], pos["notional_usd"]
        ot_l = "taker" if v_l == "bybit" else "maker"
        ot_s = "taker" if v_s == "bybit" else "maker"
        f_l = self.mc.simulate_fill(v_l, base, "SELL", notional, order_type=ot_l)
        f_s = self.mc.simulate_fill(v_s, base, "BUY", notional, order_type=ot_s)
        if not f_l or not f_s:
            self.state["engine1_positions"][key] = pos
            return
        pnl_l = notional * (f_l["price"] - pos["entry_long"]) / pos["entry_long"]
        pnl_s = notional * (pos["entry_short"] - f_s["price"]) / pos["entry_short"]
        fee_exit = notional * (self._fee(v_l, ot_l) + self._fee(v_s, ot_s)) / 100.0
        net_close = pnl_l + pnl_s - fee_exit
        total_trade_net = net_close + pos["funding_earned_usd"] - pos["entry_fee_usd"]

        self.state["engine1_cash"] += pos["margin_locked_usd"] + net_close
        self.state["fees_paid_e1"] += fee_exit
        self.state["realized_pnl_e1"] += total_trade_net
        self.state["closed_trades"].append({
            "engine": "E1", "base": base, "reason": reason,
            "net_pnl_usd": total_trade_net, "funding_usd": pos["funding_earned_usd"],
            "closed_ts": int(time.time() * 1000)
        })
        self.log_trade("E1_FUND_ARB", "CLOSE", base, f"{reason} | BasisPnL=${pnl_l+pnl_s:+.2f} FR=${pos['funding_earned_usd']:+.2f}", notional, fee_exit, total_trade_net)
        print(f"  [E1 CLOSE] {base:6s} ({reason}) | Net=${total_trade_net:+.2f}", flush=True)

    def _fee(self, venue, otype):
        if venue == "bybit":
            return FEE_RATES["bybit_mk"] if otype == "maker" else FEE_RATES["bybit_tk"]
        if venue == "gate":
            return FEE_RATES["gate_mk"] if otype == "maker" else FEE_RATES["gate_tk"]
        if venue == "mexc":
            return FEE_RATES["mexc_mk_web"] if otype == "maker" else FEE_RATES["mexc_tk_api"]
        return 0.06

    def _get_leg_live(self, venue, base, bybit_t, gate_t, mexc_t):
        if venue == "bybit":
            x = bybit_t.get(f"{base}USDT")
            if not x: return 0.0, 0.0, 0.0
            iv = self.mc.bybit_iv.get(f"{base}USDT", 8.0)
            return sf(x["bid1Price"]), sf(x["ask1Price"]), sf(x["fundingRate"]) * 100.0 * (24.0 / max(iv, 1.0))
        if venue == "gate":
            x = gate_t.get(f"{base}_USDT")
            if not x: return 0.0, 0.0, 0.0
            iv, _ = self.mc.gate_specs.get(f"{base}_USDT", (8.0, 1.0))
            return sf(x["highest_bid"]), sf(x["lowest_ask"]), sf(x["funding_rate"]) * 100.0 * (24.0 / max(iv, 1.0))
        if venue == "mexc":
            x = mexc_t.get(f"{base}_USDT")
            if not x: return 0.0, 0.0, 0.0
            mf = self.mc.get_mexc_funding_live(base)
            return sf(x["bid1"]), sf(x["ask1"]), mf["rate_pct"] * (24.0 / max(mf["cycle_h"], 1.0))
        return 0.0, 0.0, 0.0

    def _scan_e1_candidates(self, bybit_t, gate_t, mexc_t):
        raw = []
        # Gate <-> Bybit
        for sym_b, bx in bybit_t.items():
            if not sym_b.endswith("USDT"): continue
            base = sym_b[:-4]
            if "STOCK" in base: continue
            bv = sf(bx.get("turnover24h"))
            if bv < 300_000: continue
            bb, ba = sf(bx.get("bid1Price")), sf(bx.get("ask1Price"))
            if bb <= 0 or ba <= 0: continue
            b_iv = self.mc.bybit_iv.get(sym_b, 8.0)
            b_fr = sf(bx.get("fundingRate")) * 100.0
            b_daily = b_fr * (24.0 / max(b_iv, 1.0))
            b_next = int(bx.get("nextFundingTime") or 0)

            gx = gate_t.get(f"{base}_USDT")
            if gx and sf(gx.get("volume_24h_quote") or gx.get("volume_24h_settle")) >= 150_000:
                gb, ga = sf(gx.get("highest_bid")), sf(gx.get("lowest_ask"))
                if gb > 0 and ga > 0 and abs(gb - bb) / bb < 0.10:
                    g_iv, _ = self.mc.gate_specs.get(f"{base}_USDT", (8.0, 1.0))
                    g_fr = sf(gx.get("funding_rate")) * 100.0
                    g_daily = g_fr * (24.0 / max(g_iv, 1.0))
                    carry = abs(g_daily - b_daily)
                    if carry >= 0.30:
                        if g_daily < b_daily:
                            vl, vs, cl, cs_h = "gate", "bybit", g_iv, b_iv
                            eb = (bb - ga) / ga * 100.0
                        else:
                            vl, vs, cl, cs_h = "bybit", "gate", b_iv, g_iv
                            eb = (gb - ba) / ba * 100.0
                        if eb >= -0.10:
                            raw.append({"base": base, "venue_long": vl, "venue_short": vs, "daily_carry": carry, "est_basis": eb, "cycle_long_h": cl, "cycle_short_h": cs_h, "next_ts": b_next, "priority": 1})

            if self.allow_mexc:
                mx = mexc_t.get(f"{base}_USDT")
                if mx and sf(mx.get("amount24")) >= 200_000:
                    mb, ma = sf(mx.get("bid1")), sf(mx.get("ask1"))
                    if mb > 0 and ma > 0 and abs(mb - bb) / bb < 0.10:
                        m_fr_est = sf(mx.get("fundingRate")) * 100.0
                        if abs(m_fr_est - b_fr) >= 0.05 or abs(m_fr_est) >= 0.25:
                            raw.append({"base": base, "venue_long": "mexc_check", "venue_short": "bybit", "daily_carry": abs(m_fr_est - b_fr) * 3.0, "est_basis": 0.0, "cycle_long_h": b_iv, "cycle_short_h": b_iv, "next_ts": b_next, "priority": 2, "bx": bx, "mx": mx})

        gate_raw = [x for x in raw if x["priority"] == 1]
        mexc_raw = [x for x in raw if x["priority"] == 2]
        gate_raw.sort(key=lambda x: x["daily_carry"], reverse=True)
        mexc_raw.sort(key=lambda x: x["daily_carry"], reverse=True)
        batch = gate_raw[:12] + mexc_raw[:12]
        verified = []

        def verify_one(c):
            base = c["base"]
            if c["venue_long"] == "mexc_check":
                bx, mx = c["bx"], c["mx"]
                mf = self.mc.get_mexc_funding_live(base)
                m_iv, m_fr = mf["cycle_h"], mf["rate_pct"]
                b_iv = self.mc.bybit_iv.get(f"{base}USDT", 8.0)
                b_fr = sf(bx.get("fundingRate")) * 100.0
                m_daily = m_fr * (24.0 / max(m_iv, 1.0))
                b_daily = b_fr * (24.0 / max(b_iv, 1.0))
                carry = abs(m_daily - b_daily)
                if carry < 0.45:  # stricter threshold for MEXC
                    return None
                bb, ba = sf(bx["bid1Price"]), sf(bx["ask1Price"])
                mb, ma = sf(mx["bid1"]), sf(mx["ask1"])
                if m_daily < b_daily:
                    vl, vs, cl, cs_h = "mexc", "bybit", m_iv, b_iv
                    eb = (bb - ma) / ma * 100.0
                else:
                    vl, vs, cl, cs_h = "bybit", "mexc", b_iv, m_iv
                    eb = (mb - ba) / ba * 100.0
                if eb < -0.10:
                    return None
                c["venue_long"], c["venue_short"], c["daily_carry"] = vl, vs, carry
                c["cycle_long_h"], c["cycle_short_h"] = cl, cs_h
                c["next_ts"] = mf["next_ts"] or c["next_ts"]

            f1 = self.mc.simulate_fill(c["venue_long"], base, "BUY", 500.0, "maker")
            f2 = self.mc.simulate_fill(c["venue_short"], base, "SELL", 500.0, "taker")
            if not f1 or not f2:
                return None
            min_d = min(f1["depth_03_usd"], f2["depth_03_usd"])
            if min_d < 2000.0:
                return None
            actual_b = (f2["price"] - f1["price"]) / f1["price"] * 100.0
            if actual_b < -0.10:
                return None
            mins_left = max(0, int((c["next_ts"] - time.time() * 1000) / 60000)) if c["next_ts"] > 0 else 0
            return {
                "base": base, "venue_long": c["venue_long"], "venue_short": c["venue_short"],
                "daily_carry": c["daily_carry"], "min_depth_03": min_d,
                "cycle_long_h": c["cycle_long_h"], "cycle_short_h": c["cycle_short_h"],
                "next_settle_info": f"{mins_left} dk sonra" if mins_left > 0 else "takipte",
            }

        with ThreadPoolExecutor(max_workers=8) as ex:
            for fut in as_completed([ex.submit(verify_one, c) for c in batch]):
                try:
                    r = fut.result()
                    if r:
                        verified.append(r)
                except Exception:
                    pass
        # Sort by daily carry descending, deduplicating base (keep highest carry pair)
        verified.sort(key=lambda x: x["daily_carry"], reverse=True)
        return verified

    # -------------------------------------------------------------------------
    # ENGINE 2: MID-CAP DONCHIAN(20/10) VOL-WEIGHTED TREND FOLLOWING (L+S)
    # -------------------------------------------------------------------------
    def run_engine2(self, bybit_t):
        now_ms = int(time.time() * 1000)
        e2_pos = self.state["engine2_positions"]

        # 1. Credit/Debit real funding & update MTM on open trend positions
        for base, pos in list(e2_pos.items()):
            notional = pos["notional_usd"]
            for fts, rate in self.mc.get_settled_funding_since("bybit", base, pos["last_fr_ts"]):
                pay = notional * ((-rate if pos["dir"] == 1 else rate) / 100.0)
                pos["funding_earned_usd"] += pay
                self.state["funding_pnl_e2"] += pay
                self.state["engine2_cash"] += pay
                pos["last_fr_ts"] = fts
                self.log_trade("E2_TREND", "FUNDING", base, f"{'LONG' if pos['dir']==1 else 'SHORT'} settled {rate:+.4f}%", notional, 0.0, pay)

            bx = bybit_t.get(f"{base}USDT")
            if bx:
                bid, ask = sf(bx["bid1Price"]), sf(bx["ask1Price"])
                if bid > 0 and ask > 0:
                    mark_px = bid if pos["dir"] == 1 else ask
                    pos["mtm_pnl_usd"] = notional * (((mark_px - pos["entry_price"]) / pos["entry_price"]) if pos["dir"] == 1 else ((pos["entry_price"] - mark_px) / pos["entry_price"]))
                    pos["live_price"] = mark_px

        # 2. Build Mid-Cap Liquid Universe on Bybit ($1M-$40M daily vol, excluding BTC/ETH/SOL/stables)
        bad = {"BTC", "ETH", "SOL", "XRP", "BNB", "USDC", "USDE", "FDUSD", "PAXG", "XAUT"}
        pool = []
        for sym, bx in bybit_t.items():
            if not sym.endswith("USDT"): continue
            base = sym[:-4]
            if base in bad or "STOCK" in base or base.startswith("1000000"): continue
            vol = sf(bx.get("turnover24h"))
            if 1_000_000 <= vol <= 40_000_000:
                pool.append((vol, base))
        pool.sort(reverse=True)
        # Keep existing open positions + top 40 liquid mid-caps
        watch = list(dict.fromkeys(list(e2_pos.keys()) + [b for _, b in pool[:40]]))

        # Fetch daily Donchian(20/10) levels in parallel
        signals = {}
        def analyze_coin(base):
            kl = self.mc.get_bybit_daily_klines(base, limit=25)
            if len(kl) < 22:
                return base, None
            # Completed daily bars: kl[:-1] (last bar kl[-1] is today's forming bar)
            closed = kl[:-1]
            last_c = closed[-1]["c"]
            prev20 = closed[-21:-1]
            prev10 = closed[-11:-1]
            hi20 = max(x["h"] for x in prev20)
            lo20 = min(x["l"] for x in prev20)
            hi10 = max(x["h"] for x in prev10)
            lo10 = min(x["l"] for x in prev10)
            rets = [(closed[i]["c"] - closed[i-1]["c"]) / closed[i-1]["c"] * 100.0 for i in range(-20, 0)]
            vol_d = max(std(rets), 2.5)
            return base, {"last_c": last_c, "hi20": hi20, "lo20": lo20, "hi10": hi10, "lo10": lo10, "vol_d": vol_d}

        with ThreadPoolExecutor(max_workers=10) as ex:
            for fut in as_completed([ex.submit(analyze_coin, b) for b in watch]):
                try:
                    b, info = fut.result()
                    if info:
                        signals[b] = info
                except Exception:
                    pass

        # 3. Check Exit Signals (10-day trailing channel) & Open New Breakouts (max 6 concurrent slots)
        for base, pos in list(e2_pos.items()):
            inf = signals.get(base)
            if not inf: continue
            pos["stop_channel"] = inf["lo10"] if pos["dir"] == 1 else inf["hi10"]
            if (pos["dir"] == 1 and inf["last_c"] < inf["lo10"]) or (pos["dir"] == -1 and inf["last_c"] > inf["hi10"]):
                self._close_e2(base, f"DONCHIAN_10D_EXIT (Close={inf['last_c']:.5g})")

        max_e2_slots = 6
        e2_alloc = self.state["engine2_alloc"]
        # Sort breakout candidates by breakout strength
        breakouts = []
        for base, inf in signals.items():
            if base in e2_pos: continue
            if inf["last_c"] > inf["hi20"]:
                strength = (inf["last_c"] - inf["hi20"]) / inf["hi20"] * 100.0
                breakouts.append((strength, 1, base, inf))
            elif inf["last_c"] < inf["lo20"]:
                strength = (inf["lo20"] - inf["last_c"]) / inf["lo20"] * 100.0
                breakouts.append((strength, -1, base, inf))
        breakouts.sort(reverse=True)

        for strength, direction, base, inf in breakouts:
            if len(e2_pos) >= max_e2_slots:
                break
            # Vol-weighted sizing targeting 1.5x portfolio max notional across 6 slots (~$1,000 base/slot, adjusted by 5%/vol)
            base_slot = (e2_alloc * 1.5) / max_e2_slots
            vol_mult = min(1.3, max(0.45, 5.0 / inf["vol_d"]))
            notional = base_slot * vol_mult
            margin_needed = notional / 1.5
            if self.state["engine2_cash"] < margin_needed + e2_alloc * 0.15:
                continue

            side = "BUY" if direction == 1 else "SELL"
            fill = self.mc.simulate_fill("bybit", base, side, notional, order_type="taker")
            if not fill:
                continue
            fee = notional * (FEE_RATES["bybit_tk"] / 100.0)
            self.state["engine2_cash"] -= (margin_needed + fee)
            self.state["fees_paid_e2"] += fee

            e2_pos[base] = {
                "base": base,
                "dir": direction,
                "entry_ts": now_ms,
                "last_fr_ts": now_ms,
                "notional_usd": notional,
                "margin_locked_usd": margin_needed,
                "entry_price": fill["price"],
                "live_price": fill["bid"] if direction == 1 else fill["ask"],
                "entry_slip_pct": fill["slip_pct"],
                "daily_vol_pct": inf["vol_d"],
                "stop_channel": inf["lo10"] if direction == 1 else inf["hi10"],
                "entry_fee_usd": fee,
                "funding_earned_usd": 0.0,
                "mtm_pnl_usd": notional * (((fill["bid"] - fill["price"]) / fill["price"]) if direction == 1 else ((fill["price"] - fill["ask"]) / fill["price"])),
            }
            tag = "LONG" if direction == 1 else "SHORT"
            self.log_trade("E2_TREND", f"OPEN_{tag}", base, f"Bybit@{fill['price']:.6g} (20d breakout +{strength:.1f}%, Vol={inf['vol_d']:.1f}%, Stop10d={e2_pos[base]['stop_channel']:.5g})", notional, fee, 0.0)
            print(f"  [E2 OPEN] {base:6s} | {tag:5s} Bybit@{fill['price']:.6g} | Size=${notional:,.0f} (Vol={inf['vol_d']:.1f}%) | 10d-Stop={e2_pos[base]['stop_channel']:.5g} | Slip={fill['slip_pct']:+.3f}% | Fee=${fee:.2f}", flush=True)

    def _close_e2(self, base, reason):
        pos = self.state["engine2_positions"].pop(base)
        notional = pos["notional_usd"]
        side = "SELL" if pos["dir"] == 1 else "BUY"
        fill = self.mc.simulate_fill("bybit", base, side, notional, order_type="taker")
        if not fill:
            self.state["engine2_positions"][base] = pos
            return
        px_pnl = notional * (((fill["price"] - pos["entry_price"]) / pos["entry_price"]) if pos["dir"] == 1 else ((pos["entry_price"] - fill["price"]) / pos["entry_price"]))
        fee_exit = notional * (FEE_RATES["bybit_tk"] / 100.0)
        net_close = px_pnl - fee_exit
        total_net = net_close + pos["funding_earned_usd"] - pos["entry_fee_usd"]

        self.state["engine2_cash"] += pos["margin_locked_usd"] + net_close
        self.state["fees_paid_e2"] += fee_exit
        self.state["realized_pnl_e2"] += total_net
        self.state["closed_trades"].append({
            "engine": "E2", "base": base, "reason": reason,
            "net_pnl_usd": total_net, "funding_usd": pos["funding_earned_usd"],
            "closed_ts": int(time.time() * 1000)
        })
        self.log_trade("E2_TREND", "CLOSE", base, f"{reason} @{fill['price']:.6g}", notional, fee_exit, total_net)
        print(f"  [E2 CLOSE] {base:6s} ({reason}) | Net=${total_net:+.2f}", flush=True)

    # -------------------------------------------------------------------------
    # STEP, SNAPSHOT & LIVE DASHBOARD
    # -------------------------------------------------------------------------
    def step(self):
        bybit_t, gate_t, mexc_t = self.mc.get_all_tickers()
        self.run_engine1(bybit_t, gate_t, mexc_t)
        self.run_engine2(bybit_t)

        # Compute total live equity
        e1_margin = sum(p["margin_locked_usd"] for p in self.state["engine1_positions"].values())
        e1_mtm = sum(p["mtm_pnl_usd"] for p in self.state["engine1_positions"].values())
        e1_eq = self.state["engine1_cash"] + e1_margin + e1_mtm

        e2_margin = sum(p["margin_locked_usd"] for p in self.state["engine2_positions"].values())
        e2_mtm = sum(p["mtm_pnl_usd"] for p in self.state["engine2_positions"].values())
        e2_eq = self.state["engine2_cash"] + e2_margin + e2_mtm

        tot_eq = e1_eq + e2_eq
        init_cap = self.state["initial_capital"]
        tot_pnl = tot_eq - init_cap
        tot_pct = tot_pnl / init_cap * 100.0
        tot_fr = self.state["funding_pnl_e1"] + self.state["funding_pnl_e2"]
        tot_fees = self.state["fees_paid_e1"] + self.state["fees_paid_e2"]

        self.state["tick_count"] += 1
        self.state["last_update_ms"] = int(time.time() * 1000)
        snap = {
            "ts": utc_str(), "tot_eq": round(tot_eq, 2), "tot_pnl": round(tot_pnl, 2), "tot_pct": round(tot_pct, 3),
            "e1_eq": round(e1_eq, 2), "e2_eq": round(e2_eq, 2),
            "e1_open": len(self.state["engine1_positions"]), "e2_open": len(self.state["engine2_positions"]),
            "funding": round(tot_fr, 2), "fees": round(tot_fees, 2)
        }
        self.state["equity_history"].append(snap)
        self.state["equity_history"] = self.state["equity_history"][-500:]
        with open(EQUITY_CSV, "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([snap["ts"], snap["tot_eq"], snap["tot_pnl"], snap["tot_pct"], snap["e1_eq"], snap["e2_eq"], snap["e1_open"], snap["e2_open"], snap["funding"], snap["fees"]])

        self.save()
        self.render_dashboard(snap)
        return snap

    def print_status(self):
        s = self.state
        e1_margin = sum(p["margin_locked_usd"] for p in s["engine1_positions"].values())
        e1_mtm = sum(p["mtm_pnl_usd"] for p in s["engine1_positions"].values())
        e1_eq = s["engine1_cash"] + e1_margin + e1_mtm

        e2_margin = sum(p["margin_locked_usd"] for p in s["engine2_positions"].values())
        e2_mtm = sum(p["mtm_pnl_usd"] for p in s["engine2_positions"].values())
        e2_eq = s["engine2_cash"] + e2_margin + e2_mtm

        tot_eq = e1_eq + e2_eq
        tot_pnl = tot_eq - s["initial_capital"]
        tot_pct = tot_pnl / s["initial_capital"] * 100.0

        print("\n" + "=" * 92)
        print(f"CANLI HIBRIT DEMO HESAP DURUMU  |  {utc_str()}  |  Tick #{s['tick_count']}")
        print("=" * 92)
        print(f"  Baslangic Sermaye : ${s['initial_capital']:,.2f}   |  Anlik Demo Bakiye : ${tot_eq:,.2f} ({tot_pnl:+.2f} / {tot_pct:+.3f}%)")
        print(f"  Motor 1 (Fonlama) : ${e1_eq:,.2f} (Nak:${s['engine1_cash']:,.0f}, Teminat:${e1_margin:,.0f}, MTM:{e1_mtm:+.2f}, Fonlama:{s['funding_pnl_e1']:+.2f}, Fee:-${s['fees_paid_e1']:.2f})")
        print(f"  Motor 2 (Trend)   : ${e2_eq:,.2f} (Nak:${s['engine2_cash']:,.0f}, Teminat:${e2_margin:,.0f}, MTM:{e2_mtm:+.2f}, Fonlama:{s['funding_pnl_e2']:+.2f}, Fee:-${s['fees_paid_e2']:.2f})")

        # Projected daily funding income from open E1 positions
        proj_daily_usd = sum(p["notional_usd"] * (p["live_daily_carry_pct"] / 100.0) for p in s["engine1_positions"].values())
        print(f"\n--- MOTOR 1 ACIK POZISYONLAR ({len(s['engine1_positions'])}/3) | Beklenen Gunluk Fonlama Akisi: ${proj_daily_usd:+.2f}/gun ---")
        for k, p in s["engine1_positions"].items():
            net_p = p["mtm_pnl_usd"] + p["funding_earned_usd"] - p["entry_fee_usd"]
            print(
                f"  {p['base']:7s} | LONG {p['venue_long']:5s}@{p['entry_long']:.6g} + SHORT {p['venue_short']:5s}@{p['entry_short']:.6g} | "
                f"Size:${p['notional_usd']:6,.0f}/leg | Carry:{p['live_daily_carry_pct']:+.2f}%/d | "
                f"MTM:${p['mtm_pnl_usd']:+6.2f} FR:${p['funding_earned_usd']:+5.2f} Net:${net_p:+6.2f} | MaxMove:{p['leg_move_pct']:.2f}% | Next:{p['next_settle_info']}"
            )

        print(f"\n--- MOTOR 2 ACIK POZISYONLAR ({len(s['engine2_positions'])}/6) [Donchian 20/10 Vol-Agirlikli] ---")
        for b, p in s["engine2_positions"].items():
            tag = "LONG " if p["dir"] == 1 else "SHORT"
            net_p = p["mtm_pnl_usd"] + p["funding_earned_usd"] - p["entry_fee_usd"]
            print(
                f"  {b:7s} | {tag} Bybit @{p['entry_price']:.6g} -> {p.get('live_price',p['entry_price']):.6g} | "
                f"Size:${p['notional_usd']:6,.0f} (Vol:{p['daily_vol_pct']:.1f}%) | Stop10d:{p['stop_channel']:.6g} | "
                f"MTM:${p['mtm_pnl_usd']:+6.2f} FR:${p['funding_earned_usd']:+5.2f} Net:${net_p:+6.2f}"
            )
        print("=" * 92, flush=True)

    def render_dashboard(self, snap):
        s = self.state
        proj_daily = sum(p["notional_usd"] * (p["live_daily_carry_pct"] / 100.0) for p in s["engine1_positions"].values())
        e1_rows = ""
        for p in s["engine1_positions"].values():
            net_p = p["mtm_pnl_usd"] + p["funding_earned_usd"] - p["entry_fee_usd"]
            cls = "pos" if net_p >= 0 else "neg"
            e1_rows += f"<tr><td><b>{p['base']}</b></td><td>LONG {p['venue_long']} / SHORT {p['venue_short']}</td><td>${p['notional_usd']:,.0f}</td><td class='pos'>+{p['live_daily_carry_pct']:.2f}%/gün</td><td>{p['entry_basis_pct']:+.2f}%</td><td>${p['mtm_pnl_usd']:+.2f}</td><td>${p['funding_earned_usd']:+.2f}</td><td class='{cls}'><b>${net_p:+.2f}</b></td><td>{p['next_settle_info']}</td></tr>"
        e2_rows = ""
        for b, p in s["engine2_positions"].items():
            net_p = p["mtm_pnl_usd"] + p["funding_earned_usd"] - p["entry_fee_usd"]
            cls = "pos" if net_p >= 0 else "neg"
            tag = "LONG" if p["dir"] == 1 else "SHORT"
            e2_rows += f"<tr><td><b>{b}</b></td><td>{tag} (Bybit)</td><td>${p['notional_usd']:,.0f}</td><td>{p['entry_price']:.6g}</td><td>{p.get('live_price',0):.6g}</td><td>{p['stop_channel']:.6g}</td><td>{p['daily_vol_pct']:.1f}%</td><td class='{cls}'><b>${net_p:+.2f}</b></td></tr>"

        html = f"""<!doctype html>
<html lang="tr"><head><meta charset="utf-8"><meta http-equiv="refresh" content="30">
<title>Canlı Hibrit Demo Motoru</title>
<style>
body{{font-family:-apple-system,Segoe UI,sans-serif;background:#0f172a;color:#e2e8f0;margin:24px;}}
h1{{margin:0 0 6px 0;font-size:22px;}} .sub{{color:#94a3b8;font-size:13px;margin-bottom:20px;}}
.cards{{display:grid;grid-template-columns:repeat(4,1fr);gap:14px;margin-bottom:22px;}}
.card{{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:14px;}}
.lbl{{color:#94a3b8;font-size:12px;}} .val{{font-size:22px;font-weight:700;margin-top:4px;}}
.pos{{color:#34d399;}} .neg{{color:#f87171;}}
table{{width:100%;border-collapse:collapse;background:#1e293b;border-radius:10px;overflow:hidden;margin-bottom:22px;font-size:13px;}}
th,td{{padding:10px 12px;border-bottom:1px solid #334155;text-align:left;}} th{{background:#0b1220;color:#94a3b8;font-weight:600;}}
</style></head><body>
<h1>Canlı Hibrit Demo Hesap Paneli</h1>
<div class="sub">Son Güncelleme: {snap['ts']} | Tick #{s['tick_count']} | Gerçek Mainnet L2 Emir Defteri & Fonlama Simülasyonu</div>
<div class="cards">
  <div class="card"><div class="lbl">Toplam Demo Bakiye</div><div class="val">${snap['tot_eq']:,.2f}</div><div class="{'pos' if snap['tot_pnl']>=0 else 'neg'}">{snap['tot_pnl']:+.2f}$ ({snap['tot_pct']:+.3f}%)</div></div>
  <div class="card"><div class="lbl">Motor 1 (Fonlama Arb - %60)</div><div class="val">${snap['e1_eq']:,.2f}</div><div class="pos">Beklenen Akış: +${proj_daily:.2f}/gün</div></div>
  <div class="card"><div class="lbl">Motor 2 (Donchian Trend - %40)</div><div class="val">${snap['e2_eq']:,.2f}</div><div class="lbl">Açık Pozisyon: {snap['e2_open']}/6</div></div>
  <div class="card"><div class="lbl">Gerçekleşen Fonlama / Komisyon</div><div class="val">${snap['funding']:+.2f}</div><div class="neg">Ödenen Komisyon: -${snap['fees']:.2f}</div></div>
</div>
<h3>Motor 1 — Delta-Nötr Fonlama Arbitrajı (Gate/MEXC ↔ Bybit, 2.5x)</h3>
<table><tr><th>Coin</th><th>Yön</th><th>Pozisyon/Bacak</th><th>Günlük Fark</th><th>Giriş Basis</th><th>MTM</th><th>Fonlama</th><th>Net K/Z</th><th>Sıradaki Ödeme</th></tr>{e1_rows or '<tr><td colspan=9>Açık pozisyon yok</td></tr>'}</table>
<h3>Motor 2 — Mid-Cap Donchian(20/10) Volatilite-Ağırlıklı Trend (Bybit, 1.5x)</h3>
<table><tr><th>Coin</th><th>Yön</th><th>Pozisyon</th><th>Giriş</th><th>Canlı Fiyat</th><th>10g Stop</th><th>Günlük Vol</th><th>Net K/Z</th></tr>{e2_rows or '<tr><td colspan=8>Açık pozisyon yok</td></tr>'}</table>
</body></html>"""
        with open(DASHBOARD_HTML, "w", encoding="utf-8") as f:
            f.write(html)


def main():
    p = argparse.ArgumentParser(description="Canli Hibrit Demo Hesap Motoru")
    p.add_argument("--capital", type=float, default=10000.0, help="Baslangic demo sermayesi USD")
    p.add_argument("--reset", action="store_true", help="Demo hesabi sifirla")
    p.add_argument("--once", action="store_true", help="Tek canli tarama/guncelleme calistir")
    p.add_argument("--status", action="store_true", help="Mevcut durumu goster")
    p.add_argument("--ticks", type=int, default=0, help="Belirli sayida canli tick calistir")
    p.add_argument("--interval", type=int, default=15, help="Tickler arasi bekleme saniyesi")
    p.add_argument("--loop", type=int, default=0, help="Surekli calisma araligi (saniye, orn: 300)")
    p.add_argument("--no-mexc", action="store_true", help="Yalnizca Gate<->Bybit kullan (MEXC haric)")
    args = p.parse_args()

    eng = HybridDemoEngine(initial_capital=args.capital, reset=args.reset, allow_mexc=not args.no_mexc)
    if args.status:
        eng.print_status()
        return

    if args.once:
        eng.step()
        eng.print_status()
        return

    if args.ticks > 0:
        for i in range(args.ticks):
            print(f"\n>>> CANLI TICK {i+1}/{args.ticks} ({utc_str()}) <<<", flush=True)
            eng.step()
            eng.print_status()
            if i < args.ticks - 1:
                time.sleep(args.interval)
        return

    if args.loop > 0:
        print(f"Surekli canli demo modu baslatildi (aralik: {args.loop}s). Durdurmak icin Ctrl+C.", flush=True)
        while True:
            try:
                eng.step()
                eng.print_status()
            except Exception as e:
                print(f"[HATA] {e}", flush=True)
            time.sleep(args.loop)
        return

    # Default: run once
    eng.step()
    eng.print_status()


if __name__ == "__main__":
    main()
