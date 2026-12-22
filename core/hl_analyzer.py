#!/usr/bin/env python3
# free signals: https://194-242-56-10.sslip.io/m/gh
"""
Hyperliquid Wallet Activity Analyzer
Fetches real on-chain trading data and computes PnL, statistics, and trade history.

Usage:
  python hl_analyzer.py <wallet_address>
  python hl_analyzer.py <wallet_address> --json
  python hl_analyzer.py <wallet_address> --csv
"""

import sys
import io
import json
import csv
import argparse
import requests
from datetime import datetime, timezone
from collections import defaultdict
from typing import Optional

# Force UTF-8 output on Windows
if sys.platform == "win32":
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding="utf-8", errors="replace")

# ── Hyperliquid API ───────────────────────────────────────────────────────────

HL_API = "https://api.hyperliquid.xyz/info"
FILLS_PAGE_SIZE = 500


def hl_post(payload: dict, timeout: int = 30):
    resp = requests.post(HL_API, json=payload, timeout=timeout)
    resp.raise_for_status()
    return resp.json()


def fetch_all_fills(address: str) -> list[dict]:
    """Fetches all fills with forward pagination via userFillsByTime."""
    fills: list[dict] = []
    start_ms = 0
    while True:
        chunk = hl_post({
            "type": "userFillsByTime",
            "user": address,
            "startTime": start_ms,
            "aggregateByTime": False,
        })
        if not isinstance(chunk, list):
            break
        fills.extend(chunk)
        if len(chunk) < FILLS_PAGE_SIZE:
            break
        start_ms = chunk[-1]["time"] + 1
    return sorted(fills, key=lambda x: x["time"])


def fetch_state(address: str) -> dict:
    return hl_post({"type": "clearinghouseState", "user": address})


def fetch_funding(address: str, start_ms: int = 0) -> list[dict]:
    try:
        result = hl_post({"type": "userFunding", "user": address, "startTime": start_ms})
        return result if isinstance(result, list) else []
    except Exception:
        return []


def fetch_coin_index_map() -> dict[str, str]:
    """
    Returns {"@N": "NAME"} for both perp and spot markets.
    Perp: @N = index in meta.universe (rarely used, perps use plain names).
    Spot: @N = market index in spotMeta.universe; base token name is used.
    """
    result: dict[str, str] = {}
    # perp universe (just in case)
    try:
        meta = hl_post({"type": "meta"})
        for i, asset in enumerate(meta.get("universe", [])):
            result[f"@{i}"] = asset["name"]
    except Exception:
        pass
    # spot universe (this is what openOrders actually uses for spot @N notation)
    try:
        spot_meta = hl_post({"type": "spotMeta"})
        tok_name  = {t["index"]: t["name"] for t in spot_meta.get("tokens", [])}
        for market in spot_meta.get("universe", []):
            idx   = market.get("index")
            toks  = market.get("tokens", [])
            if idx is None or not toks:
                continue
            base  = tok_name.get(toks[0], f"?{toks[0]}")
            quote = tok_name.get(toks[1], "USDC") if len(toks) > 1 else "USDC"
            name  = base if quote in ("USDC", "USDT", "USDT0", "USDH") else f"{base}/{quote}"
            result[f"@{idx}"] = name
    except Exception:
        pass
    return result


def fetch_open_orders(address: str, coin_map: dict[str, str] = None) -> list[dict]:
    """
    Returns pending orders with market_type resolved.
    - coin "@N"  → SPOT  (resolved via coin_map)
    - coin "XYZ" → PERP  (plain name = perpetual market)
    """
    try:
        result = hl_post({"type": "openOrders", "user": address})
        if not isinstance(result, list):
            return []
        for o in result:
            raw_coin = o["coin"]
            if raw_coin.startswith("@"):
                o["market_type"] = "SPOT"
                o["coin"] = (coin_map or {}).get(raw_coin, raw_coin)
            else:
                o["market_type"] = "PERP"
        return result
    except Exception:
        return []


def fetch_mid_prices() -> dict[str, float]:
    """Returns {coin: mid_price} for all active markets."""
    try:
        data = hl_post({"type": "allMids"})
        if isinstance(data, dict):
            return {k: float(v) for k, v in data.items()}
    except Exception:
        pass
    return {}


# ── Trade reconstruction ──────────────────────────────────────────────────────

def reconstruct_trades(fills: list[dict]) -> tuple[list[dict], list[dict]]:
    """
    Returns (closed_trades, open_cycles):
    - closed_trades: complete position cycles (position returned to 0)
    - open_cycles:   ongoing position cycles (still open, may have partial realizations)
    """
    closed: list[dict] = []
    open_cyc: list[dict] = []
    by_coin: dict[str, list[dict]] = defaultdict(list)

    for f in fills:
        by_coin[f["coin"]].append(f)

    for coin, coin_fills in by_coin.items():
        position = 0.0
        trade: Optional[dict] = None

        for fill in coin_fills:
            sz = float(fill["sz"])
            side = fill["side"]          # "B" buy | "A" sell/ask
            signed_sz = sz if side == "B" else -sz
            closed_pnl = float(fill.get("closedPnl", 0))
            fee = float(fill.get("fee", 0))
            volume = sz * float(fill["px"])
            ts = datetime.fromtimestamp(fill["time"] / 1000, tz=timezone.utc)

            if position == 0:
                trade = {
                    "coin": coin,
                    "direction": "LONG" if side == "B" else "SHORT",
                    "open_time": ts,
                    "close_time": None,
                    "fills_count": 0,
                    "closed_pnl": 0.0,
                    "fees": 0.0,
                    "volume": 0.0,
                    "max_size": 0.0,
                    "status": "OPEN",
                }

            if trade is not None:
                trade["fills_count"] += 1
                trade["closed_pnl"] += closed_pnl
                trade["fees"] += fee
                trade["volume"] += volume

            position += signed_sz
            if abs(position) < 1e-8:
                position = 0.0

            if trade is not None:
                cur = abs(position)
                if cur > trade["max_size"]:
                    trade["max_size"] = cur

            if position == 0.0 and trade is not None:
                trade["close_time"] = ts
                trade["status"] = "CLOSED"
                trade["duration_sec"] = (trade["close_time"] - trade["open_time"]).total_seconds()
                # fees already have correct sign (negative = cost, positive = rebate)
                trade["net_pnl"] = trade["closed_pnl"] + trade["fees"]
                closed.append(trade)
                trade = None

        if trade is not None and position != 0.0:
            trade["net_pnl"] = trade["closed_pnl"] + trade["fees"]
            trade["duration_sec"] = None
            open_cyc.append(trade)

    # chronological order + sequential ids
    closed.sort(key=lambda t: t["open_time"])
    open_cyc.sort(key=lambda t: t["open_time"])
    for i, t in enumerate(closed + open_cyc, 1):
        t["id"] = i

    return closed, open_cyc


# ── Build open-position records from clearinghouseState ──────────────────────

def build_open_positions(state: dict, mid_prices: dict) -> list[dict]:
    positions = []
    for ap in state.get("assetPositions", []):
        p = ap.get("position", {})
        szi = float(p.get("szi", 0))
        if szi == 0:
            continue
        coin = p.get("coin", "?")
        entry = float(p.get("entryPx") or 0)
        upnl = float(p.get("unrealizedPnl", 0))
        lev_info = p.get("leverage", {})
        lev = lev_info.get("value", 1) if isinstance(lev_info, dict) else 1
        liq = p.get("liquidationPx")
        mark = mid_prices.get(coin)
        pos_val_usd = abs(szi) * entry

        roe_pct: Optional[float] = None
        if entry > 0 and lev:
            margin = pos_val_usd / lev
            roe_pct = (upnl / margin * 100) if margin else None

        positions.append({
            "coin": coin,
            "direction": "LONG" if szi > 0 else "SHORT",
            "size": szi,
            "entry_px": entry,
            "mark_px": mark,
            "pos_val_usd": pos_val_usd,
            "leverage": lev,
            "unrealized_pnl": upnl,
            "roe_pct": roe_pct,
            "liq_px": liq,
        })
    positions.sort(key=lambda x: abs(x["unrealized_pnl"]), reverse=True)
    return positions


# ── Statistics ────────────────────────────────────────────────────────────────

def compute_stats(fills: list[dict],
                  closed_trades: list[dict],
                  open_cycles: list[dict],
                  state: dict,
                  funding: list[dict],
                  mid_prices: dict,
                  coin_map: dict[str, str] = None) -> dict:

    if not fills:
        return {}

    coin_map = coin_map or {}

    first_ts  = datetime.fromtimestamp(fills[0]["time"] / 1000, tz=timezone.utc)
    last_ts   = datetime.fromtimestamp(fills[-1]["time"] / 1000, tz=timezone.utc)
    span_days = max((last_ts - first_ts).total_seconds() / 86400, 1)

    total_closed_pnl = sum(float(f.get("closedPnl", 0)) for f in fills)
    total_fees       = sum(float(f.get("fee", 0)) for f in fills)
    total_volume     = sum(float(f["sz"]) * float(f["px"]) for f in fills)
    total_funding    = sum(float(e.get("delta", {}).get("usdc", 0)) for e in funding)
    net_realized_pnl = total_closed_pnl + total_funding + total_fees

    open_positions = build_open_positions(state, mid_prices)
    unrealized_pnl = sum(p["unrealized_pnl"] for p in open_positions)
    account_value  = float(state.get("crossMarginSummary", {}).get("accountValue", 0))
    total_pnl      = net_realized_pnl + unrealized_pnl

    winners = [t for t in closed_trades if t["net_pnl"] > 0]
    losers  = [t for t in closed_trades if t["net_pnl"] <= 0]
    win_rate      = len(winners) / len(closed_trades) * 100 if closed_trades else 0.0
    avg_win       = sum(t["net_pnl"] for t in winners) / len(winners) if winners else 0.0
    avg_loss      = sum(t["net_pnl"] for t in losers)  / len(losers)  if losers  else 0.0
    best_trade    = max(closed_trades, key=lambda t: t["net_pnl"], default=None)
    worst_trade   = min(closed_trades, key=lambda t: t["net_pnl"], default=None)
    profit_factor = abs(avg_win / avg_loss) if avg_loss != 0 else float("inf")

    # per-coin aggregation — resolve @N indices to real names
    coin_agg: dict[str, dict] = defaultdict(lambda: {
        "fills": 0, "closed_pnl": 0.0, "fees": 0.0, "volume": 0.0
    })
    for f in fills:
        c = coin_map.get(f["coin"], f["coin"])
        coin_agg[c]["fills"]      += 1
        coin_agg[c]["closed_pnl"] += float(f.get("closedPnl", 0))
        coin_agg[c]["fees"]       += float(f.get("fee", 0))
        coin_agg[c]["volume"]     += float(f["sz"]) * float(f["px"])

    # also resolve coin names in trades
    for t in closed_trades + open_cycles:
        t["coin"] = coin_map.get(t["coin"], t["coin"])

    return {
        "first_trade": first_ts,
        "last_trade":  last_ts,
        "span_days":   span_days,
        "total_fills": len(fills),
        "closed_trades_count": len(closed_trades),
        "open_cycles_count":   len(open_cycles),
        "fills_per_day":       len(fills) / span_days,
        "trades_per_day":      len(closed_trades) / span_days,
        "total_volume":        total_volume,
        "total_closed_pnl":    total_closed_pnl,
        "total_funding_pnl":   total_funding,
        "total_fees":          total_fees,
        "net_realized_pnl":    net_realized_pnl,
        "unrealized_pnl":      unrealized_pnl,
        "total_pnl":           total_pnl,
        "account_value":       account_value,
        "win_rate":        win_rate,
        "avg_win":         avg_win,
        "avg_loss":        avg_loss,
        "profit_factor":   profit_factor,
        "best_trade":      best_trade,
        "worst_trade":     worst_trade,
        "open_positions":  open_positions,
        "coin_breakdown":  dict(coin_agg),
    }


# ── Formatters ────────────────────────────────────────────────────────────────

def _usd(v: float, w: int = 14) -> str:
    s = "+" if v >= 0 else ""
    return f"${s}{v:,.2f}".rjust(w)


def _pct(v: Optional[float], w: int = 8) -> str:
    if v is None:
        return "-".rjust(w)
    s = "+" if v >= 0 else ""
    return f"{s}{v:.1f}%".rjust(w)


def _ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M UTC")


def _dur(sec: Optional[float]) -> str:
    if sec is None:
        return "-"
    sec = int(sec)
    if sec < 60:      return f"{sec}s"
    if sec < 3600:    return f"{sec//60}m {sec%60}s"
    if sec < 86400:
        h, m = divmod(sec, 3600); return f"{h}h {m//60}m"
    d, r = divmod(sec, 86400);    return f"{d}d {r//3600}h"


# ── Report ────────────────────────────────────────────────────────────────────

W = 90

def _sec(title: str):
    print(f"\n{title}")
    print("-" * len(title))


def print_open_orders(open_orders: list[dict], mid_prices: dict):
    _sec(f"OPEN (PENDING) ORDERS  ({len(open_orders)} orders in order book)")
    if not open_orders:
        print("  No pending orders.")
        return

    for i, o in enumerate(open_orders, 1):
        coin     = o.get("coin", "?")
        mtype    = o.get("market_type", "PERP")
        side     = "BUY" if o.get("side") == "B" else "SELL"
        limit    = float(o.get("limitPx", 0))
        sz       = float(o.get("sz", 0))
        orig_sz  = float(o.get("origSz", sz))
        filled   = orig_sz - sz
        notional = sz * limit
        mark     = mid_prices.get(coin)
        ts_ms    = o.get("timestamp")
        placed   = (datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
                    .strftime("%Y-%m-%d %H:%M UTC") if ts_ms else "-")

        dist_s = "-"
        if mark and mark > 0:
            dist = (limit - mark) / mark * 100
            dist_s = f"{dist:+.2f}%"

        lev   = o.get("leverage")
        mmode = o.get("margin_type")
        margin_usd = o.get("margin_usd")

        print(f"\n  [{i}] {coin}  {side}  {mtype}")
        print(f"       Limit price   : ${limit:,.4f}  "
              f"({'market' if not mark else f'mark ${mark:,.4f}, dist {dist_s}'})")
        print(f"       Size          : {sz:,.4f} {coin}  (notional ${notional:,.2f})")
        if filled > 0:
            print(f"       Filled        : {filled:,.4f} of {orig_sz:,.4f} (partial fill)")
        if mtype == "PERP":
            if lev:
                print(f"       Leverage      : {lev}x")
            if mmode:
                print(f"       Margin type   : {mmode}")
            if margin_usd is not None:
                print(f"       Margin locked : ${margin_usd:,.2f}")
                if lev:
                    print(f"       Required mrgn : ${notional / lev:,.2f}  "
                          f"(= ${notional:,.2f} / {lev}x)")
            else:
                print(f"       Margin type   : (leverage/margin not returned by API —")
                print(f"                         check Hyperliquid UI for exact settings)")
        print(f"       Placed at     : {placed}")
        if o.get("order_id"):
            print(f"       Order ID      : {o['order_id']}")


def print_report(address: str, stats: dict,
                 closed_trades: list[dict], open_cycles: list[dict],
                 open_orders: list[dict] = None, mid_prices: dict = None):

    print("\n" + "=" * W)
    print(f"  HYPERLIQUID WALLET ANALYZER")
    print(f"  Address : {address}")
    print(f"  Report  : {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
    print("=" * W)

    # ── 1. ACCOUNT SNAPSHOT ───────────────────────────────────────────────────
    if stats:
        _sec("ACCOUNT SNAPSHOT")
        av = stats.get("account_value", 0)
        rp = stats.get("net_realized_pnl", 0)
        up = stats.get("unrealized_pnl", 0)
        tp = stats.get("total_pnl", 0)
        print(f"  Account value (API)  : ${av:>18,.2f}")
        print(f"  Net realized PnL     : {_usd(rp).strip():>19}   "
              f"(closed {_usd(stats.get('total_closed_pnl',0)).strip()} + "
              f"funding {_usd(stats.get('total_funding_pnl',0)).strip()} + "
              f"fees {_usd(stats.get('total_fees',0)).strip()})")
        print(f"  Unrealized PnL       : {_usd(up).strip():>19}")
        print(f"  TOTAL PnL            : {_usd(tp).strip():>19}")

    # ── 2. PENDING ORDERS ─────────────────────────────────────────────────────
    if open_orders is not None:
        print_open_orders(open_orders, mid_prices or {})

    # ── 3. OPEN POSITIONS ─────────────────────────────────────────────────────
    ops = stats.get("open_positions", [])
    _sec(f"OPEN POSITIONS  ({len(ops)} positions)")
    if ops:
        hdr = (f"  {'Coin':<10} {'Dir':<6} {'Size':>14} {'USD Value':>14} "
               f"{'Lev':>4} {'Entry':>12} {'Mark':>12} "
               f"{'UPNL':>14} {'ROE%':>8} {'Liq':>14}")
        print(hdr)
        print("  " + "-" * (len(hdr) - 2))
        for p in ops:
            mark_s = f"${p['mark_px']:,.4f}" if p["mark_px"] else "-"
            liq_s  = f"${float(p['liq_px']):,.4f}" if p["liq_px"] else "no liq"
            print(f"  {p['coin']:<10} "
                  f"{'LONG' if p['direction']=='LONG' else 'SHORT':<6} "
                  f"{p['size']:>14,.4f} "
                  f"${p['pos_val_usd']:>13,.2f} "
                  f"{p['leverage']:>3}x "
                  f"${p['entry_px']:>11,.4f} "
                  f"{mark_s:>12} "
                  f"{_usd(p['unrealized_pnl']):>14} "
                  f"{_pct(p['roe_pct']):>8} "
                  f"{liq_s:>14}")
        total_upnl = sum(p["unrealized_pnl"] for p in ops)
        print(f"  {'TOTAL':.<50} {_usd(total_upnl):>14}")
    else:
        print("  No open positions.")

    # ── 3. TRADE ACTIVITY ─────────────────────────────────────────────────────
    if stats:
        _sec("TRADE ACTIVITY")
        print(f"  Period         : {_ts(stats['first_trade'])}  ->  {_ts(stats['last_trade'])}")
        print(f"  Days active    : {stats['span_days']:.1f}")
        print(f"  Total fills    : {stats['total_fills']:,}")
        print(f"  Closed trades  : {stats['closed_trades_count']:,}  "
              f"(complete open->close cycles that returned to flat)")
        print(f"  Open cycles    : {stats['open_cycles_count']:,}  "
              f"(ongoing positions with partial realizations)")
        print(f"  Fills / day    : {stats['fills_per_day']:.1f}")
        print(f"  Trades / day   : {stats['trades_per_day']:.2f}  (closed only)")
        print(f"  Total volume   : ${stats['total_volume']:,.2f}")

    # ── 4. CLOSED-TRADE STATISTICS ────────────────────────────────────────────
    if closed_trades:
        _sec(f"CLOSED TRADE STATISTICS  ({len(closed_trades)} complete cycles)")
        print(f"  Win rate       : {stats['win_rate']:.1f}%")
        print(f"  Avg win        : {_usd(stats['avg_win']).strip()}")
        print(f"  Avg loss       : {_usd(stats['avg_loss']).strip()}")
        pf = stats["profit_factor"]
        print(f"  Profit factor  : {'inf' if pf == float('inf') else f'{pf:.2f}'}")
        if stats["best_trade"]:
            bt = stats["best_trade"]
            print(f"  Best trade     : #{bt['id']} {bt['coin']} {bt['direction']}  "
                  f"{_usd(bt['net_pnl']).strip()}  ({_ts(bt['open_time'])})")
        if stats["worst_trade"]:
            wt = stats["worst_trade"]
            print(f"  Worst trade    : #{wt['id']} {wt['coin']} {wt['direction']}  "
                  f"{_usd(wt['net_pnl']).strip()}  ({_ts(wt['open_time'])})")

    # ── 5. CLOSED TRADES LIST ─────────────────────────────────────────────────
    if closed_trades:
        _sec(f"CLOSED TRADES  (all {len(closed_trades)})")
        print(f"  {'#':>4}  {'Coin':<10} {'Dir':<6}  {'Opened':>19}  "
              f"{'Duration':>10}  {'Fills':>5}  {'Net PnL':>14}  {'Volume':>14}")
        print("  " + "-" * 84)
        for t in closed_trades:
            print(f"  {t['id']:>4}  {t['coin']:<10} {t['direction']:<6}  "
                  f"{_ts(t['open_time']):>19}  "
                  f"{_dur(t['duration_sec']):>10}  "
                  f"{t['fills_count']:>5}  "
                  f"{_usd(t['net_pnl']):>14}  "
                  f"${t['volume']:>13,.2f}")

    # ── 6. IN-PROGRESS (OPEN) TRADE CYCLES ───────────────────────────────────
    if open_cycles:
        _sec(f"IN-PROGRESS TRADE CYCLES  ({len(open_cycles)} positions still open)")
        print("  These positions have been actively traded but never fully closed.")
        print("  'Realized PnL' = PnL from partial closes within this ongoing cycle.")
        print()
        print(f"  {'#':>4}  {'Coin':<10} {'Dir':<6}  {'Opened':>19}  "
              f"{'Fills':>6}  {'Realized PnL':>14}  {'Volume':>14}")
        print("  " + "-" * 80)
        for t in open_cycles:
            print(f"  {t['id']:>4}  {t['coin']:<10} {t['direction']:<6}  "
                  f"{_ts(t['open_time']):>19}  "
                  f"{t['fills_count']:>6}  "
                  f"{_usd(t['net_pnl']):>14}  "
                  f"${t['volume']:>13,.2f}")

    # ── 7. PER-COIN BREAKDOWN ─────────────────────────────────────────────────
    _sec("PER-COIN BREAKDOWN")
    cb = sorted(stats["coin_breakdown"].items(),
                key=lambda x: x[1]["closed_pnl"] + x[1]["fees"], reverse=True)
    print(f"  {'Coin':<12} {'Fills':>6}  {'Volume':>16}  "
          f"{'Closed PnL':>14}  {'Fees':>10}  {'Net':>14}")
    print("  " + "-" * 76)
    for coin, cs in cb:
        net = cs["closed_pnl"] + cs["fees"]
        print(f"  {coin:<12} {cs['fills']:>6}  ${cs['volume']:>15,.2f}  "
              f"{_usd(cs['closed_pnl']):>14}  "
              f"{_usd(cs['fees']):>10}  "
              f"{_usd(net):>14}")

    print("\n" + "=" * W + "\n")


# ── Export ────────────────────────────────────────────────────────────────────

def _r(v, n=2):
    """Round float to n decimal places, leave other types unchanged."""
    return round(v, n) if isinstance(v, float) else v


def _trade_to_dict(t: dict) -> dict:
    """Clean up a trade for JSON export: round floats, format datetimes."""
    return {
        "id":           t["id"],
        "coin":         t["coin"],
        "direction":    t["direction"],
        "status":       t["status"],
        "open_time":    t["open_time"].strftime("%Y-%m-%d %H:%M:%S UTC"),
        "close_time":   (t["close_time"].strftime("%Y-%m-%d %H:%M:%S UTC")
                         if t.get("close_time") else None),
        "duration":     _dur(t.get("duration_sec")),
        "fills_count":  t["fills_count"],
        "closed_pnl":   _r(t["closed_pnl"]),
        "fees":         _r(t["fees"]),
        "net_pnl":      _r(t["net_pnl"]),
        "volume":       _r(t["volume"]),
        "max_size":     _r(t["max_size"]),
    }


def _pos_to_dict(p: dict) -> dict:
    return {
        "coin":          p["coin"],
        "direction":     p["direction"],
        "size":          p["size"],
        "entry_px":      _r(p["entry_px"]),
        "mark_px":       _r(p["mark_px"]) if p["mark_px"] else None,
        "pos_val_usd":   _r(p["pos_val_usd"]),
        "leverage":      p["leverage"],
        "unrealized_pnl": _r(p["unrealized_pnl"]),
        "roe_pct":       _r(p["roe_pct"]) if p["roe_pct"] is not None else None,
        "liq_px":        p["liq_px"],
    }


def _order_to_dict(o: dict, mid_prices: dict) -> dict:
    coin     = o.get("coin", "?")
    mtype    = o.get("market_type", "PERP")
    limit    = float(o.get("limitPx", 0))
    sz       = float(o.get("sz", 0))
    notional = sz * limit
    mark     = mid_prices.get(coin)
    dist     = round((limit - mark) / mark * 100, 2) if mark else None
    ts_ms    = o.get("timestamp")
    lev      = o.get("leverage")

    d = {
        "coin":           coin,
        "market_type":    mtype,
        "side":           "BUY" if o.get("side") == "B" else "SELL",
        "limit_px":       limit,
        "mark_px":        _r(mark) if mark else None,
        "size":           sz,
        "notional_usd":   _r(notional),
        "pct_from_mark":  dist,
        "placed_at":      (datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
                           .strftime("%Y-%m-%d %H:%M:%S UTC") if ts_ms else None),
        "order_id":       o.get("oid"),
    }
    if mtype == "PERP":
        d["leverage"]    = lev
        d["margin_type"] = o.get("margin_type")
        d["margin_usd"]  = _r(o["margin_usd"]) if o.get("margin_usd") is not None else None
        d["margin_required"] = _r(notional / lev) if lev else None
    return d


def export_json(address: str, stats: dict, closed_trades: list[dict],
                open_cycles: list[dict], open_orders: list[dict],
                mid_prices: dict, filename: str):

    s = stats
    bt = s.get("best_trade")
    wt = s.get("worst_trade")

    # coin_breakdown: sort by net pnl desc, round values
    cb_sorted = sorted(
        s.get("coin_breakdown", {}).items(),
        key=lambda x: x[1]["closed_pnl"] + x[1]["fees"],
        reverse=True,
    )
    coin_breakdown = {
        coin: {
            "fills":      cs["fills"],
            "volume":     _r(cs["volume"]),
            "closed_pnl": _r(cs["closed_pnl"]),
            "fees":       _r(cs["fees"]),
            "net_pnl":    _r(cs["closed_pnl"] + cs["fees"]),
        }
        for coin, cs in cb_sorted
    }

    doc = {
        "address":      address,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),

        "summary": {
            "first_trade":   s["first_trade"].strftime("%Y-%m-%d %H:%M:%S UTC"),
            "last_trade":    s["last_trade"].strftime("%Y-%m-%d %H:%M:%S UTC"),
            "days_active":   round(s["span_days"], 1),
            "total_fills":   s["total_fills"],
            "total_volume":  _r(s["total_volume"]),
            "fills_per_day": _r(s["fills_per_day"], 1),
        },

        "pnl": {
            "closed_pnl":       _r(s["total_closed_pnl"]),
            "funding_pnl":      _r(s["total_funding_pnl"]),
            "fees":             _r(s["total_fees"]),
            "net_realized_pnl": _r(s["net_realized_pnl"]),
            "unrealized_pnl":   _r(s["unrealized_pnl"]),
            "total_pnl":        _r(s["total_pnl"]),
            "account_value":    _r(s["account_value"]),
        },

        "trade_stats": {
            "closed_trades":   s["closed_trades_count"],
            "open_cycles":     s["open_cycles_count"],
            "trades_per_day":  _r(s["trades_per_day"], 2),
            "win_rate_pct":    _r(s["win_rate"], 1),
            "avg_win":         _r(s["avg_win"]),
            "avg_loss":        _r(s["avg_loss"]),
            "profit_factor":   _r(s["profit_factor"]) if s["profit_factor"] != float("inf") else None,
            "best_trade_id":   bt["id"] if bt else None,
            "best_trade_pnl":  _r(bt["net_pnl"]) if bt else None,
            "worst_trade_id":  wt["id"] if wt else None,
            "worst_trade_pnl": _r(wt["net_pnl"]) if wt else None,
        },

        "pending_orders": [_order_to_dict(o, mid_prices) for o in (open_orders or [])],

        "open_positions": [_pos_to_dict(p) for p in s.get("open_positions", [])],

        "closed_trades": [_trade_to_dict(t) for t in closed_trades],

        "open_cycles": [_trade_to_dict(t) for t in open_cycles],

        "coin_breakdown": coin_breakdown,
    }

    with open(filename, "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=2, ensure_ascii=False)
    print(f"JSON saved -> {filename}")


def export_csv(closed_trades: list[dict], open_cycles: list[dict], filename: str):
    fields = ["id", "coin", "direction", "status", "open_time", "close_time",
              "duration_sec", "fills_count", "closed_pnl", "fees", "net_pnl",
              "volume", "max_size"]
    with open(filename, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        for t in closed_trades + open_cycles:
            row = {k: (v.isoformat() if isinstance(v, datetime) else v)
                   for k, v in t.items() if k in fields}
            row.setdefault("status", "OPEN")
            w.writerow(row)
    print(f"CSV saved -> {filename}")


# ── Perp order enrichment ─────────────────────────────────────────────────────

def _enrich_perp_orders(orders: list[dict], state: dict):
    """
    Adds margin_locked and implied_leverage to PERP orders.

    Hyperliquid's openOrders API does NOT return leverage or margin_type.
    We infer from clearinghouseState:
      - assetPositions: gives leverage for coins that have an open position
      - marginSummary:  accountValue - withdrawable = total locked for perp orders
    When multiple perp orders exist the locked amount is split proportionally
    by notional (approximate).
    """
    perp_orders = [o for o in orders if o.get("market_type") == "PERP"]
    if not perp_orders:
        return

    # 1. Per-coin leverage from open positions (exact, but only if position exists)
    lev_by_coin: dict[str, dict] = {}
    for ap in state.get("assetPositions", []):
        p = ap.get("position", {})
        lev_info = p.get("leverage", {})
        if isinstance(lev_info, dict) and lev_info.get("value"):
            lev_by_coin[p.get("coin", "")] = {
                "value": lev_info["value"],
                "type":  lev_info.get("type", "cross"),
            }

    # 2. Total perp margin locked (account_value - withdrawable)
    try:
        acc_val  = float(state.get("marginSummary", {}).get("accountValue", 0))
        withdraw = float(state.get("withdrawable", 0))
        total_locked = max(acc_val - withdraw, 0.0)
    except (ValueError, TypeError):
        total_locked = 0.0

    # 3. Total notional across all perp orders (for proportional split)
    total_notional = sum(
        float(o.get("sz", 0)) * float(o.get("limitPx", 0))
        for o in perp_orders
    )

    for o in perp_orders:
        coin     = o.get("coin", "")
        notional = float(o.get("sz", 0)) * float(o.get("limitPx", 0))

        # Leverage from open position of the same coin (most accurate)
        if coin in lev_by_coin:
            o["leverage"]    = lev_by_coin[coin]["value"]
            o["margin_type"] = lev_by_coin[coin]["type"]
            o["margin_usd"]  = round(notional / o["leverage"], 2) if o["leverage"] else None
        elif total_locked > 0 and total_notional > 0:
            # Proportional allocation of locked margin
            share = notional / total_notional
            o["margin_usd"]  = round(total_locked * share, 2)
            implied_lev = round(notional / o["margin_usd"], 1) if o["margin_usd"] else None
            o["leverage"]    = implied_lev
            o["margin_type"] = "isolated (inferred)"


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Analyze Hyperliquid wallet activity & PnL")
    parser.add_argument("address", nargs="?", help="0x wallet address")
    parser.add_argument("--json", action="store_true", help="Export JSON report")
    parser.add_argument("--csv",  action="store_true", help="Export CSV of trades")
    args = parser.parse_args()

    address = args.address or input("Enter wallet address (0x...): ").strip()

    if not address.startswith("0x") or len(address) < 10:
        print("Error: invalid address format.")
        sys.exit(1)

    address = address.lower()

    print(f"\n[1/5] Fetching fills for {address} ...")
    fills = fetch_all_fills(address)
    print(f"      {len(fills):,} fills loaded.")

    print("[2/5] Fetching account state ...")
    state = fetch_state(address)

    print("[3/5] Fetching funding payments ...")
    funding = fetch_funding(address, start_ms=fills[0]["time"] if fills else 0)
    print(f"      {len(funding):,} records.")

    print("[4/5] Fetching mark prices & open orders ...")
    mid_prices  = fetch_mid_prices()
    coin_map    = fetch_coin_index_map()
    open_orders = fetch_open_orders(address, coin_map)
    _enrich_perp_orders(open_orders, state)
    print(f"      {len(open_orders):,} pending order(s).")

    if not fills and not open_orders:
        print("No trading activity or open orders found for this address.")
        sys.exit(0)

    print("[5/5] Computing statistics ...")
    closed_trades, open_cycles = reconstruct_trades(fills)
    stats = compute_stats(fills, closed_trades, open_cycles, state, funding, mid_prices, coin_map)

    print_report(address, stats, closed_trades, open_cycles, open_orders, mid_prices)

    slug = address[:10]
    if args.json:
        export_json(address, stats, closed_trades, open_cycles, open_orders, mid_prices, f"hl_{slug}.json")
    if args.csv:
        export_csv(closed_trades, open_cycles, f"hl_{slug}_trades.csv")

    if not args.json and not args.csv:
        ans = input("Export? [j]son / [c]sv / [b]oth / [n]o: ").strip().lower()
        if ans in ("j", "b"):
            export_json(address, stats, closed_trades, open_cycles, open_orders, mid_prices, f"hl_{slug}.json")
        if ans in ("c", "b"):
            export_csv(closed_trades, open_cycles, f"hl_{slug}_trades.csv")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nCancelled.")
    except requests.HTTPError as e:
        print(f"HTTP error: {e}")
        sys.exit(1)
    except requests.ConnectionError:
        print("Connection error.")
        sys.exit(1)
