# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
from datetime import timedelta
import sys, os, math, json, asyncio, threading, queue, time, sqlite3, csv, io
from contextlib import contextmanager

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(BASE_DIR, "core"))

from flask import Flask, jsonify, render_template, request, Response
from flask_cors import CORS
from datetime import datetime, timezone
import core.hl_analyzer as hl
import websockets

app = Flask(__name__)
CORS(app)

HL_WS   = "wss://api.hyperliquid.xyz/ws"
DB_PATH = os.path.join(BASE_DIR, "data", "hl_analyzer.db")

# ── Database ──────────────────────────────────────────────────────────────────
@contextmanager
def _db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def _init_db():
    with _db() as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS wallets (
                address       TEXT PRIMARY KEY,
                label         TEXT,
                added_at      TEXT DEFAULT (datetime('now')),
                last_analyzed TEXT,
                last_snapshot TEXT
            );

            CREATE TABLE IF NOT EXISTS trades (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                wallet       TEXT NOT NULL,
                coin         TEXT NOT NULL,
                direction    TEXT,
                entry_px     REAL,
                exit_px      REAL,
                size         REAL,
                realized_pnl REAL,
                net_pnl      REAL,
                fee          REAL,
                opened_at    TEXT,
                closed_at    TEXT NOT NULL,
                source       TEXT DEFAULT 'live',
                UNIQUE(wallet, coin, closed_at, size)
            );
            CREATE INDEX IF NOT EXISTS idx_tr_wallet ON trades(wallet);
            CREATE INDEX IF NOT EXISTS idx_tr_wc     ON trades(wallet, coin);
            CREATE INDEX IF NOT EXISTS idx_tr_time   ON trades(wallet, closed_at DESC);

            CREATE TABLE IF NOT EXISTS positions (
                wallet         TEXT NOT NULL,
                coin           TEXT NOT NULL,
                direction      TEXT,
                size           REAL,
                entry_px       REAL,
                unrealized_pnl REAL,
                roe_pct        REAL,
                leverage       REAL,
                updated_at     TEXT DEFAULT (datetime('now')),
                PRIMARY KEY (wallet, coin)
            );

            CREATE TABLE IF NOT EXISTS order_marks (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                wallet      TEXT NOT NULL,
                oid         TEXT NOT NULL,
                coin        TEXT NOT NULL,
                market_type TEXT DEFAULT 'PERP',
                limit_px    REAL,
                mark_px     REAL,
                dist_pct    REAL,
                placed_at   TEXT,
                UNIQUE(wallet, oid)
            );
            CREATE INDEX IF NOT EXISTS idx_om_wallet ON order_marks(wallet);
            CREATE INDEX IF NOT EXISTS idx_tr_live   ON trades(wallet, closed_at DESC)
                WHERE source='live';

            CREATE TABLE IF NOT EXISTS pre_tracking_pos (
                wallet TEXT NOT NULL,
                coin   TEXT NOT NULL,
                PRIMARY KEY (wallet, coin)
            );
        """)
    # Migrations for existing DBs
    with _db() as conn:
        for col in ("last_snapshot TEXT", "leverage REAL", "margin_usd REAL"):
            try:
                conn.execute(f"ALTER TABLE wallets ADD COLUMN {col}")
            except Exception:
                pass
        for col in ("leverage REAL", "margin_usd REAL"):
            try:
                conn.execute(f"ALTER TABLE trades ADD COLUMN {col}")
            except Exception:
                pass
        try:
            conn.execute("ALTER TABLE order_marks ADD COLUMN market_type TEXT DEFAULT 'PERP'")
        except Exception:
            pass

_init_db()

# ── DB helpers ────────────────────────────────────────────────────────────────
def db_upsert_wallet(address: str):
    with _db() as conn:
        conn.execute(
            "INSERT INTO wallets(address) VALUES(?) ON CONFLICT(address) DO NOTHING",
            (address,))

def db_touch_wallet(address: str):
    with _db() as conn:
        conn.execute(
            "UPDATE wallets SET last_analyzed=datetime('now') WHERE address=?",
            (address,))

def db_list_wallets() -> list:
    with _db() as conn:
        rows = conn.execute(
            "SELECT address,label,added_at,last_analyzed FROM wallets ORDER BY added_at DESC"
        ).fetchall()
    return [dict(r) for r in rows]

def db_remove_wallet(address: str):
    with _db() as conn:
        conn.execute("DELETE FROM trades           WHERE wallet=?", (address,))
        conn.execute("DELETE FROM positions        WHERE wallet=?", (address,))
        conn.execute("DELETE FROM order_marks      WHERE wallet=?", (address,))
        conn.execute("DELETE FROM pre_tracking_pos WHERE wallet=?", (address,))
        conn.execute("DELETE FROM wallets          WHERE address=?", (address,))

def db_save_pre_tracking_pos(wallet: str, coins: list):
    with _db() as conn:
        for coin in coins:
            conn.execute(
                "INSERT OR IGNORE INTO pre_tracking_pos(wallet,coin) VALUES(?,?)",
                (wallet, coin))

def db_get_pre_tracking_pos(wallet: str) -> set:
    with _db() as conn:
        rows = conn.execute(
            "SELECT coin FROM pre_tracking_pos WHERE wallet=?", (wallet,)).fetchall()
    return {r["coin"] for r in rows}

def db_remove_pre_tracking_pos(wallet: str, coin: str):
    with _db() as conn:
        conn.execute(
            "DELETE FROM pre_tracking_pos WHERE wallet=? AND coin=?",
            (wallet, coin))

def db_save_trades_bulk(wallet: str, trades: list):
    """Upsert closed trades from reconstruct_trades (historical batch)."""
    rows = []
    for t in trades:
        closed_at = t.get("close_time")
        opened_at = t.get("open_time")
        if hasattr(closed_at, "strftime"):
            closed_at = closed_at.strftime("%Y-%m-%d %H:%M:%S")
        if hasattr(opened_at, "strftime"):
            opened_at = opened_at.strftime("%Y-%m-%d %H:%M:%S")
        if not closed_at:
            continue
        rows.append((
            wallet, t.get("coin"), t.get("direction"),
            None, None,                       # entry_px / exit_px not in reconstruct output
            t.get("max_size"),
            t.get("closed_pnl"), t.get("net_pnl"), t.get("fees"),
            opened_at, closed_at, "historical"
        ))
    if rows:
        with _db() as conn:
            conn.executemany(
                """INSERT OR IGNORE INTO trades
                   (wallet,coin,direction,entry_px,exit_px,size,
                    realized_pnl,net_pnl,fee,opened_at,closed_at,source)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                rows)

def db_save_fill(wallet: str, fill: dict, opened_at: str = None, leverage: float = None):
    """Save a single live closing fill; computes entry_px from PnL formula."""
    cpnl = float(fill.get("closedPnl", 0))
    if abs(cpnl) <= 0.001:
        return
    exit_px  = float(fill.get("px", 0))
    sz       = float(fill.get("sz", 0))
    fee      = float(fill.get("fee", 0))
    dir_str  = fill.get("dir", "")
    coin     = fill.get("coin")

    if "Long" in dir_str:
        direction = "LONG"
        entry_px  = round(exit_px - cpnl / sz, 8) if sz else None
    elif "Short" in dir_str:
        direction = "SHORT"
        entry_px  = round(exit_px + cpnl / sz, 8) if sz else None
    else:
        direction = "LONG" if fill.get("side") == "A" else "SHORT"
        entry_px  = None

    ts_ms     = fill.get("time")
    closed_at = (datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
                 .strftime("%Y-%m-%d %H:%M:%S")) if ts_ms else _now_full()
    net_pnl   = cpnl + fee

    # Fallback: look up leverage from positions table if not passed by caller
    if leverage is None:
        with _db() as conn:
            pos = conn.execute(
                "SELECT leverage FROM positions WHERE wallet=? AND coin=?",
                (wallet, coin)).fetchone()
            if pos and pos["leverage"]:
                leverage = float(pos["leverage"])

    margin_usd = None
    if leverage and leverage > 0 and sz:
        notional   = sz * (entry_px or exit_px)
        margin_usd = round(notional / leverage, 2)

    with _db() as conn:
        conn.execute(
            """INSERT OR IGNORE INTO trades
               (wallet,coin,direction,entry_px,exit_px,size,
                realized_pnl,net_pnl,fee,leverage,margin_usd,opened_at,closed_at,source)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (wallet, coin, direction,
             entry_px, exit_px, sz, cpnl, net_pnl, fee,
             leverage, margin_usd, opened_at, closed_at, "live"))

def db_save_positions(wallet: str, positions: list):
    with _db() as conn:
        conn.execute("DELETE FROM positions WHERE wallet=?", (wallet,))
        for p in positions:
            conn.execute(
                """INSERT INTO positions
                   (wallet,coin,direction,size,entry_px,unrealized_pnl,roe_pct,leverage)
                   VALUES (?,?,?,?,?,?,?,?)""",
                (wallet, p.get("coin"), p.get("direction"),
                 p.get("size"), p.get("entry_px"),
                 p.get("unrealized_pnl"), p.get("roe_pct"), p.get("leverage")))

def db_get_trades(wallet: str, coin: str = None, limit: int = 50, offset: int = 0,
                  sort_col: str = "closed_at", sort_dir: str = "desc",
                  since_tracking: bool = True) -> dict:
    _valid_cols = {"closed_at","opened_at","realized_pnl","net_pnl","fee",
                   "coin","leverage","margin_usd","size","exit_px"}
    if sort_col not in _valid_cols:
        sort_col = "closed_at"
    dir_sql = "ASC" if sort_dir.lower() == "asc" else "DESC"

    with _db() as conn:
        since = None
        if since_tracking:
            w = conn.execute(
                "SELECT added_at FROM wallets WHERE address=?", (wallet,)).fetchone()
            if w:
                since = w["added_at"]
        filters, params = ["wallet=?"], [wallet]
        if coin:
            filters.append("coin=?"); params.append(coin)
        if since:
            filters.append("source='live'")
            filters.append("closed_at >= ?")
            params.append(since)
        where = " AND ".join(filters)
        total = conn.execute(
            f"SELECT COUNT(*) AS n FROM trades WHERE {where}", params
        ).fetchone()["n"]
        rows = conn.execute(
            f"SELECT * FROM trades WHERE {where} ORDER BY {sort_col} {dir_sql} LIMIT ? OFFSET ?",
            params + [limit, offset]
        ).fetchall()
    return {"trades": [dict(r) for r in rows], "total": total}


def db_coin_breakdown_since_tracking(wallet: str) -> list:
    with _db() as conn:
        w = conn.execute(
            "SELECT added_at FROM wallets WHERE address=?", (wallet,)).fetchone()
        if not w:
            return []
        since = w["added_at"]
        rows = conn.execute(
            """SELECT coin, COUNT(*) AS trades,
                      SUM(realized_pnl) AS realized_pnl,
                      SUM(net_pnl)      AS net_pnl,
                      SUM(fee)          AS total_fee
               FROM trades
               WHERE wallet=? AND source='live' AND closed_at >= ?
               GROUP BY coin ORDER BY net_pnl DESC""",
            (wallet, since)).fetchall()
    return [dict(r) for r in rows]

def db_wallet_summary(wallet: str) -> dict:
    """Aggregate stats per coin from DB trades."""
    with _db() as conn:
        rows = conn.execute(
            """SELECT coin,
                      COUNT(*) AS trades,
                      SUM(realized_pnl) AS realized_pnl,
                      SUM(net_pnl)      AS net_pnl,
                      SUM(fee)          AS total_fee,
                      SUM(size)         AS total_size
               FROM trades WHERE wallet=?
               GROUP BY coin ORDER BY net_pnl DESC""",
            (wallet,)).fetchall()
    return [dict(r) for r in rows]


def db_stats_since_tracking(wallet: str) -> dict:
    """Realized PnL/fees/trade count + unrealized from positions table."""
    with _db() as conn:
        w = conn.execute(
            "SELECT added_at FROM wallets WHERE address=?", (wallet,)).fetchone()
        if not w:
            return {}
        since = w["added_at"]
        row = conn.execute(
            """SELECT COUNT(*)          AS trade_count,
                      SUM(CASE WHEN net_pnl > 0 THEN 1 ELSE 0 END) AS win_count,
                      SUM(realized_pnl) AS realized_pnl,
                      SUM(net_pnl)      AS net_pnl,
                      SUM(fee)          AS total_fee
               FROM trades
               WHERE wallet=? AND source='live' AND closed_at >= ?""",
            (wallet, since)).fetchone()
        unreal = conn.execute(
            "SELECT SUM(unrealized_pnl) AS u FROM positions WHERE wallet=?",
            (wallet,)).fetchone()
    result = dict(row) if row else {}
    result["unrealized_pnl"] = unreal["u"] if unreal else None
    return result


def db_win_streak(wallet: str) -> dict:
    """Current win/loss streak + historical max streaks since tracking."""
    with _db() as conn:
        w = conn.execute(
            "SELECT added_at FROM wallets WHERE address=?", (wallet,)).fetchone()
        if not w:
            return {"current": 0, "current_type": None, "max_win": 0, "max_loss": 0}
        since = w["added_at"]
        rows = conn.execute(
            """SELECT net_pnl FROM trades
               WHERE wallet=? AND source='live' AND closed_at >= ?
               ORDER BY closed_at ASC""",
            (wallet, since)).fetchall()
    pnls = [r["net_pnl"] or 0 for r in rows]
    if not pnls:
        return {"current": 0, "current_type": None, "max_win": 0, "max_loss": 0}
    last_win = pnls[-1] > 0
    current = 1
    for pnl in reversed(pnls[:-1]):
        if (pnl > 0) == last_win:
            current += 1
        else:
            break
    max_win = max_loss = cur_win = cur_loss = 0
    for pnl in pnls:
        if pnl > 0:
            cur_win += 1; cur_loss = 0; max_win = max(max_win, cur_win)
        else:
            cur_loss += 1; cur_win = 0; max_loss = max(max_loss, cur_loss)
    return {
        "current":      current if last_win else -current,
        "current_type": "win" if last_win else "loss",
        "max_win":  max_win,
        "max_loss": max_loss,
    }


def db_save_order_mark(wallet: str, oid: str, coin: str,
                       limit_px: float, mark_px: float, dist_pct: float,
                       placed_at: str = None, market_type: str = "PERP"):
    with _db() as conn:
        conn.execute(
            """INSERT OR IGNORE INTO order_marks
               (wallet, oid, coin, market_type, limit_px, mark_px, dist_pct, placed_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (wallet, oid, coin, market_type, limit_px, mark_px, dist_pct, placed_at))


def db_order_stats(wallet: str) -> dict:
    """Average distance between limit price and mark price at order placement, split PERP/SPOT."""
    with _db() as conn:
        by_type = conn.execute(
            """SELECT market_type,
                      COUNT(*) AS n,
                      AVG(ABS(dist_pct)) AS avg_abs_dist,
                      MIN(ABS(dist_pct)) AS min_dist,
                      MAX(ABS(dist_pct)) AS max_dist
               FROM order_marks WHERE wallet=?
               GROUP BY market_type""",
            (wallet,)).fetchall()
        per_coin = conn.execute(
            """SELECT market_type, coin, COUNT(*) AS n,
                      AVG(ABS(dist_pct)) AS avg_abs_dist,
                      AVG(dist_pct)      AS avg_dist
               FROM order_marks WHERE wallet=?
               GROUP BY market_type, coin ORDER BY market_type, n DESC LIMIT 40""",
            (wallet,)).fetchall()
        total_n = conn.execute(
            "SELECT COUNT(*) AS n FROM order_marks WHERE wallet=?",
            (wallet,)).fetchone()
    result = {"total_orders": total_n["n"] if total_n else 0, "by_type": {}, "per_coin": []}
    for r in by_type:
        mt = r["market_type"] or "PERP"
        result["by_type"][mt] = {
            "n":            r["n"],
            "avg_abs_dist": round(r["avg_abs_dist"], 3) if r["avg_abs_dist"] else None,
            "min_dist":     round(r["min_dist"], 3)     if r["min_dist"]     else None,
            "max_dist":     round(r["max_dist"], 3)     if r["max_dist"]     else None,
        }
    result["per_coin"] = [dict(r) for r in per_coin]
    return result


def db_activity(wallet: str, days: int = 30) -> dict:
    """Hourly (0-23) and daily trade counts — only trades opened since tracking started."""
    since_days = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
    with _db() as conn:
        w = conn.execute(
            "SELECT added_at FROM wallets WHERE address=?", (wallet,)).fetchone()
        since_tracking = w["added_at"] if w else "1970-01-01"
        tracking_filter = (
            "((opened_at IS NOT NULL AND opened_at >= :since_tr)"
            " OR (opened_at IS NULL AND closed_at >= :since_tr))"
        )
        hourly = conn.execute(
            f"""SELECT CAST(strftime('%H', closed_at) AS INTEGER) AS hour,
                       COUNT(*) AS cnt
                FROM trades
                WHERE wallet=:w AND date(closed_at) >= :since_days
                  AND {tracking_filter}
                GROUP BY hour ORDER BY hour""",
            {"w": wallet, "since_days": since_days, "since_tr": since_tracking}
        ).fetchall()
        daily = conn.execute(
            f"""SELECT date(closed_at) AS day, COUNT(*) AS cnt
                FROM trades
                WHERE wallet=:w AND date(closed_at) >= :since_days
                  AND {tracking_filter}
                GROUP BY day ORDER BY day""",
            {"w": wallet, "since_days": since_days, "since_tr": since_tracking}
        ).fetchall()
    return {
        "hourly": [{"hour": r["hour"], "count": r["cnt"]} for r in hourly],
        "daily":  [{"date": r["day"],  "count": r["cnt"]} for r in daily],
    }

# ── SSE broadcast ─────────────────────────────────────────────────────────────
_sse_lock   = threading.Lock()
_sse_queues: list[queue.Queue] = []

def _broadcast(event: dict):
    payload = json.dumps(event, default=str)
    with _sse_lock:
        stale = []
        for q in _sse_queues:
            try:
                q.put_nowait(payload)
            except queue.Full:
                stale.append(q)
        for q in stale:
            _sse_queues.remove(q)

# ── Asyncio loop ──────────────────────────────────────────────────────────────
_loop = asyncio.new_event_loop()
threading.Thread(target=_loop.run_forever, daemon=True).start()

_ws_tasks: dict[str, asyncio.Task] = {}


async def _watch_wallet(address: str):
    subs = [
        {"type": "webData2",     "user": address},
        {"type": "orderUpdates", "user": address},
        {"type": "userFills",    "user": address},
    ]
    _known_oids: set  = set()
    _pre_coins: set   = db_get_pre_tracking_pos(address)
    _pos_state: dict  = {}   # coin → {opened_at, avg_entry_px, total_size}
    _pos_lev: dict    = {}   # coin → leverage float (from latest webData2)

    while True:
        try:
            async with websockets.connect(HL_WS, ping_interval=20,
                                          ping_timeout=15, open_timeout=10) as ws:
                for sub in subs:
                    await ws.send(json.dumps({"method": "subscribe",
                                              "subscription": sub}))
                _broadcast({"type": "status", "wallet": address,
                            "status": "connected", "ts": _now()})

                async for raw in ws:
                    msg  = json.loads(raw)
                    ch   = msg.get("channel", "")
                    data = msg.get("data")

                    if ch in ("pong", "subscriptionResponse"):
                        continue

                    if ch == "webData2" and data:
                        # Update leverage cache + init pos_state from WS snapshot (reconnect)
                        for ap in (data.get("assetPositions") or []):
                            pos  = ap.get("position", {})
                            coin = pos.get("coin")
                            szi  = float(pos.get("szi", 0))
                            if not coin or szi == 0:
                                continue
                            lev_obj = pos.get("leverage")
                            if lev_obj:
                                lv = lev_obj.get("value") if isinstance(lev_obj, dict) else lev_obj
                                if lv:
                                    _pos_lev[coin] = float(lv)
                            # Seed pos_state for tracked coins not yet in memory
                            if coin not in _pre_coins and coin not in _pos_state:
                                entry_px = float(pos.get("entryPx") or 0)
                                if entry_px:
                                    _pos_state[coin] = {
                                        "opened_at":    None,   # unknown before this session
                                        "avg_entry_px": entry_px,
                                        "total_size":   abs(szi),
                                    }

                        # Pre-existing positions: remove from guard when they fully close
                        if _pre_coins:
                            open_coins = {
                                ap["position"]["coin"]
                                for ap in (data.get("assetPositions") or [])
                                if ap.get("position") and float(ap["position"].get("szi", 0)) != 0
                            }
                            for coin in list(_pre_coins):
                                if coin not in open_coins:
                                    _pre_coins.discard(coin)
                                    _pos_state.pop(coin, None)
                                    db_remove_pre_tracking_pos(address, coin)

                        # Record mark price at order placement for NEW orders
                        if _mids:
                            for o in (data.get("openOrders") or []):
                                oid = str(o.get("oid", ""))
                                if not oid or oid in _known_oids:
                                    continue
                                _known_oids.add(oid)
                                coin = o.get("coin", "")
                                lx   = float(o.get("limitPx")   or 0) or None
                                tx   = float(o.get("triggerPx") or 0) or None
                                dpx  = tx or lx
                                mark_str = _mids.get(coin)
                                if mark_str and dpx:
                                    try:
                                        mark = float(mark_str)
                                        dist = round((dpx - mark) / mark * 100, 3)
                                        ts_ms = o.get("timestamp")
                                        placed_at = (
                                            datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
                                            .strftime("%Y-%m-%d %H:%M:%S")
                                        ) if ts_ms else None
                                        mtype = "SPOT" if coin.startswith("@") else "PERP"
                                        db_save_order_mark(address, oid, coin, dpx, mark,
                                                           dist, placed_at, mtype)
                                    except Exception:
                                        pass

                    if ch == "userFills" and data:
                        is_snapshot = False
                        raw_fills   = []
                        if isinstance(data, dict):
                            is_snapshot = data.get("isSnapshot", False)
                            raw_fills   = data.get("fills", [])
                        elif isinstance(data, list):
                            raw_fills = data

                        if not is_snapshot:
                            tracked = []
                            for f in raw_fills:
                                coin = f.get("coin")
                                if coin in _pre_coins:
                                    continue
                                tracked.append(f)

                                dir_str = f.get("dir", "")
                                sz      = float(f.get("sz", 0))
                                fill_px = float(f.get("px", 0))
                                ts_ms   = f.get("time")
                                fill_ts = (datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
                                           .strftime("%Y-%m-%d %H:%M:%S")) if ts_ms else _now_full()

                                if "Open" in dir_str:
                                    ex = _pos_state.get(coin)
                                    if ex and ex.get("total_size", 0) > 0.0001:
                                        # DCA: recalculate weighted average entry, keep original opened_at
                                        old_sz = ex["total_size"]
                                        old_px = ex["avg_entry_px"]
                                        new_sz = old_sz + sz
                                        ex["avg_entry_px"] = (old_sz * old_px + sz * fill_px) / new_sz
                                        ex["total_size"]   = new_sz
                                    else:
                                        _pos_state[coin] = {
                                            "opened_at":    fill_ts,
                                            "avg_entry_px": fill_px,
                                            "total_size":   sz,
                                        }

                                cpnl = float(f.get("closedPnl", 0))
                                if abs(cpnl) > 0.001:
                                    pos_info  = _pos_state.get(coin, {})
                                    opened_at = pos_info.get("opened_at")
                                    leverage  = _pos_lev.get(coin)
                                    # Reduce tracked size on partial/full close
                                    if pos_info:
                                        remaining = pos_info.get("total_size", 0) - sz
                                        if remaining <= 0.0001:
                                            _pos_state.pop(coin, None)
                                        else:
                                            pos_info["total_size"] = remaining
                                    db_save_fill(address, f,
                                                 opened_at=opened_at, leverage=leverage)

                            if isinstance(data, dict):
                                data = {**data, "fills": tracked}
                            else:
                                data = tracked

                    _broadcast({"type": "event", "wallet": address,
                                "channel": ch, "data": data, "ts": _now()})

        except asyncio.CancelledError:
            _broadcast({"type": "status", "wallet": address,
                        "status": "unsubscribed", "ts": _now()})
            return
        except Exception as exc:
            _broadcast({"type": "status", "wallet": address,
                        "status": "reconnecting", "error": str(exc),
                        "ts": _now()})
            await asyncio.sleep(5)


async def _watch_mids():
    global _mids
    last_sent = 0.0
    while True:
        try:
            async with websockets.connect(HL_WS, ping_interval=20,
                                          open_timeout=10) as ws:
                await ws.send(json.dumps({"method": "subscribe",
                                          "subscription": {"type": "allMids"}}))
                async for raw in ws:
                    msg = json.loads(raw)
                    if msg.get("channel") != "allMids":
                        continue
                    mids_data = msg.get("data", {}).get("mids", {})
                    _mids.update(mids_data)
                    now = time.monotonic()
                    if now - last_sent < 2.0:
                        continue
                    last_sent = now
                    _broadcast({"type": "prices", "data": mids_data})
        except asyncio.CancelledError:
            return
        except Exception:
            await asyncio.sleep(5)


def _subscribe(address: str) -> bool:
    if address in _ws_tasks:
        return False
    done = threading.Event()
    def go():
        if address not in _ws_tasks:
            _ws_tasks[address] = _loop.create_task(_watch_wallet(address))
        done.set()
    _loop.call_soon_threadsafe(go)
    done.wait(timeout=5)
    return True


def _unsubscribe(address: str) -> bool:
    done = threading.Event()
    def go():
        t = _ws_tasks.pop(address, None)
        if t:
            t.cancel()
        done.set()
    _loop.call_soon_threadsafe(go)
    done.wait(timeout=5)
    return True


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")

def _now_full() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _start_mids():
    if "__mids__" not in _ws_tasks:
        _ws_tasks["__mids__"] = _loop.create_task(_watch_mids())

_loop.call_soon_threadsafe(_start_mids)

# Auto-subscribe all previously tracked wallets on startup
def _auto_subscribe_all():
    for w in db_list_wallets():
        _subscribe(w["address"])

threading.Thread(target=_auto_subscribe_all, daemon=True).start()

# ── Analyze cache (in-memory, per address) ────────────────────────────────────
_analyze_cache: dict = {}   # address → {"data": dict, "ts": float}

# ── Live mid prices (updated by _watch_mids, read by order-mark logic) ─────────
_mids: dict = {}   # coin → price string

# ── Helpers ───────────────────────────────────────────────────────────────────
def _ser(obj):
    if obj is None:               return None
    if isinstance(obj, datetime): return obj.strftime("%Y-%m-%d %H:%M UTC")
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj): return None
        return round(obj, 6)
    if isinstance(obj, dict):  return {k: _ser(v) for k, v in obj.items()}
    if isinstance(obj, list):  return [_ser(v) for v in obj]
    return obj


def _normalize_order(o: dict, mid_prices: dict) -> dict:
    coin       = o.get("coin", "?")
    side       = "BUY" if o.get("side", "B") == "B" else "SELL"
    limit_px   = float(o.get("limitPx", 0)) or None
    trigger_px = float(o.get("triggerPx", 0)) or None
    # Use trigger price as the key price for stop/TP orders
    price_for_dist = trigger_px or limit_px
    sz         = float(o.get("sz", 0))
    notional   = round(sz * (price_for_dist or 0), 2) if price_for_dist else None
    mark       = mid_prices.get(coin)
    dist       = round((price_for_dist - mark) / mark * 100, 2) if (mark and price_for_dist) else None
    ts_ms      = o.get("timestamp")
    placed     = (datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
                  .strftime("%Y-%m-%d %H:%M UTC")) if ts_ms else None
    order_type = o.get("orderType", "Limit")   # "Limit","Stop Market","Take Profit Market", etc.
    tpsl       = o.get("tpsl")                  # "tp" | "sl" | None
    out = {
        "coin": coin, "market_type": o.get("market_type", "PERP"),
        "side": side, "limit_px": limit_px, "trigger_px": trigger_px,
        "mark_px": round(mark, 8) if mark else None,
        "size": sz, "notional_usd": notional, "pct_from_mark": dist,
        "placed_at": placed, "order_id": o.get("oid"),
        "leverage": o.get("leverage"), "margin_type": o.get("margin_type"),
        "margin_usd": o.get("margin_usd"),
        "order_type": order_type, "tpsl": tpsl,
    }
    if "existing_position" in o:
        out["existing_position"] = o["existing_position"]
    return out

# ── Routes ────────────────────────────────────────────────────────────────────
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/analyze", methods=["POST"])
def analyze():
    body    = request.get_json(force=True, silent=True) or {}
    address = (body.get("address") or "").strip().lower()
    if not address.startswith("0x") or len(address) < 10:
        return jsonify({"error": "Invalid 0x address"}), 400
    try:
        fills       = hl.fetch_all_fills(address)
        state       = hl.fetch_state(address)
        funding     = hl.fetch_funding(address, fills[0]["time"] if fills else 0)
        mid_prices  = hl.fetch_mid_prices()
        coin_map    = hl.fetch_coin_index_map()
        open_orders = hl.fetch_open_orders(address, coin_map)
        hl._enrich_perp_orders(open_orders, state)

        open_positions    = hl.build_open_positions(state, mid_prices)
        positions_by_coin = {p["coin"]: p for p in open_positions}

        for order in open_orders:
            pos = positions_by_coin.get(order["coin"])
            if pos:
                order["existing_position"] = pos

        open_orders = [_normalize_order(o, mid_prices) for o in open_orders]

        if fills:
            closed_trades, open_cycles = hl.reconstruct_trades(fills)
            stats = hl.compute_stats(fills, closed_trades, open_cycles,
                                     state, funding, mid_prices, coin_map)
        else:
            closed_trades, open_cycles, stats = [], [], {}

        if stats:
            for k in ("open_positions", "coin_breakdown", "best_trade", "worst_trade"):
                stats.pop(k, None)

        from collections import defaultdict
        cb: dict = defaultdict(lambda: {"fills": 0, "volume": 0.0,
                                        "closed_pnl": 0.0, "fees": 0.0})
        for f in fills:
            c = coin_map.get(f["coin"], f["coin"])
            cb[c]["fills"]      += 1
            cb[c]["closed_pnl"] += float(f.get("closedPnl", 0))
            cb[c]["fees"]       += float(f.get("fee", 0))
            cb[c]["volume"]     += float(f["sz"]) * float(f["px"])
        coin_breakdown = dict(sorted(cb.items(),
            key=lambda x: x[1]["closed_pnl"] + x[1]["fees"], reverse=True))

        # ── Persist to DB ──────────────────────────────────────────────────
        db_upsert_wallet(address)
        db_touch_wallet(address)
        db_save_trades_bulk(address, closed_trades)
        db_save_positions(address, open_positions)

        result = _ser({
            "address": address, "fills_count": len(fills), "stats": stats,
            "pending_orders": open_orders, "open_positions": open_positions,
            "closed_trades": closed_trades[-60:], "open_cycles": open_cycles,
            "coin_breakdown": coin_breakdown,
        })
        _analyze_cache[address] = {"data": result, "ts": time.time()}
        # Persist snapshot to DB so it survives server restarts
        with _db() as conn:
            conn.execute(
                "UPDATE wallets SET last_snapshot=? WHERE address=?",
                (json.dumps(result), address))
        return jsonify(result)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


# ── Analyze cache endpoint ────────────────────────────────────────────────────
@app.route("/api/analyze/<address>/cached", methods=["GET"])
def analyze_cached(address):
    addr = address.lower()
    entry = _analyze_cache.get(addr)
    if entry:
        age = int(time.time() - entry["ts"])
        return jsonify({**entry["data"], "cached": True, "cache_age_s": age})
    # Fallback: load last snapshot from DB (survives server restarts)
    with _db() as conn:
        row = conn.execute(
            "SELECT last_snapshot, last_analyzed FROM wallets WHERE address=?",
            (addr,)).fetchone()
    if row and row["last_snapshot"]:
        try:
            data = json.loads(row["last_snapshot"])
            _analyze_cache[addr] = {"data": data, "ts": time.time()}
            return jsonify({**data, "cached": True, "cache_age_s": -1,
                            "cache_source": "db"})
        except Exception:
            pass
    return jsonify({"error": "no_cache"}), 404


# ── Wallet CRUD ───────────────────────────────────────────────────────────────
@app.route("/api/wallets", methods=["GET"])
def list_wallets():
    subs = {k for k in _ws_tasks if not k.startswith("__")}
    wallets = db_list_wallets()
    for w in wallets:
        w["subscribed"] = w["address"] in subs
    return jsonify(wallets)


@app.route("/api/wallets", methods=["POST"])
def add_wallet():
    body    = request.get_json(force=True, silent=True) or {}
    address = (body.get("address") or "").strip().lower()
    label   = (body.get("label") or "").strip() or None
    if not address.startswith("0x") or len(address) < 10:
        return jsonify({"error": "Invalid address"}), 400
    db_upsert_wallet(address)
    if label:
        with _db() as conn:
            conn.execute("UPDATE wallets SET label=? WHERE address=?", (label, address))
    # Snapshot current open positions as pre-existing (their fills will be excluded)
    try:
        state = hl.fetch_state(address)
        existing_pos = hl.build_open_positions(state, {})
        coins = [p["coin"] for p in existing_pos if p.get("coin")]
        if coins:
            db_save_pre_tracking_pos(address, coins)
    except Exception:
        pass
    _subscribe(address)   # auto-subscribe WS
    subs = {k for k in _ws_tasks if not k.startswith("__")}
    wallets = db_list_wallets()
    for w in wallets:
        w["subscribed"] = w["address"] in subs
    return jsonify({"ok": True, "wallets": wallets})


@app.route("/api/wallets/<address>", methods=["PATCH"])
def update_wallet(address):
    body  = request.get_json(force=True, silent=True) or {}
    label = (body.get("label") or "").strip() or None
    with _db() as conn:
        conn.execute("UPDATE wallets SET label=? WHERE address=?",
                     (label, address.lower()))
    subs = {k for k in _ws_tasks if not k.startswith("__")}
    wallets = db_list_wallets()
    for w in wallets:
        w["subscribed"] = w["address"] in subs
    return jsonify({"ok": True, "wallets": wallets})


@app.route("/api/wallets/<address>", methods=["DELETE"])
def remove_wallet(address):
    _unsubscribe(address.lower())   # stop WS before deleting data
    db_remove_wallet(address.lower())
    _analyze_cache.pop(address.lower(), None)
    subs = {k for k in _ws_tasks if not k.startswith("__")}
    wallets = db_list_wallets()
    for w in wallets:
        w["subscribed"] = w["address"] in subs
    return jsonify({"ok": True, "wallets": wallets})


@app.route("/api/wallets/<address>/trades")
def wallet_trades(address):
    coin      = request.args.get("coin") or None
    limit     = min(int(request.args.get("limit", 50)),  500)
    offset    = max(int(request.args.get("offset", 0)),  0)
    sort_col  = request.args.get("sort", "closed_at")
    sort_dir  = request.args.get("sort_dir", "desc")
    return jsonify(db_get_trades(address.lower(), coin, limit, offset, sort_col, sort_dir))


@app.route("/api/wallets/<address>/trades.csv")
def wallet_trades_csv(address):
    addr = address.lower()
    with _db() as conn:
        w = conn.execute("SELECT added_at FROM wallets WHERE address=?", (addr,)).fetchone()
        since = w["added_at"] if w else "1970-01-01"
        rows = conn.execute(
            """SELECT coin, direction, entry_px, exit_px, size,
                      realized_pnl, net_pnl, fee, leverage, margin_usd,
                      opened_at, closed_at
               FROM trades
               WHERE wallet=? AND source='live' AND closed_at >= ?
               ORDER BY closed_at DESC""",
            (addr, since)).fetchall()
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(["Coin","Direction","Entry Px","Exit Px","Size",
                "Realized PnL","Net PnL","Fee","Leverage","Margin USD",
                "Opened At","Closed At"])
    for r in rows:
        w.writerow([r["coin"], r["direction"], r["entry_px"], r["exit_px"], r["size"],
                    r["realized_pnl"], r["net_pnl"], r["fee"], r["leverage"], r["margin_usd"],
                    r["opened_at"], r["closed_at"]])
    return Response(out.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition":
                             f"attachment; filename=trades_{addr[:8]}.csv"})


@app.route("/api/wallets/<address>/coin-breakdown")
def wallet_coin_breakdown(address):
    return jsonify(db_coin_breakdown_since_tracking(address.lower()))


@app.route("/api/wallets/<address>/stats")
def wallet_stats(address):
    addr   = address.lower()
    stats  = db_stats_since_tracking(addr)
    streak = db_win_streak(addr)
    return jsonify({**stats, "streak": streak})


@app.route("/api/wallets/<address>/summary")
def wallet_summary(address):
    return jsonify(db_wallet_summary(address.lower()))


@app.route("/api/wallets/<address>/activity")
def wallet_activity(address):
    days = min(int(request.args.get("days", 30)), 365)
    return jsonify(db_activity(address.lower(), days))


@app.route("/api/wallets/<address>/order-stats")
def wallet_order_stats(address):
    return jsonify(db_order_stats(address.lower()))


@app.route("/api/dashboard")
def dashboard():
    subs = {k for k in _ws_tasks if not k.startswith("__")}
    wallets = db_list_wallets()
    result = []
    for w in wallets:
        stats = db_stats_since_tracking(w["address"])
        result.append({
            **w,
            "subscribed": w["address"] in subs,
            "since_tracking": stats,
        })
    result.sort(key=lambda x: x["since_tracking"].get("net_pnl") or 0, reverse=True)
    return jsonify(result)


# ── Subscriptions ─────────────────────────────────────────────────────────────
@app.route("/api/subscribe", methods=["POST"])
def subscribe():
    body    = request.get_json(force=True, silent=True) or {}
    address = (body.get("address") or "").strip().lower()
    if not address.startswith("0x") or len(address) < 10:
        return jsonify({"error": "Invalid address"}), 400
    already = not _subscribe(address)
    return jsonify({"ok": True, "already": already,
                    "subscriptions": [k for k in _ws_tasks if not k.startswith("__")]})


@app.route("/api/unsubscribe", methods=["POST"])
def unsubscribe():
    body    = request.get_json(force=True, silent=True) or {}
    address = (body.get("address") or "").strip().lower()
    _unsubscribe(address)
    return jsonify({"ok": True,
                    "subscriptions": [k for k in _ws_tasks if not k.startswith("__")]})


@app.route("/api/subscriptions")
def subscriptions():
    return jsonify([k for k in _ws_tasks if not k.startswith("__")])


@app.route("/api/events")
def events():
    q: queue.Queue = queue.Queue(maxsize=300)
    with _sse_lock:
        _sse_queues.append(q)

    def gen():
        try:
            while True:
                try:
                    yield f"data: {q.get(timeout=20)}\n\n"
                except queue.Empty:
                    yield 'data: {"type":"ping"}\n\n'
        finally:
            with _sse_lock:
                if q in _sse_queues:
                    _sse_queues.remove(q)

    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache",
                             "X-Accel-Buffering": "no"})


if __name__ == "__main__":
    import argparse                                                                                                                                                                                                                                 
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=5001)
    args = p.parse_args()
    app.run(debug=False, threaded=True, port=args.port)
