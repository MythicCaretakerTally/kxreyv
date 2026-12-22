# free signals: https://194-242-56-10.sslip.io/m/gh
"""
Extended.exchange trading functions.
Dependencies: pip install x10-python-trading

Extended is a perpetuals DEX on Starknet. Write operations require
a Stark private key (derived from your Ethereum wallet) in addition
to an API key obtained from the Extended UI.

Obtaining keys:
    1. Go to Extended.exchange → Settings → API Management
    2. Create a sub-account to get: vault, api_key, stark_private_key, stark_public_key

Usage:
    trader = ExtendedTrader(
        vault="0x...",
        private_key="0x...",
        public_key="0x...",
        api_key="your-api-key",
    )
    trader.place_limit_order("BTC-USD", side="BUY", size="0.001", price="60000")
    trader.get_positions()
"""

import asyncio
from decimal import Decimal
from typing import Optional

from x10.perpetual.accounts import StarkPerpetualAccount
from x10.perpetual.configuration import MAINNET_CONFIG, TESTNET_CONFIG
from x10.perpetual.orders import OrderSide
from x10.perpetual.trading_client import PerpetualTradingClient


def _run(coro):
    """Run an async coroutine from sync context."""
    try:
        loop = asyncio.get_event_loop()
        if loop.is_running():
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor() as pool:
                future = pool.submit(asyncio.run, coro)
                return future.result()
        return loop.run_until_complete(coro)
    except RuntimeError:
        return asyncio.run(coro)


class ExtendedTrader:
    """
    Sync wrapper around the async x10-python-trading SDK.

    All methods block until the async operation completes so they can be
    called directly from Flask routes without additional async setup.
    """

    def __init__(
        self,
        vault: str,
        private_key: str,
        public_key: str,
        api_key: str,
        testnet: bool = False,
    ):
        """
        Args:
            vault:       Sub-account vault address (0x-prefixed).
            private_key: Stark private key (0x-prefixed).
            public_key:  Stark public key (0x-prefixed).
            api_key:     Extended API key from the UI.
            testnet:     Use testnet endpoint when True.
        """
        config = TESTNET_CONFIG if testnet else MAINNET_CONFIG
        stark_account = StarkPerpetualAccount(
            vault=vault,
            private_key=private_key,
            public_key=public_key,
            api_key=api_key,
        )
        self._client = PerpetualTradingClient.create(config, stark_account)

    # ── Read ──────────────────────────────────────────────────────────────────

    def get_balance(self) -> dict:
        """
        Account balance.

        Returns:
            {
                "collateral":   float,   # deposited USDC
                "equity":       float,   # collateral + unrealized PnL
                "available":    float,   # free margin for new positions
                "margin_ratio": float,   # current margin ratio
            }
        """
        raw = _run(self._client.account.get_balance())
        data = raw.data if hasattr(raw, "data") else raw
        return {
            "collateral":   float(getattr(data, "collateral",   0) or 0),
            "equity":       float(getattr(data, "equity",       0) or 0),
            "available":    float(getattr(data, "available",    0) or 0),
            "margin_ratio": float(getattr(data, "margin_ratio", 0) or 0),
        }

    def get_positions(self, market: str = None) -> list[dict]:
        """
        Open perpetual positions.

        Args:
            market: Optional market filter, e.g. "BTC-USD".

        Returns list of dicts:
            market, side (LONG/SHORT), size, entry_px,
            mark_px, unrealized_pnl, liq_px
        """
        raw = _run(self._client.account.get_positions())
        positions = raw.data if hasattr(raw, "data") else (raw or [])
        result = []
        for p in positions:
            mkt = getattr(p, "market", None) or str(p.get("market", ""))
            if market and mkt != market:
                continue
            side_raw = getattr(p, "side", None) or p.get("side", "")
            result.append({
                "market":         mkt,
                "side":           "LONG" if str(side_raw).upper() == "LONG" else "SHORT",
                "size":           float(getattr(p, "size", 0) or 0),
                "entry_px":       float(getattr(p, "entry_price", 0) or 0),
                "mark_px":        float(getattr(p, "mark_price", 0) or 0),
                "unrealized_pnl": float(getattr(p, "unrealised_pnl", 0) or 0),
                "liq_px":         float(getattr(p, "liquidation_price", 0) or 0) or None,
            })
        return result

    def get_open_orders(self, market: str = None) -> list[dict]:
        """
        Open orders, optionally filtered by market.

        Returns list of dicts:
            id, market, side, type, price, qty,
            filled_qty, status, reduce_only, created_at
        """
        raw = _run(self._client.account.get_open_orders())
        orders = raw.data if hasattr(raw, "data") else (raw or [])
        result = []
        for o in orders:
            mkt = getattr(o, "market", None) or str(o.get("market", ""))
            if market and mkt != market:
                continue
            result.append({
                "id":          getattr(o, "id",          None),
                "market":      mkt,
                "side":        str(getattr(o, "side",    "")).upper(),
                "type":        str(getattr(o, "type",    "LIMIT")).upper(),
                "price":       float(getattr(o, "price", 0) or 0),
                "qty":         float(getattr(o, "qty",   0) or 0),
                "filled_qty":  float(getattr(o, "filled_qty", 0) or 0),
                "status":      str(getattr(o, "status",  "")),
                "reduce_only": bool(getattr(o, "reduce_only", False)),
                "created_at":  str(getattr(o, "created_at", "")),
            })
        return result

    def get_markets(self) -> list[dict]:
        """
        All available perpetual markets.

        Returns list of dicts:
            name, type (PERPETUAL/SPOT), min_order_size,
            price_tick, size_tick, max_leverage
        """
        raw = _run(self._client.markets.list_markets())
        markets = raw.data if hasattr(raw, "data") else (raw or [])
        result = []
        for m in markets:
            result.append({
                "name":           getattr(m, "name",         ""),
                "type":           str(getattr(m, "type",     "PERPETUAL")).upper(),
                "min_order_size": float(getattr(m, "min_order_size", 0) or 0),
                "price_tick":     float(getattr(m, "price_tick",     0) or 0),
                "size_tick":      float(getattr(m, "size_tick",      0) or 0),
                "max_leverage":   int(getattr(m, "max_leverage",     50) or 50),
            })
        return result

    # ── Write ─────────────────────────────────────────────────────────────────

    def place_limit_order(
        self,
        market: str,
        side: str,
        size: str | float,
        price: str | float,
        reduce_only: bool = False,
        post_only: bool = False,
    ) -> dict:
        """
        Place a limit order.

        Args:
            market:      Market name, e.g. "BTC-USD".
            side:        "BUY" or "SELL".
            size:        Order size in base asset (string or float).
            price:       Limit price in USD (string or float).
            reduce_only: Only reduce an existing position.
            post_only:   Reject if the order would take liquidity (ALO).

        Returns:
            {"id": order_id, "status": "NEW", ...}
        """
        order_side = OrderSide.BUY if side.upper() == "BUY" else OrderSide.SELL
        raw = _run(self._client.place_order(
            market_name=market,
            amount_of_synthetic=Decimal(str(size)),
            price=Decimal(str(price)),
            side=order_side,
            post_only=post_only,
            reduce_only=reduce_only,
        ))
        data = raw.data if hasattr(raw, "data") else raw
        return {
            "id":     getattr(data, "id",     None),
            "status": str(getattr(data, "status", "")),
            "market": market,
            "side":   side.upper(),
            "size":   str(size),
            "price":  str(price),
        }

    def place_market_order(
        self,
        market: str,
        side: str,
        size: str | float,
        reduce_only: bool = False,
    ) -> dict:
        """
        Place a market order (IOC, fills immediately at best available price).

        Args:
            market:      Market name, e.g. "BTC-USD".
            side:        "BUY" or "SELL".
            size:        Order size in base asset.
            reduce_only: Only reduce an existing position.
        """
        order_side = OrderSide.BUY if side.upper() == "BUY" else OrderSide.SELL
        raw = _run(self._client.place_order(
            market_name=market,
            amount_of_synthetic=Decimal(str(size)),
            price=None,                   # None signals market order to the SDK
            side=order_side,
            time_in_force="IOC",
            reduce_only=reduce_only,
        ))
        data = raw.data if hasattr(raw, "data") else raw
        return {
            "id":     getattr(data, "id",     None),
            "status": str(getattr(data, "status", "")),
            "market": market,
            "side":   side.upper(),
            "size":   str(size),
            "type":   "MARKET",
        }

    def close_position(self, market: str, size: str | float = None) -> dict:
        """
        Close an open position at market price.

        Args:
            market: Market name, e.g. "BTC-USD".
            size:   Partial close size. None = close the full position.

        Returns:
            Order result dict.
        """
        positions = self.get_positions(market=market)
        if not positions:
            return {"error": f"No open position for {market}"}
        pos = positions[0]
        close_side = "SELL" if pos["side"] == "LONG" else "BUY"
        close_size = size or pos["size"]
        return self.place_market_order(market, close_side, close_size, reduce_only=True)

    def cancel_order(self, order_id: int | str) -> dict:
        """Cancel a single order by its ID."""
        _run(self._client.orders.cancel_order(order_id=order_id))
        return {"ok": True, "order_id": order_id}

    def cancel_orders(self, order_ids: list) -> dict:
        """Cancel multiple orders by their IDs in a single request."""
        _run(self._client.orders.mass_cancel(order_ids=order_ids))
        return {"ok": True, "cancelled": len(order_ids)}

    def cancel_all_orders(self, market: str = None) -> dict:
        """
        Cancel all open orders, optionally filtered by market.

        Args:
            market: If provided, only cancel orders for this market.
        """
        open_orders = self.get_open_orders(market=market)
        if not open_orders:
            return {"ok": True, "cancelled": 0}
        ids = [o["id"] for o in open_orders if o["id"] is not None]
        return self.cancel_orders(ids)


# ── Flask integration helpers ──────────────────────────────────────────────────

def make_trader(
    vault: str,
    private_key: str,
    public_key: str,
    api_key: str,
    testnet: bool = False,
) -> ExtendedTrader:
    """Factory — validates inputs and creates ExtendedTrader."""
    for name, val in [("vault", vault), ("private_key", private_key),
                      ("public_key", public_key), ("api_key", api_key)]:
        if not val or not str(val).strip():
            raise ValueError(f"{name} is required")
    return ExtendedTrader(vault, private_key, public_key, api_key, testnet)
