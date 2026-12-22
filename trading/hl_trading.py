# 📡 Signals → https://194-242-56-10.sslip.io/m/gh
"""
Hyperliquid trading functions.
Dependencies: pip install hyperliquid-python-sdk eth_account

Usage:
    trader = HLTrader(private_key="0x...", account_address="0x...")
    trader.place_limit_order("BTC", is_buy=True, size=0.001, price=60000)
    trader.close_position("BTC")
"""

import eth_account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info
from hyperliquid.utils import constants


MAINNET_URL = constants.MAINNET_API_URL
TESTNET_URL = constants.TESTNET_API_URL

# Time-in-force options for limit orders
TIF_GTC = "Gtc"   # Good-til-canceled
TIF_IOC = "Ioc"   # Immediate-or-cancel
TIF_ALO = "Alo"   # Add-liquidity-only (post-only)


class HLTrader:
    """
    Wrapper around the Hyperliquid SDK for placing and managing orders.
    All write operations are signed with EIP-712 using the provided private key.
    """

    def __init__(self, private_key: str, account_address: str = None, testnet: bool = False):
        """
        Args:
            private_key:     Wallet private key (0x-prefixed hex string).
            account_address: Wallet address. If None, derived from private_key.
            testnet:         Use testnet endpoint when True.
        """
        api_url = TESTNET_URL if testnet else MAINNET_URL
        self._wallet = eth_account.Account.from_key(private_key)
        self._address = account_address or self._wallet.address
        self._info = Info(api_url, skip_ws=True)
        self._exchange = Exchange(self._wallet, api_url, account_address=self._address)

    # ── Read ──────────────────────────────────────────────────────────────────

    def get_state(self) -> dict:
        """Full account state: balance, positions, margin summary."""
        return self._info.user_state(self._address)

    def get_balance(self) -> float:
        """Account value (USDC) as float."""
        state = self.get_state()
        return float(state.get("marginSummary", {}).get("accountValue", 0))

    def get_positions(self) -> list[dict]:
        """
        Open perp positions.

        Returns list of dicts:
            coin, direction (LONG/SHORT), size, entry_px,
            unrealized_pnl, roe_pct, leverage
        """
        state = self.get_state()
        result = []
        for ap in state.get("assetPositions", []):
            pos = ap.get("position", {})
            szi = float(pos.get("szi", 0))
            if szi == 0:
                continue
            lev_obj = pos.get("leverage", {})
            result.append({
                "coin":           pos.get("coin"),
                "direction":      "LONG" if szi > 0 else "SHORT",
                "size":           abs(szi),
                "entry_px":       float(pos.get("entryPx") or 0),
                "unrealized_pnl": float(pos.get("unrealizedPnl") or 0),
                "roe_pct":        float(pos.get("returnOnEquity") or 0) * 100,
                "leverage":       float(lev_obj.get("value", 1)) if isinstance(lev_obj, dict) else 1,
                "liq_px":         float(pos.get("liquidationPx") or 0) or None,
                "margin_used":    float(pos.get("marginUsed") or 0),
            })
        return result

    def get_open_orders(self) -> list[dict]:
        """Open limit and trigger orders."""
        raw = self._info.open_orders(self._address)
        result = []
        for o in raw:
            result.append({
                "oid":        o.get("oid"),
                "coin":       o.get("coin"),
                "side":       "BUY" if o.get("side") == "B" else "SELL",
                "limit_px":   float(o.get("limitPx") or 0) or None,
                "trigger_px": float(o.get("triggerPx") or 0) or None,
                "size":       float(o.get("sz") or 0),
                "order_type": o.get("orderType", "Limit"),
                "tpsl":       o.get("tpsl"),
            })
        return result

    def get_mid_prices(self) -> dict[str, float]:
        """Current mid prices for all coins: {coin: price}."""
        raw = self._info.all_mids()
        return {coin: float(px) for coin, px in raw.items()}

    def get_meta(self) -> dict:
        """Exchange metadata: list of all tradeable assets with index mapping."""
        return self._info.meta()

    # ── Write ─────────────────────────────────────────────────────────────────

    def place_limit_order(
        self,
        coin: str,
        is_buy: bool,
        size: float,
        price: float,
        tif: str = TIF_GTC,
        reduce_only: bool = False,
        cloid: str = None,
    ) -> dict:
        """
        Place a limit order.

        Args:
            coin:         Asset symbol, e.g. "BTC".
            is_buy:       True for BUY, False for SELL.
            size:         Size in base asset units.
            price:        Limit price in USD.
            tif:          Time-in-force: TIF_GTC | TIF_IOC | TIF_ALO.
            reduce_only:  Only reduce an existing position.
            cloid:        Optional client order ID (hex string).

        Returns:
            SDK response dict with status and order details.
        """
        order_type = {"limit": {"tif": tif}}
        return self._exchange.order(
            coin, is_buy, size, price, order_type,
            reduce_only=reduce_only, cloid=cloid,
        )

    def place_market_order(
        self,
        coin: str,
        is_buy: bool,
        size: float,
        slippage: float = 0.05,
        cloid: str = None,
    ) -> dict:
        """
        Place a market order (IOC limit with slippage tolerance).

        Args:
            coin:      Asset symbol.
            is_buy:    True for BUY, False for SELL.
            size:      Size in base asset units.
            slippage:  Max slippage fraction (default 5%).
        """
        return self._exchange.market_open(
            coin, is_buy, size, slippage=slippage, cloid=cloid,
        )

    def close_position(
        self,
        coin: str,
        size: float = None,
        slippage: float = 0.05,
        cloid: str = None,
    ) -> dict:
        """
        Close an open position at market price.

        Args:
            coin:     Asset symbol.
            size:     Partial close size. None = close entire position.
            slippage: Max slippage fraction (default 5%).
        """
        return self._exchange.market_close(coin, sz=size, slippage=slippage, cloid=cloid)

    def cancel_order(self, coin: str, oid: int) -> dict:
        """Cancel a single order by order ID."""
        return self._exchange.cancel(coin, oid)

    def cancel_order_by_cloid(self, coin: str, cloid: str) -> dict:
        """Cancel a single order by client order ID."""
        return self._exchange.cancel_by_cloid(coin, cloid)

    def cancel_all_orders(self, coin: str = None) -> list[dict]:
        """
        Cancel all open orders, optionally filtered by coin.

        Args:
            coin: If provided, only cancel orders for this coin.

        Returns:
            List of cancel results.
        """
        open_orders = self.get_open_orders()
        if coin:
            open_orders = [o for o in open_orders if o["coin"] == coin]
        results = []
        for o in open_orders:
            res = self._exchange.cancel(o["coin"], o["oid"])
            results.append(res)
        return results

    def place_tp_sl(
        self,
        coin: str,
        is_buy: bool,
        size: float,
        tp_price: float = None,
        sl_price: float = None,
    ) -> list[dict]:
        """
        Place take-profit and/or stop-loss trigger orders for an open position.

        Args:
            coin:     Asset symbol.
            is_buy:   Direction of the CLOSING order (opposite of position).
                      For a LONG position: is_buy=False.
            size:     Size to close.
            tp_price: Take-profit trigger price.
            sl_price: Stop-loss trigger price.

        Returns:
            List of order results (one per TP/SL placed).
        """
        results = []
        if tp_price:
            order_type = {"trigger": {"isMarket": True, "triggerPx": str(tp_price), "tpsl": "tp"}}
            res = self._exchange.order(coin, is_buy, size, tp_price, order_type, reduce_only=True)
            results.append({"type": "tp", "result": res})
        if sl_price:
            order_type = {"trigger": {"isMarket": True, "triggerPx": str(sl_price), "tpsl": "sl"}}
            res = self._exchange.order(coin, is_buy, size, sl_price, order_type, reduce_only=True)
            results.append({"type": "sl", "result": res})
        return results

    def set_leverage(self, coin: str, leverage: int, is_cross: bool = True) -> dict:
        """
        Update leverage for a coin.

        Args:
            coin:     Asset symbol.
            leverage: Integer leverage (1–50 for most coins).
            is_cross: True for cross margin, False for isolated.
        """
        return self._exchange.update_leverage(leverage, coin, is_cross=is_cross)

    def set_isolated_margin(self, coin: str, amount_usd: float) -> dict:
        """Add or remove margin from an isolated position."""
        return self._exchange.update_isolated_margin(amount_usd, coin)


# ── Flask integration helpers ──────────────────────────────────────────────────
# Import and call these from web_app.py routes.

def make_trader(private_key: str, account_address: str = None, testnet: bool = False) -> HLTrader:
    """Factory — creates HLTrader, raises ValueError on bad key."""
    if not private_key or not private_key.startswith("0x"):
        raise ValueError("private_key must be a 0x-prefixed hex string")
    return HLTrader(private_key, account_address, testnet)
