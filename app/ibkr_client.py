import asyncio
import math
import httpx
from decimal import ROUND_HALF_UP, Decimal
from typing import Optional, List
from ib_async import IB, Contract, Order, OrderStatus, Trade

from .config import settings
from .ledger import LedgerRecorder, ledger_status, parse_number, rfc3339
from .logging_setup import client

log = client()

# Statuses IBKR reports while an order submission is still in flight.
_PENDING_STATUSES = (OrderStatus.PendingSubmit, OrderStatus.ApiPending)

# Account value tags a ledger snapshot is built from.
_SNAPSHOT_TAGS = {
    "NetLiquidation": "net_liq",
    "BuyingPower": "buying_power",
    "RealizedPnL": "realized_pnl",
    "UnrealizedPnL": "unrealized_pnl",
}


def _finite(value: Optional[float]) -> Optional[float]:
    """Drop NaN and infinity, which are not JSON serialisable."""
    if value is None:
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def describe_failure(trade: Trade) -> str:
    """Build a human-readable reason from the most recent IBKR log entry."""
    for entry in reversed(trade.log):
        if entry.errorCode:
            return f"{entry.message} (error {entry.errorCode})"
    return trade.orderStatus.status


def round_to_tick(price: float, min_tick: float) -> float:
    """Snap a price onto the instrument's tick grid.

    IBKR rejects off-tick prices with error 110, which surfaces as a
    ValidationError on the order rather than an exception.
    """
    if not min_tick or min_tick <= 0:
        return round(price, 2)
    step = Decimal(str(min_tick))
    snapped = (Decimal(str(price)) / step).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * step
    return float(snapped)

class IBKRClient:
    def __init__(self):
        self.ib = None
        self.webhook_client = None
        self.ledger = LedgerRecorder()
        self.account_id = settings.LEDGER_ACCOUNT_ID.strip()
        # IBKR orderId -> ledger client_order_id. Fast path only: every order
        # also carries its client_order_id in IBKR orderRef, which survives
        # restarts, so an unknown orderId falls back to orderRef.
        self._client_order_ids: dict[int, str] = {}

    async def connect(self):
        """Establish connection to IBKR Gateway"""
        self.ib = IB()
        self.webhook_client = httpx.AsyncClient()
        
        try:
            await self.ib.connectAsync(
                settings.IBKR_HOST, 
                settings.IBKR_PORT, 
                clientId=settings.IBKR_CLIENT_ID
            )
            log.info("Connected to IBKR at %s:%s", settings.IBKR_HOST, settings.IBKR_PORT)
            
            # Setup event handlers
            self.ib.execDetailsEvent += self.on_exec_details
            self.ib.orderStatusEvent += self.on_order_status

            if not self.account_id:
                accounts = self.ib.managedAccounts()
                self.account_id = accounts[0] if accounts else ""
            self.ledger.start(self)

            # Start heartbeat/reconnect monitor if needed
            # ib-insync handles most reconnection logic automatically if configured
        except Exception as e:
            log.error("Failed to connect to IBKR: %s", e)
            raise

    async def disconnect(self):
        """Close connections"""
        await self.ledger.stop()
        self.ib.disconnect()
        await self.webhook_client.aclose()

    def is_connected(self) -> bool:
        return self.ib.isConnected()

    async def qualify_contract(self, symbol: str, secType: str, currency: str, exchange: str) -> Contract:
        """Qualify a contract to ensure it has a conId"""
        contract = Contract(symbol=symbol, secType=secType, currency=currency, exchange=exchange)
        qualified = await self.ib.qualifyContractsAsync(contract)
        if not qualified:
            raise ValueError(f"Contract not found: {symbol}")
        return qualified[0]

    async def get_min_tick(self, contract: Contract) -> float:
        """Fetch the minimum price increment IBKR accepts for a contract"""
        details = await self.ib.reqContractDetailsAsync(contract)
        return details[0].minTick if details else 0.0

    async def on_exec_details(self, trade, fill):
        """Handle execution details and push to webhook and ledger"""
        log.info("Fill received: %s", fill)
        payload = {
            "permId": trade.order.permId,
            "execId": fill.execution.execId,
            "fillPrice": fill.execution.price,
            "fillQty": fill.execution.shares,
            "orderRef": trade.order.orderRef,
            "commission": fill.commissionReport.commission if fill.commissionReport else 0.0
        }
        await self.send_webhook("fills", payload)
        await self.record_ledger_fill(trade, fill)

    async def record_ledger_fill(self, trade, fill):
        """POST /ledger/fills for an execution of a proxy-placed order."""
        if not self.ledger.enabled:
            return
        order = trade.order
        execution = fill.execution
        client_order_id = (
            self._client_order_ids.get(order.orderId)
            or (order.orderRef or "").strip()
            or (getattr(execution, "orderRef", "") or "").strip()
        )
        if not client_order_id:
            log.warning(
                "Ledger fill skipped: no client_order_id for IBKR order %s",
                order.orderId,
            )
            return
        payload = {
            "exec_id": execution.execId,
            "client_order_id": client_order_id,
            "ib_order_id": order.orderId,
            "account_id": execution.acctNumber or self.account_id,
            "symbol": trade.contract.symbol,
            "side": order.action.upper(),
            "qty": execution.shares,
            "price": execution.price,
            "commission": fill.commissionReport.commission if fill.commissionReport else 0.0,
            "filled_at": rfc3339(execution.time),
        }
        status = ledger_status(trade)
        if status:
            payload["status"] = status
        await self.ledger.record_fill(payload)
        self.ledger.request_position_sync()

    async def on_order_status(self, trade):
        """Handle order status changes and push to webhook and ledger"""
        log.info("Order status changed: %s", trade.orderStatus.status)
        payload = {
            "permId": trade.order.permId,
            "status": trade.orderStatus.status,
            "remaining": trade.orderStatus.remaining
        }
        await self.send_webhook("status", payload)
        await self.record_ledger_order_status(trade)

    async def record_ledger_order_status(self, trade):
        """Update a proxy-placed order's status in the ledger."""
        if not self.ledger.enabled:
            return
        order = trade.order
        client_order_id = self._client_order_ids.get(order.orderId) or (
            order.orderRef or ""
        ).strip()
        if not client_order_id:
            return
        status = ledger_status(trade)
        if not status:
            return
        error_msg = describe_failure(trade) if status == "REJECTED" else None
        await self.ledger.update_order(
            client_order_id,
            ib_order_id=order.orderId,
            status=status,
            error_msg=error_msg,
        )

    async def send_webhook(self, event_type: str, payload: dict):
        """Send data to the configured webhook URL"""
        if not settings.WEBHOOK_URL:
            return
            
        url = f"{settings.WEBHOOK_URL}/{event_type}"
        try:
            response = await self.webhook_client.post(url, json=payload, timeout=5.0)
            response.raise_for_status()
        except Exception as e:
            log.error("Failed to send webhook %s: %s", event_type, e)

    async def get_positions(self):
        """Fetch all current positions with market price and unrealized PnL.

        IBKR pushes a portfolio update per position once account updates are
        subscribed, and each one carries the mark price and the unrealized
        PnL. Positions are matched to their portfolio item by conId.
        """
        positions = self.ib.positions()
        portfolio = {item.contract.conId: item for item in self.ib.portfolio()}

        if positions and not portfolio:
            # No portfolio update has arrived yet, ask for one.
            account = positions[0].account
            if account:
                try:
                    await asyncio.wait_for(
                        self.ib.reqAccountUpdatesAsync(account), timeout=5.0
                    )
                except Exception as e:
                    log.error("Failed to request account updates: %s", e)
                portfolio = {item.contract.conId: item for item in self.ib.portfolio()}

        result = []
        for position in positions:
            item = portfolio.get(position.contract.conId)
            result.append({
                "conId": position.contract.conId,
                "symbol": position.contract.symbol,
                "quantity": position.position,
                "averageCost": position.avgCost,
                "marketPrice": _finite(item.marketPrice) if item else None,
                "marketValue": _finite(item.marketValue) if item else None,
                "unrealizedPnL": _finite(item.unrealizedPNL) if item else None,
            })
        return result

    async def get_account_nav(self):
        """Fetch Net Liquidation Value (NAV) for the account"""
        values = self.ib.accountValues()
        # Look for NetLiquidation tag
        nav_item = next((v for v in values if v.tag == 'NetLiquidation'), None)
        if nav_item:
            return {
                "account": nav_item.account,
                "nav": float(nav_item.value),
                "currency": nav_item.currency
            }
        
        # Fallback to accountSummary if not in accountValues
        summary = self.ib.accountSummary()
        nav_item = next((s for s in summary if s.tag == 'NetLiquidation'), None)
        if nav_item:
            return {
                "account": nav_item.account,
                "nav": float(nav_item.value),
                "currency": nav_item.currency
            }
        return None

    async def get_account_snapshot_values(self):
        """Fetch the account values a ledger snapshot needs.

        accountValues is populated by the account-updates subscription; if it
        has not arrived yet, subscribe and wait briefly like get_positions does.
        """
        values = self.ib.accountValues()
        if not values and self.account_id:
            try:
                await asyncio.wait_for(
                    self.ib.reqAccountUpdatesAsync(self.account_id), timeout=5.0
                )
            except Exception as e:
                log.error("Failed to request account updates: %s", e)
            values = self.ib.accountValues()

        result = {}
        for item in values:
            key = _SNAPSHOT_TAGS.get(item.tag)
            if key is None or key in result:
                continue
            if self.account_id and item.account and item.account != self.account_id:
                continue
            if item.currency not in ("", "BASE", "USD"):
                continue
            value = parse_number(item.value)
            if value is None:
                continue
            result[key] = value

        account_id = self.account_id or next(
            (item.account for item in values if item.account), ""
        )
        if not account_id or "net_liq" not in result or "buying_power" not in result:
            return None
        return {
            "account_id": account_id,
            "net_liq": result["net_liq"],
            "buying_power": result["buying_power"],
            "realized_pnl": result.get("realized_pnl", 0.0),
            "unrealized_pnl": result.get("unrealized_pnl", 0.0),
        }

    async def get_open_trades(self):
        """Fetch all current orders as trades.

        ib_async's openOrders() returns bare Order objects, which carry
        neither the contract nor the order status. The proxy needs both, so
        openTrades() is used instead: each Trade exposes .contract and
        .orderStatus alongside .order.
        """
        trades = self.ib.openTrades()
        return trades

    async def get_order(self, order_id: int):
        """Fetch a single order by its orderId.

        Searches every known trade rather than only the open ones, so an
        order that has already filled or been cancelled still resolves.
        """
        for trade in self.ib.trades():
            if trade.order.orderId == order_id:
                return trade
        return None

    def _track_order(self, trade: Trade, client_order_id: Optional[str]) -> None:
        """Remember the ledger client_order_id for an IBKR orderId."""
        if client_order_id:
            self._client_order_ids[trade.order.orderId] = client_order_id

    async def place_order(
        self,
        contract: Contract,
        order: Order,
        client_order_id: Optional[str] = None,
    ):
        """Place an order and return the trade object"""
        trade = self.ib.placeOrder(contract, order)
        self._track_order(trade, client_order_id)
        await self.wait_for_ack(trade)
        return trade

    async def place_bracket(
        self,
        contract: Contract,
        parent: Order,
        children: List[Order],
        parent_client_order_id: Optional[str] = None,
        child_client_order_ids: Optional[List[str]] = None,
    ):
        """Place a bracket: parent held back, children linked then transmitted.

        Returns (parent_trade, child_trades) once IBKR has acknowledged or
        rejected it. Raises RuntimeError if the parent is rejected.
        """
        parent_trade = self.ib.placeOrder(contract, parent)
        self._track_order(parent_trade, parent_client_order_id)
        child_ids = child_client_order_ids or []
        # IBKR assigns the orderId synchronously in placeOrder, so the children
        # can be parented immediately without waiting on a round trip.
        child_trades = []
        for index, child in enumerate(children):
            child.parentId = parent.orderId
            child_trade = self.ib.placeOrder(contract, child)
            self._track_order(
                child_trade, child_ids[index] if index < len(child_ids) else None
            )
            child_trades.append(child_trade)

        # The last child's transmit releases the whole group, so only wait on
        # the parent: a rejected parent rejects the bracket.
        await self.wait_for_ack(parent_trade)

        if parent_trade.orderStatus.status == OrderStatus.ValidationError:
            raise RuntimeError(f"IBKR rejected the order: {describe_failure(parent_trade)}")
        return parent_trade, child_trades

    async def wait_for_ack(self, trade: Trade, timeout: float = 5.0):
        """Wait for IBKR to move a trade out of its in-flight states."""
        loop = asyncio.get_event_loop()
        deadline = loop.time() + timeout
        while trade.orderStatus.status in _PENDING_STATUSES and loop.time() < deadline:
            await asyncio.sleep(0.05)
        return trade

    async def cancel_order(self, order_id: int):
        """Cancel an order by its orderId"""
        # Find the trade object first
        for trade in self.ib.openTrades():
            if trade.order.orderId == order_id:
                self.ib.cancelOrder(trade.order)
                return True
        return False

    async def update_order(self, order_id: int, lmtPrice: Optional[float] = None, auxPrice: Optional[float] = None, totalQuantity: Optional[int] = None):
        """Update an existing order's price (limit or stop) or quantity"""
        for trade in self.ib.openTrades():
            if trade.order.orderId == order_id:
                if lmtPrice is not None:
                    trade.order.lmtPrice = lmtPrice
                if auxPrice is not None:
                    trade.order.auxPrice = auxPrice
                if totalQuantity is not None:
                    trade.order.totalQuantity = totalQuantity
                
                log.info(
                    "Updating order %s: lmtPrice=%s, auxPrice=%s, qty=%s",
                    order_id, lmtPrice, auxPrice, totalQuantity,
                )
                # Re-place the order to update it
                updated_trade = self.ib.placeOrder(trade.contract, trade.order)
                return updated_trade
        return None

    async def get_ohlc(self, symbols: List[str]) -> List[dict]:
        """Fetch OHLC data for a list of symbols for the current day"""
        tasks = [self._get_single_ohlc(symbol) for symbol in symbols]
        results = await asyncio.gather(*tasks)
        return [r for r in results if r is not None]

    async def _get_single_ohlc(self, symbol: str) -> Optional[dict]:
        """Fetch OHLC data for a single symbol for the current day"""
        try:
            contract = await self.qualify_contract(symbol, "STK", "USD", "SMART")
            # Request historical data for the last day
            bars = await self.ib.reqHistoricalDataAsync(
                contract,
                endDateTime='',
                durationStr='1 D',
                barSizeSetting='1 day',
                whatToShow='TRADES',
                useRTH=True
            )
            if bars:
                bar = bars[-1]
                return {
                    "symbol": symbol,
                    "open": bar.open,
                    "high": bar.high,
                    "low": bar.low,
                    "close": bar.close,
                    "volume": bar.volume,
                    "date": str(bar.date)
                }
            else:
                log.warn("No OHLC data found for %s", symbol)
        except Exception as e:
            log.error("Failed to get OHLC for %s: %s", symbol, e)
        return None
