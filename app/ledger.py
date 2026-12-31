"""Trading ledger recording: orders, fills, positions and daily snapshots.

The ledger SDK (``tracker``) is synchronous, so every HTTP call runs in a
worker thread. Order recording is fail-closed: the order is written to the
ledger before it is submitted to IBKR. Fills, position syncs and snapshots are
best-effort with a few retries and an error log.
"""

import asyncio
import math
import uuid
from datetime import datetime, time as dt_time, timedelta, timezone
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import tracker

from .config import settings
from .logging_setup import client

log = client()

_NY_TZ = ZoneInfo("America/New_York")
_SNAPSHOT_AT = dt_time(23, 59)
_RETRY_ATTEMPTS = 3

# IBKR order status strings -> ledger order status enum.
_IBKR_ORDER_STATUS = {
    "PendingSubmit": "PENDING",
    "ApiPending": "PENDING",
    "PendingCancel": "PENDING",
    "PreSubmitted": "SUBMITTED",
    "Submitted": "SUBMITTED",
    "ApiUpdate": "SUBMITTED",
    "Filled": "FILLED",
    "Cancelled": "CANCELLED",
    "ApiCancelled": "CANCELLED",
    "Inactive": "REJECTED",
    "ValidationError": "REJECTED",
}


def ledger_status(trade) -> Optional[str]:
    """Map an ib_async trade onto the ledger's order status enum."""
    status = _IBKR_ORDER_STATUS.get(trade.orderStatus.status)
    if (
        status == "SUBMITTED"
        and trade.orderStatus.filled > 0
        and trade.orderStatus.remaining > 0
    ):
        return "PARTIAL"
    return status


def rfc3339(ts: datetime) -> str:
    """Format a datetime as RFC 3339 UTC."""
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_number(raw: Any) -> Optional[float]:
    """Parse an IBKR account value string, dropping NaN and infinity."""
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def _next_snapshot_delay(now: datetime) -> float:
    """Seconds until the next 23:59 America/New_York."""
    local = now.astimezone(_NY_TZ)
    target = local.replace(
        hour=_SNAPSHOT_AT.hour, minute=_SNAPSHOT_AT.minute, second=0, microsecond=0
    )
    if target <= local:
        target += timedelta(days=1)
    # Compare in UTC so the delay is real elapsed time across DST changes.
    return (target.astimezone(timezone.utc) - now.astimezone(timezone.utc)).total_seconds()


class LedgerRecorder:
    def __init__(self) -> None:
        url = settings.LEDGER_URL.strip()
        self._client: Optional[tracker.Client] = (
            tracker.Client(url, settings.LEDGER_TIMEOUT) if url else None
        )
        self._sync_event: Optional[asyncio.Event] = None
        self._tasks: List[asyncio.Task] = []

    @property
    def enabled(self) -> bool:
        return self._client is not None

    def start(self, ibkr) -> None:
        """Start the periodic position sync and daily snapshot tasks."""
        if not self.enabled:
            return
        self._sync_event = asyncio.Event()
        self._tasks = [
            asyncio.create_task(self._position_sync_loop(ibkr)),
            asyncio.create_task(self._snapshot_loop(ibkr)),
        ]
        # Reconcile positions with the broker once at startup.
        self.request_position_sync()

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []

    def request_position_sync(self) -> None:
        if self._sync_event is not None:
            self._sync_event.set()

    def new_client_order_id(
        self, requested: Optional[str], order_ref: Optional[str]
    ) -> str:
        for value in (requested, order_ref):
            if value and value.strip():
                return value.strip()
        return f"ibkr-{uuid.uuid4().hex}"

    async def _position_sync_loop(self, ibkr) -> None:
        while True:
            try:
                await asyncio.wait_for(
                    self._sync_event.wait(),
                    timeout=settings.LEDGER_POSITION_SYNC_INTERVAL,
                )
            except asyncio.TimeoutError:
                pass
            self._sync_event.clear()
            try:
                await self.sync_positions(ibkr)
            except Exception as e:
                log.error("Ledger position sync failed: %s", e)

    async def _snapshot_loop(self, ibkr) -> None:
        while True:
            await asyncio.sleep(_next_snapshot_delay(datetime.now(timezone.utc)))
            try:
                await self.record_snapshot(ibkr)
            except Exception as e:
                log.error("Ledger snapshot failed: %s", e)

    async def _best_effort(self, label: str, func, *args) -> None:
        if not self.enabled:
            return
        delay = 0.5
        for attempt in range(1, _RETRY_ATTEMPTS + 1):
            try:
                await asyncio.to_thread(func, *args)
                return
            except Exception as e:
                if attempt == _RETRY_ATTEMPTS:
                    log.error("Ledger %s failed after %d attempts: %s", label, attempt, e)
                    return
                log.warning("Ledger %s attempt %d failed: %s", label, attempt, e)
                await asyncio.sleep(delay)
                delay *= 2

    async def record_order(
        self,
        *,
        client_order_id: str,
        account_id: str,
        strategy_id: str,
        symbol: str,
        side: str,
        order_type: str,
        qty: float,
        limit_price: Optional[float] = None,
        tif: str = "DAY",
    ) -> None:
        """POST /ledger/orders; raises if the ledger rejects or is unreachable."""
        if not self.enabled:
            return
        payload: Dict[str, Any] = {
            "client_order_id": client_order_id,
            "account_id": account_id,
            "strategy_id": strategy_id,
            "symbol": symbol,
            "side": side,
            "order_type": order_type,
            "qty": qty,
            "tif": tif,
            "status": "PENDING",
        }
        if limit_price is not None:
            payload["limit_price"] = limit_price
        await asyncio.to_thread(self._client.record_order, payload)

    async def update_order(
        self,
        client_order_id: str,
        *,
        ib_order_id: Optional[int] = None,
        status: Optional[str] = None,
        error_msg: Optional[str] = None,
    ) -> None:
        if not self.enabled:
            return
        payload: Dict[str, Any] = {"client_order_id": client_order_id}
        if ib_order_id is not None:
            payload["ib_order_id"] = int(ib_order_id)
        if status:
            payload["status"] = status
        if error_msg:
            payload["error_msg"] = error_msg
        await self._best_effort("order update", self._client.record_order, payload)

    async def mark_rejected(self, client_order_id: str, error_msg: str) -> None:
        await self.update_order(
            client_order_id, status="REJECTED", error_msg=error_msg
        )

    async def record_fill(self, fill: Dict[str, Any]) -> None:
        if not self.enabled:
            return
        await self._best_effort("fill record", self._client.record_fill, fill)

    async def sync_positions(self, ibkr) -> None:
        if not self.enabled or not ibkr.is_connected():
            return
        account_id = ibkr.account_id
        if not account_id:
            log.error("Ledger position sync skipped: no account id")
            return
        positions = await ibkr.get_positions()
        items: List[Dict[str, Any]] = []
        for position in positions:
            item: Dict[str, Any] = {
                "symbol": position["symbol"],
                "qty": position["quantity"],
                "avg_cost": position["averageCost"],
                "unrealized_pnl": (
                    position["unrealizedPnL"]
                    if position["unrealizedPnL"] is not None
                    else 0.0
                ),
            }
            market_price = position["marketPrice"]
            if market_price is not None and market_price > 0:
                item["market_price"] = market_price
            items.append(item)
        await self._best_effort(
            "position sync", self._client.sync_positions, account_id, items
        )

    async def record_snapshot(self, ibkr) -> None:
        if not self.enabled or not ibkr.is_connected():
            return
        values = await ibkr.get_account_snapshot_values()
        if not values:
            log.warning("Ledger snapshot skipped: account values unavailable")
            return
        payload = {
            "account_id": values["account_id"],
            "net_liq": values["net_liq"],
            "buying_power": values["buying_power"],
            "realized_pnl": values["realized_pnl"],
            "unrealized_pnl": values["unrealized_pnl"],
            "captured_at": rfc3339(datetime.now(timezone.utc)),
        }
        await self._best_effort("snapshot record", self._client.record_snapshot, payload)
