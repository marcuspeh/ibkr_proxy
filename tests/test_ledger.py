import os
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

os.environ.setdefault("LOG_DISABLED", "1")

import app.main as main
from app.ibkr_client import IBKRClient
from app.ledger import LedgerRecorder, _next_snapshot_delay, ledger_status
from app.models import BracketOrderRequest, LimitOrderRequest, MarketOrderRequest


class FakeLedgerClient:
    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def _record(self, name, *args):
        if self.fail:
            raise RuntimeError("ledger down")
        self.calls.append((name, *args))
        return {}

    def record_order(self, order):
        return self._record("record_order", order)

    def record_fill(self, fill):
        return self._record("record_fill", fill)

    def sync_positions(self, account_id, positions):
        return self._record("sync_positions", account_id, positions)

    def record_snapshot(self, snapshot):
        return self._record("record_snapshot", snapshot)


class FakeRecorder(LedgerRecorder):
    def __init__(self, client):
        self._client = client
        self._sync_event = None
        self._tasks = []

    @property
    def enabled(self):
        return self._client is not None


def make_trade(status="Submitted", filled=0, remaining=0, action="BUY", order_id=7, order_ref="", log=()):
    return SimpleNamespace(
        order=SimpleNamespace(orderId=order_id, orderRef=order_ref, action=action, permId=99),
        orderStatus=SimpleNamespace(status=status, filled=filled, remaining=remaining),
        contract=SimpleNamespace(symbol="AAPL"),
        log=list(log),
    )


def test_ledger_status_mapping():
    assert ledger_status(make_trade("Submitted")) == "SUBMITTED"
    assert ledger_status(make_trade("Submitted", filled=5, remaining=5)) == "PARTIAL"
    assert ledger_status(make_trade("Filled")) == "FILLED"
    assert ledger_status(make_trade("Cancelled")) == "CANCELLED"
    assert ledger_status(make_trade("Inactive")) == "REJECTED"
    assert ledger_status(make_trade("Bogus")) is None


def test_next_snapshot_delay_is_dst_aware():
    # 2026-03-08 00:30 EST (UTC-5) -> 23:59 EDT (UTC-4) is 22h29m away.
    before_spring = datetime(2026, 3, 8, 5, 30, tzinfo=timezone.utc)
    assert _next_snapshot_delay(before_spring) == pytest.approx(22 * 3600 + 29 * 60, abs=1)
    # 2026-11-01 00:30 EDT (UTC-4) -> 23:59 EST (UTC-5) is 24h29m away.
    before_fall = datetime(2026, 11, 1, 4, 30, tzinfo=timezone.utc)
    assert _next_snapshot_delay(before_fall) == pytest.approx(24 * 3600 + 29 * 60, abs=1)


@pytest.mark.asyncio
async def test_record_order_payload_and_fail_closed():
    fake = FakeLedgerClient()
    rec = FakeRecorder(fake)
    await rec.record_order(
        client_order_id="c1", account_id="U1", strategy_id="s", symbol="AAPL",
        side="BUY", order_type="LIMIT", qty=10, limit_price=100.5, tif="DAY",
    )
    assert fake.calls[0] == (
        "record_order",
        {
            "client_order_id": "c1", "account_id": "U1", "strategy_id": "s",
            "symbol": "AAPL", "side": "BUY", "order_type": "LIMIT", "qty": 10,
            "tif": "DAY", "status": "PENDING", "limit_price": 100.5,
        },
    )
    bad = FakeRecorder(FakeLedgerClient(fail=True))
    with pytest.raises(RuntimeError):
        await bad.record_order(
            client_order_id="c1", account_id="U1", strategy_id="s", symbol="AAPL",
            side="BUY", order_type="MARKET", qty=1,
        )


@pytest.mark.asyncio
async def test_fill_and_status_handlers():
    ibkr = IBKRClient()
    ibkr.account_id = "U1"
    fake = FakeLedgerClient()
    ibkr.ledger = FakeRecorder(fake)
    ibkr._client_order_ids[7] = "c1"

    trade = make_trade("Filled", filled=10, remaining=0)
    execution = SimpleNamespace(
        execId="e1", acctNumber="U1", shares=10, price=99.5,
        time=datetime(2026, 1, 5, 15, 30, tzinfo=timezone.utc),
    )
    fill = SimpleNamespace(
        execution=execution, commissionReport=SimpleNamespace(commission=1.0)
    )
    await ibkr.record_ledger_fill(trade, fill)
    name, payload = fake.calls[0]
    assert name == "record_fill"
    assert payload["exec_id"] == "e1"
    assert payload["client_order_id"] == "c1"
    assert payload["side"] == "BUY"
    assert payload["commission"] == 1.0
    assert payload["filled_at"] == "2026-01-05T15:30:00Z"
    assert payload["status"] == "FILLED"

    await ibkr.record_ledger_order_status(trade)
    assert fake.calls[1] == (
        "record_order",
        {"client_order_id": "c1", "ib_order_id": 7, "status": "FILLED"},
    )

    # Orders not placed through this proxy are skipped.
    await ibkr.record_ledger_order_status(make_trade("Filled", order_id=8))
    assert len(fake.calls) == 2

    # After a restart the in-memory map is empty; orderRef resolves the fill.
    restarted = IBKRClient()
    restarted.account_id = "U1"
    fake2 = FakeLedgerClient()
    restarted.ledger = FakeRecorder(fake2)
    restarted_trade = make_trade("Filled", filled=10, remaining=0, order_ref="ref9")
    execution2 = SimpleNamespace(
        execId="e2", acctNumber="U1", shares=10, price=1.0,
        time=datetime(2026, 1, 5, 15, 30, tzinfo=timezone.utc), orderRef="",
    )
    await restarted.record_ledger_fill(
        restarted_trade, SimpleNamespace(execution=execution2, commissionReport=None)
    )
    assert fake2.calls[0][1]["client_order_id"] == "ref9"

    # Or the execution's own orderRef when the trade carries none.
    execution3 = SimpleNamespace(
        execId="e3", acctNumber="U1", shares=10, price=1.0,
        time=datetime(2026, 1, 5, 15, 30, tzinfo=timezone.utc), orderRef="exec-ref",
    )
    await restarted.record_ledger_fill(
        make_trade("Filled", order_id=8, order_ref=""),
        SimpleNamespace(execution=execution3, commissionReport=None),
    )
    assert fake2.calls[1][1]["client_order_id"] == "exec-ref"


@pytest.mark.asyncio
async def test_sync_positions_maps_ibkr_payload():
    ibkr = IBKRClient()
    ibkr.account_id = "U1"
    fake = FakeLedgerClient()
    ibkr.ledger = FakeRecorder(fake)

    class FakeIBKR:
        account_id = "U1"

        def is_connected(self):
            return True

        async def get_positions(self):
            return [
                {"conId": 1, "symbol": "AAPL", "quantity": 10.0, "averageCost": 100.0,
                 "marketPrice": 101.0, "marketValue": 1010.0, "unrealizedPnL": 10.0},
                {"conId": 2, "symbol": "MSFT", "quantity": -5.0, "averageCost": 400.0,
                 "marketPrice": None, "marketValue": None, "unrealizedPnL": None},
            ]

    await ibkr.ledger.sync_positions(FakeIBKR())
    assert fake.calls[0] == (
        "sync_positions",
        "U1",
        [
            {"symbol": "AAPL", "qty": 10.0, "avg_cost": 100.0,
             "unrealized_pnl": 10.0, "market_price": 101.0},
            {"symbol": "MSFT", "qty": -5.0, "avg_cost": 400.0,
             "unrealized_pnl": 0.0},
        ],
    )


@pytest.mark.asyncio
async def test_account_snapshot_values():
    ibkr = IBKRClient()
    ibkr.account_id = "U1"
    values = [
        SimpleNamespace(account="U1", tag="NetLiquidation", value="10000.5", currency="USD"),
        SimpleNamespace(account="U1", tag="BuyingPower", value="20000", currency="USD"),
        SimpleNamespace(account="U1", tag="UnrealizedPnL", value="50.25", currency="USD"),
        SimpleNamespace(account="U1", tag="RealizedPnL", value="12.5", currency="USD"),
        SimpleNamespace(account="U1", tag="NetLiquidation", value="999", currency="BASE"),
    ]
    ibkr.ib = SimpleNamespace(accountValues=lambda: values)
    assert await ibkr.get_account_snapshot_values() == {
        "account_id": "U1", "net_liq": 10000.5, "buying_power": 20000.0,
        "realized_pnl": 12.5, "unrealized_pnl": 50.25,
    }


class FakeLedger:
    enabled = True

    def __init__(self, fail=False):
        self.calls = []
        self.fail = fail

    def new_client_order_id(self, requested, order_ref):
        return LedgerRecorder.new_client_order_id(self, requested, order_ref)

    async def record_order(self, **kwargs):
        if self.fail:
            raise RuntimeError("ledger down")
        self.calls.append(("record_order", kwargs))

    async def update_order(self, client_order_id, **kwargs):
        self.calls.append(("update_order", client_order_id, kwargs))

    async def mark_rejected(self, client_order_id, error_msg):
        self.calls.append(("mark_rejected", client_order_id, error_msg))


class FakeIBKR:
    account_id = "U1"

    def __init__(self, ledger, place_fail=False):
        self.ledger = ledger
        self.place_fail = place_fail
        self.placed = []

    async def qualify_contract(self, symbol, *args):
        return SimpleNamespace(symbol=symbol)

    async def get_min_tick(self, contract):
        return 0.01

    async def place_order(self, contract, order, client_order_id=None):
        if self.place_fail:
            raise RuntimeError("ibkr boom")
        self.placed.append(("order", client_order_id, order.orderRef))
        return SimpleNamespace(
            order=SimpleNamespace(permId=1, orderId=11),
            orderStatus=SimpleNamespace(status="Submitted", filled=0, remaining=1),
        )

    async def place_bracket(self, contract, parent, children,
                            parent_client_order_id=None, child_client_order_ids=None):
        self.placed.append((
            "bracket", parent_client_order_id, child_client_order_ids,
            parent.orderRef, [child.orderRef for child in children],
        ))
        def mk(order_id, status):
            return SimpleNamespace(
                order=SimpleNamespace(permId=order_id, orderId=order_id),
                orderStatus=SimpleNamespace(status=status, filled=0, remaining=1),
            )
        return mk(21, "Submitted"), [mk(22, "PendingSubmit"), mk(23, "PendingSubmit")]


@pytest.mark.asyncio
async def test_limit_order_aborts_when_ledger_unavailable(monkeypatch):
    fake_ibkr = FakeIBKR(FakeLedger(fail=True))
    monkeypatch.setattr(main, "ibkr", fake_ibkr)
    req = LimitOrderRequest(symbol="AAPL", action="BUY", totalQuantity=5, lmtPrice=100, orderRef="ref1")
    with pytest.raises(HTTPException) as exc:
        await main.place_limit_order(req, None)
    assert exc.value.status_code == 503
    assert fake_ibkr.placed == []


@pytest.mark.asyncio
async def test_market_order_records_then_updates(monkeypatch):
    ledger = FakeLedger()
    fake_ibkr = FakeIBKR(ledger)
    monkeypatch.setattr(main, "ibkr", fake_ibkr)
    req = MarketOrderRequest(symbol="AAPL", action="BUY", totalQuantity=5,
                             orderRef="ref1", clientOrderId="cid1", strategyId="strat")
    res = await main.place_market_order(req, None)
    assert res["orderId"] == 11
    assert [c[0] for c in ledger.calls] == ["record_order", "update_order"]
    assert ledger.calls[0][1]["client_order_id"] == "cid1"
    assert ledger.calls[0][1]["strategy_id"] == "strat"
    assert ledger.calls[0][1]["order_type"] == "MARKET"
    assert fake_ibkr.placed == [("order", "cid1", "cid1")]
    assert ledger.calls[1] == ("update_order", "cid1", {"ib_order_id": 11, "status": "SUBMITTED"})


@pytest.mark.asyncio
async def test_market_order_falls_back_to_order_ref(monkeypatch):
    ledger = FakeLedger()
    fake_ibkr = FakeIBKR(ledger)
    monkeypatch.setattr(main, "ibkr", fake_ibkr)
    req = MarketOrderRequest(symbol="AAPL", action="SELL", totalQuantity=1, orderRef="ref2")
    await main.place_market_order(req, None)
    assert ledger.calls[0][1]["client_order_id"] == "ref2"
    assert ledger.calls[0][1]["strategy_id"] == "ibkr_proxy"


@pytest.mark.asyncio
async def test_ibkr_failure_marks_order_rejected(monkeypatch):
    ledger = FakeLedger()
    monkeypatch.setattr(main, "ibkr", FakeIBKR(ledger, place_fail=True))
    req = MarketOrderRequest(symbol="AAPL", action="BUY", totalQuantity=1, orderRef="ref3")
    with pytest.raises(HTTPException) as exc:
        await main.place_market_order(req, None)
    assert exc.value.status_code == 500
    assert ledger.calls[-1] == ("mark_rejected", "ref3", "ibkr boom")


@pytest.mark.asyncio
async def test_bracket_records_three_legs(monkeypatch):
    ledger = FakeLedger()
    fake_ibkr = FakeIBKR(ledger)
    monkeypatch.setattr(main, "ibkr", fake_ibkr)
    req = BracketOrderRequest(symbol="AAPL", action="BUY", totalQuantity=10,
                              lmtPrice=100, tpPrice=110, slPrice=90, orderRef="ref4")
    await main.place_bracket_order(req, None)
    records = [c[1] for c in ledger.calls if c[0] == "record_order" and "order_type" in c[1]]
    assert [r["client_order_id"] for r in records] == ["ref4", "ref4-tp", "ref4-sl"]
    assert [(r["side"], r["order_type"], r.get("limit_price"), r["tif"]) for r in records] == [
        ("BUY", "LIMIT", 100.0, "GTC"),
        ("SELL", "LIMIT", 110.0, "GTC"),
        ("SELL", "STOP", None, "GTC"),
    ]
    assert fake_ibkr.placed == [(
        "bracket", "ref4", ["ref4-tp", "ref4-sl"],
        "ref4", ["ref4-tp", "ref4-sl"],
    )]
    updates = [(c[1], c[2]) for c in ledger.calls if c[0] == "update_order"]
    assert updates == [
        ("ref4", {"ib_order_id": 21, "status": "SUBMITTED"}),
        ("ref4-tp", {"ib_order_id": 22, "status": "PENDING"}),
        ("ref4-sl", {"ib_order_id": 23, "status": "PENDING"}),
    ]
