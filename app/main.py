from fastapi import FastAPI, Header, HTTPException, Response
from typing import Optional, Dict, List

from .ibkr_client import IBKRClient, round_to_tick
from .config import settings
from .ledger import ledger_status
from .logging_setup import client, setup_logging, shutdown_logging
from .models import (
    LimitOrderRequest, MarketOrderRequest, BracketOrderRequest, UpdateOrderRequest,
    OrderResponse, BracketOrderResponse, PositionResponse, HealthResponse,
    OpenOrderResponse, OHLCResponse, AccountNAVResponse
)
from ib_async import LimitOrder, MarketOrder, StopOrder
from ib_async.util import UNSET_DOUBLE

from contextlib import asynccontextmanager

# Setup logging
setup_logging()
log = client()


def normalize_price(value):
    """Map ib_async's UNSET_DOUBLE sentinel to None.

    ib_async stores unset price fields as sys.float_info.max rather than
    None, so a stop order's lmtPrice and a limit order's auxPrice both come
    back as 1.79e308. Reporting that as a real price would be wrong, so the
    sentinel is translated to None for the JSON response.
    """
    if value is None or value == UNSET_DOUBLE:
        return None
    return float(value)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # IBKR initialization inside the lifespan to ensure it uses the same loop
    try:
        await ibkr.connect()
    except Exception as e:
        log.error("Startup failed: %s", e)
    yield
    await ibkr.disconnect()
    shutdown_logging()

app = FastAPI(title="IBKR Broker Proxy", lifespan=lifespan)
# Don't initialize IB() here, do it inside connect()
ibkr = IBKRClient()

# In-memory idempotency cache
idempotency_cache: Dict[str, dict] = {}

async def get_idempotent_response(x_idempotency_key: Optional[str]):
    if x_idempotency_key and x_idempotency_key in idempotency_cache:
        log.info("Returning cached response for key: %s", x_idempotency_key)
        return idempotency_cache[x_idempotency_key]
    return None

@app.get("/health", response_model=HealthResponse)
async def health(response: Response):
    is_connected = ibkr.is_connected()
    if not is_connected:
        response.status_code = 503
    return HealthResponse(
        status="connected" if is_connected else "disconnected",
        ibkr_connected=is_connected,
        client_id=settings.IBKR_CLIENT_ID
    )

@app.get("/positions", response_model=list[PositionResponse])
async def get_positions():
    if not ibkr.is_connected():
        raise HTTPException(status_code=503, detail="IBKR not connected")
    positions = await ibkr.get_positions()
    return [PositionResponse(**position) for position in positions]

@app.get("/account/nav", response_model=AccountNAVResponse)
async def get_account_nav():
    if not ibkr.is_connected():
        raise HTTPException(status_code=503, detail="IBKR not connected")
    nav_data = await ibkr.get_account_nav()
    if not nav_data:
        raise HTTPException(status_code=404, detail="NAV data not found")
    return AccountNAVResponse(**nav_data)

@app.get("/orders/open", response_model=list[OpenOrderResponse])
async def get_open_orders():
    if not ibkr.is_connected():
        raise HTTPException(status_code=503, detail="IBKR not connected")
    open_trades = await ibkr.get_open_trades()
    response = []
    for trade in open_trades:
        order = trade.order
        orderResponse = OpenOrderResponse(
            permId=order.permId,
            orderId=order.orderId,
            symbol=trade.contract.symbol,
            action=order.action,
            totalQuantity=order.totalQuantity,
            lmtPrice=normalize_price(getattr(order, 'lmtPrice', None)),
            auxPrice=normalize_price(getattr(order, 'auxPrice', None)),
            status=trade.orderStatus.status,
            remaining=trade.orderStatus.remaining
        )
        response.append(orderResponse)

    return response

@app.get("/ohlc", response_model=List[OHLCResponse])
async def get_ohlc(symbols: str):
    """
    Get OHLC data for a list of tickers for the current day.
    'symbols' should be a comma-separated string of tickers (e.g., "AAPL,MSFT,TSLA").
    """
    if not ibkr.is_connected():
        raise HTTPException(status_code=503, detail="IBKR not connected")
    
    ticker_list = [s.strip() for s in symbols.split(",") if s.strip()]
    if not ticker_list:
        raise HTTPException(status_code=400, detail="No symbols provided")
        
    ohlc_data = await ibkr.get_ohlc(ticker_list)
    return [OHLCResponse(**data) for data in ohlc_data]

@app.post("/orders/limit", response_model=OrderResponse)
async def place_limit_order(
    req: LimitOrderRequest, 
    x_idempotency_key: Optional[str] = Header(None)
):
    # Check cache
    cached = await get_idempotent_response(x_idempotency_key)
    if cached: 
        return cached

    client_order_id = ibkr.ledger.new_client_order_id(req.clientOrderId, req.orderRef)
    try:
        contract = await ibkr.qualify_contract(req.symbol, req.secType, req.currency, req.exchange)
        # Mirrored into orderRef so IBKR echoes the ledger id on executions and
        # open orders, letting fills resolve after a proxy restart.
        order = LimitOrder(
            req.action, req.totalQuantity, req.lmtPrice,
            orderRef=client_order_id,
            outsideRth=req.outsideRth,
            tif=req.tif
        )
    except Exception as e:
        log.error("Order placement failed: %s", e)
        raise HTTPException(status_code=500, detail=f"IBKR Error: {str(e)}")

    try:
        await ibkr.ledger.record_order(
            client_order_id=client_order_id,
            account_id=ibkr.account_id,
            strategy_id=(req.strategyId or "").strip() or settings.LEDGER_STRATEGY_ID,
            symbol=contract.symbol,
            side=req.action.upper(),
            order_type="LIMIT",
            qty=req.totalQuantity,
            limit_price=req.lmtPrice,
            tif=req.tif,
        )
    except Exception as e:
        log.error("Ledger order record failed; order not placed: %s", e)
        raise HTTPException(status_code=503, detail=f"Ledger unavailable: {str(e)}")

    try:
        trade = await ibkr.place_order(contract, order, client_order_id=client_order_id)
    except Exception as e:
        await ibkr.ledger.mark_rejected(client_order_id, str(e))
        log.error("Order placement failed: %s", e)
        raise HTTPException(status_code=500, detail=f"IBKR Error: {str(e)}")

    await ibkr.ledger.update_order(
        client_order_id,
        ib_order_id=trade.order.orderId,
        status=ledger_status(trade),
    )
    res = OrderResponse(
        permId=trade.order.permId,
        orderId=trade.order.orderId,
        status=trade.orderStatus.status
    ).dict()
    if x_idempotency_key:
        idempotency_cache[x_idempotency_key] = res
    return res

@app.post("/orders/market", response_model=OrderResponse)
async def place_market_order(
    req: MarketOrderRequest, 
    x_idempotency_key: Optional[str] = Header(None)
):
    cached = await get_idempotent_response(x_idempotency_key)
    if cached: 
        return cached

    client_order_id = ibkr.ledger.new_client_order_id(req.clientOrderId, req.orderRef)
    try:
        contract = await ibkr.qualify_contract(req.symbol, req.secType, req.currency, req.exchange)
        # Mirrored into orderRef so IBKR echoes the ledger id on executions and
        # open orders, letting fills resolve after a proxy restart.
        order = MarketOrder(
            req.action, req.totalQuantity,
            orderRef=client_order_id,
            outsideRth=req.outsideRth
        )
    except Exception as e:
        log.error("Order placement failed: %s", e)
        raise HTTPException(status_code=500, detail=str(e))

    try:
        await ibkr.ledger.record_order(
            client_order_id=client_order_id,
            account_id=ibkr.account_id,
            strategy_id=(req.strategyId or "").strip() or settings.LEDGER_STRATEGY_ID,
            symbol=contract.symbol,
            side=req.action.upper(),
            order_type="MARKET",
            qty=req.totalQuantity,
            tif="DAY",
        )
    except Exception as e:
        log.error("Ledger order record failed; order not placed: %s", e)
        raise HTTPException(status_code=503, detail=f"Ledger unavailable: {str(e)}")

    try:
        trade = await ibkr.place_order(contract, order, client_order_id=client_order_id)
    except Exception as e:
        await ibkr.ledger.mark_rejected(client_order_id, str(e))
        log.error("Order placement failed: %s", e)
        raise HTTPException(status_code=500, detail=str(e))

    await ibkr.ledger.update_order(
        client_order_id,
        ib_order_id=trade.order.orderId,
        status=ledger_status(trade),
    )
    res = OrderResponse(
        permId=trade.order.permId,
        orderId=trade.order.orderId,
        status=trade.orderStatus.status
    ).dict()
    if x_idempotency_key:
        idempotency_cache[x_idempotency_key] = res
    return res

@app.post("/orders/bracket", response_model=BracketOrderResponse)
async def place_bracket_order(
    req: BracketOrderRequest, 
    x_idempotency_key: Optional[str] = Header(None)
):
    cached = await get_idempotent_response(x_idempotency_key)
    if cached: return cached

    try:
        contract = await ibkr.qualify_contract(req.symbol, req.secType, req.currency, req.exchange)
        min_tick = await ibkr.get_min_tick(contract)
    except Exception as e:
        log.error("Bracket order failed: %s", e)
        raise HTTPException(status_code=500, detail=str(e))

    # ib_async ships BracketOrder as a plain NamedTuple of three orders,
    # so the legs are assembled here. Exit legs trade the opposite side.
    action = req.action.upper()
    exitAction = "SELL" if action == "BUY" else "BUY"
    parentPrice = round_to_tick(req.lmtPrice, min_tick)
    takeProfitPrice = round_to_tick(req.tpPrice, min_tick)
    stopLossPrice = round_to_tick(req.slPrice, min_tick)
    parentCid = ibkr.ledger.new_client_order_id(req.clientOrderId, req.orderRef)
    takeProfitCid = f"{parentCid}-tp"
    stopLossCid = f"{parentCid}-sl"
    # Each leg mirrors its ledger id into orderRef so fills resolve after a
    # proxy restart. Parent keeps the caller-supplied TIF; TP/SL are always GTC
    # so the protective legs survive the session. outsideRth applies to every leg.
    parent = LimitOrder(
        action, req.totalQuantity, parentPrice,
        orderRef=parentCid, outsideRth=req.outsideRth,
        tif=req.parentTif, transmit=False,
    )
    takeProfit = LimitOrder(
        exitAction, req.totalQuantity, takeProfitPrice,
        orderRef=takeProfitCid, outsideRth=req.outsideRth,
        tif="GTC", transmit=False,
    )
    stopLoss = StopOrder(
        exitAction, req.totalQuantity, stopLossPrice,
        orderRef=stopLossCid, outsideRth=req.outsideRth,
        tif="GTC", transmit=True,
    )

    strategyId = (req.strategyId or "").strip() or settings.LEDGER_STRATEGY_ID
    legs = [
        (parentCid, action, "LIMIT", parentPrice, req.parentTif),
        (takeProfitCid, exitAction, "LIMIT", takeProfitPrice, "GTC"),
        (stopLossCid, exitAction, "STOP", None, "GTC"),
    ]
    recorded = []
    try:
        for cid, side, orderType, limitPrice, tif in legs:
            await ibkr.ledger.record_order(
                client_order_id=cid,
                account_id=ibkr.account_id,
                strategy_id=strategyId,
                symbol=contract.symbol,
                side=side,
                order_type=orderType,
                qty=req.totalQuantity,
                limit_price=limitPrice,
                tif=tif,
            )
            recorded.append(cid)
    except Exception as e:
        for cid in recorded:
            await ibkr.ledger.mark_rejected(cid, str(e))
        log.error("Ledger order record failed; bracket not placed: %s", e)
        raise HTTPException(status_code=503, detail=f"Ledger unavailable: {str(e)}")

    # The parent is held back (transmit=False) so the children can be
    # linked to its orderId before anything reaches the exchange; the last
    # leg's transmit activates the whole group atomically.
    try:
        parent_trade, child_trades = await ibkr.place_bracket(
            contract, parent, [takeProfit, stopLoss],
            parent_client_order_id=parentCid,
            child_client_order_ids=[takeProfitCid, stopLossCid],
        )
    except Exception as e:
        for cid, *_ in legs:
            await ibkr.ledger.mark_rejected(cid, str(e))
        log.error("Bracket order failed: %s", e)
        raise HTTPException(status_code=500, detail=str(e))

    for cid, trade in ((parentCid, parent_trade), *zip((takeProfitCid, stopLossCid), child_trades)):
        await ibkr.ledger.update_order(
            cid,
            ib_order_id=trade.order.orderId,
            status=ledger_status(trade),
        )

    res = BracketOrderResponse(
        parentPermId=parent_trade.order.permId,
        parentOrderId=parent_trade.order.orderId,
        status=parent_trade.orderStatus.status
    ).dict()
    if x_idempotency_key:
        idempotency_cache[x_idempotency_key] = res
    return res

@app.get("/orders/{order_id}", response_model=OpenOrderResponse)
async def get_order(order_id: int):
    if not ibkr.is_connected():
        raise HTTPException(status_code=503, detail="IBKR not connected")

    trade = await ibkr.get_order(order_id)
    if not trade:
        raise HTTPException(status_code=404, detail="Order not found")

    order = trade.order
    return OpenOrderResponse(
        permId=order.permId,
        orderId=order.orderId,
        symbol=trade.contract.symbol,
        action=order.action,
        totalQuantity=order.totalQuantity,
        lmtPrice=normalize_price(getattr(order, 'lmtPrice', None)),
        auxPrice=normalize_price(getattr(order, 'auxPrice', None)),
        status=trade.orderStatus.status,
        remaining=trade.orderStatus.remaining
    )

@app.delete("/orders/{order_id}")
async def cancel_order(order_id: int):
    success = await ibkr.cancel_order(order_id)
    if not success:
        raise HTTPException(status_code=404, detail="Order not found or already cancelled")
    return {"status": "cancellation_requested", "order_id": order_id}

@app.put("/orders/{order_id}", response_model=OrderResponse)
async def update_order(order_id: int, req: UpdateOrderRequest):
    if not ibkr.is_connected():
        raise HTTPException(status_code=503, detail="IBKR not connected")
    
    trade = await ibkr.update_order(order_id, req.lmtPrice, req.auxPrice, req.totalQuantity)
    if not trade:
        raise HTTPException(status_code=404, detail="Order not found or not in a modifiable state")
    
    return OrderResponse(
        permId=trade.order.permId,
        orderId=trade.order.orderId,
        status=trade.orderStatus.status
    )

if __name__ == "__main__":
    import uvicorn
    # Use a single worker to avoid event loop issues with some asyncio libraries
    uvicorn.run("main:app", host=settings.PROXY_HOST, port=settings.PROXY_PORT, workers=1)
