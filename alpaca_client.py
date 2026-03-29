"""
Alpaca API Client — REST + Streaming
Replaces oanda_client.py for use with Alpaca Paper/Live trading.

Environment Variables:
  ALPACA_API_KEY      - Your Alpaca API Key ID
  ALPACA_API_SECRET   - Your Alpaca API Secret Key
  ALPACA_ENV          - "paper" (default) or "live"
"""
import asyncio
import json
import logging
import os
import aiohttp

logger = logging.getLogger("AlpacaClient")

ALPACA_ENV        = os.environ.get("ALPACA_ENV", "paper")
ALPACA_API_KEY    = os.environ.get("ALPACA_API_KEY", "")
ALPACA_API_SECRET = os.environ.get("ALPACA_API_SECRET", "")

REST_URL = (
    "https://api.alpaca.markets"
    if ALPACA_ENV == "live"
    else "https://paper-api.alpaca.markets"
)
DATA_URL   = "https://data.alpaca.markets"
STREAM_URL = (
    "wss://stream.data.alpaca.markets/v2/iex"
    if ALPACA_ENV == "live"
    else "wss://stream.data.alpaca.markets/v2/iex"
)

HEADERS = {
    "APCA-API-KEY-ID":     ALPACA_API_KEY,
    "APCA-API-SECRET-KEY": ALPACA_API_SECRET,
    "Content-Type":        "application/json",
}


# ═══════════════════════════════════════════════════════════════
#  HISTORICAL DATA
# ═══════════════════════════════════════════════════════════════
async def fetch_candles(symbol: str, timeframe: str = "1Hour", limit: int = 1500) -> list:
    """
    Fetch historical OHLCV bars for a symbol.
    timeframe options: "1Min", "5Min", "15Min", "1Hour", "1Day"
    Returns list of dicts: [{time, open, high, low, close, volume}, ...]
    """
    url    = f"{DATA_URL}/v2/stocks/{symbol}/bars"
    params = {
        "timeframe": timeframe,
        "limit":     limit,
        "feed":      "iex",
        "sort":      "asc",
    }
    try:
        async with aiohttp.ClientSession(headers=HEADERS) as session:
            async with session.get(url, params=params, timeout=15) as resp:
                if resp.status != 200:
                    logger.error(f"Candles error {resp.status} for {symbol}: {await resp.text()}")
                    return []
                data = await resp.json()
                candles = []
                for bar in data.get("bars", []):
                    candles.append({
                        "time":   bar["t"],
                        "open":   float(bar["o"]),
                        "high":   float(bar["h"]),
                        "low":    float(bar["l"]),
                        "close":  float(bar["c"]),
                        "volume": int(bar["v"]),
                    })
                return candles
    except Exception as e:
        logger.error(f"fetch_candles error for {symbol}: {e}")
        return []


# ═══════════════════════════════════════════════════════════════
#  ACCOUNT INFO
# ═══════════════════════════════════════════════════════════════
async def get_account_summary() -> dict:
    """Returns account equity, cash, buying power."""
    url = f"{REST_URL}/v2/account"
    try:
        async with aiohttp.ClientSession(headers=HEADERS) as session:
            async with session.get(url, timeout=10) as resp:
                return await resp.json()
    except Exception as e:
        logger.error(f"get_account_summary error: {e}")
        return {}


async def get_open_positions() -> list:
    """Returns list of currently open positions."""
    url = f"{REST_URL}/v2/positions"
    try:
        async with aiohttp.ClientSession(headers=HEADERS) as session:
            async with session.get(url, timeout=10) as resp:
                return await resp.json()
    except Exception as e:
        logger.error(f"get_open_positions error: {e}")
        return []


# ═══════════════════════════════════════════════════════════════
#  ORDER EXECUTION
# ═══════════════════════════════════════════════════════════════
async def market_order(symbol: str, qty: float, side: str) -> dict:
    """
    Place a market order.
    side: "buy" or "sell"
    qty: number of shares (can be fractional for stocks)
    Returns order dict or empty dict on failure.
    """
    url     = f"{REST_URL}/v2/orders"
    payload = {
        "symbol":        symbol,
        "qty":           str(qty),
        "side":          side,
        "type":          "market",
        "time_in_force": "day",
    }
    try:
        async with aiohttp.ClientSession(headers=HEADERS) as session:
            async with session.post(url, json=payload, timeout=10) as resp:
                data = await resp.json()
                if resp.status not in (200, 201):
                    logger.error(f"market_order error {resp.status}: {data}")
                    return {}
                logger.info(f"Order placed: {side} {qty} {symbol} | id={data.get('id','?')}")
                return data
    except Exception as e:
        logger.error(f"market_order exception {symbol}: {e}")
        return {}


async def close_position(symbol: str, qty: float = None) -> dict:
    """
    Close a position fully or partially.
    If qty is None, closes the entire position.
    """
    if qty is not None:
        url     = f"{REST_URL}/v2/orders"
        # Get current position side to determine close direction
        positions = await get_open_positions()
        pos = next((p for p in positions if p["symbol"] == symbol), None)
        if not pos:
            return {}
        side    = "sell" if float(pos["qty"]) > 0 else "buy"
        payload = {
            "symbol":        symbol,
            "qty":           str(abs(qty)),
            "side":          side,
            "type":          "market",
            "time_in_force": "day",
        }
        try:
            async with aiohttp.ClientSession(headers=HEADERS) as session:
                async with session.post(url, json=payload, timeout=10) as resp:
                    return await resp.json()
        except Exception as e:
            logger.error(f"close_position partial error {symbol}: {e}")
            return {}
    else:
        url = f"{REST_URL}/v2/positions/{symbol}"
        try:
            async with aiohttp.ClientSession(headers=HEADERS) as session:
                async with session.delete(url, timeout=10) as resp:
                    if resp.status == 204:
                        return {"status": "closed"}
                    return await resp.json()
        except Exception as e:
            logger.error(f"close_position full error {symbol}: {e}")
            return {}


# ═══════════════════════════════════════════════════════════════
#  REAL-TIME PRICE STREAMING (WebSocket)
# ═══════════════════════════════════════════════════════════════
async def stream_prices(symbols: list, callback):
    """
    Stream real-time quotes for a list of symbols via Alpaca WebSocket.
    Calls callback(symbol, bid, ask, mid) on every quote tick.
    Reconnects automatically on disconnect.
    """
    import websockets

    while True:
        try:
            async with websockets.connect(STREAM_URL) as ws:
                # Authenticate
                auth = {"action": "auth", "key": ALPACA_API_KEY, "secret": ALPACA_API_SECRET}
                await ws.send(json.dumps(auth))
                resp = json.loads(await ws.recv())
                logger.info(f"Alpaca stream auth: {resp}")

                # Subscribe to quotes
                sub = {"action": "subscribe", "quotes": symbols}
                await ws.send(json.dumps(sub))
                logger.info(f"Subscribed to quotes: {symbols}")

                async for message in ws:
                    msgs = json.loads(message)
                    if not isinstance(msgs, list):
                        msgs = [msgs]
                    for msg in msgs:
                        if msg.get("T") == "q":   # Quote message
                            symbol = msg["S"]
                            bid    = float(msg.get("bp", 0))
                            ask    = float(msg.get("ap", 0))
                            if bid > 0 and ask > 0:
                                mid = (bid + ask) / 2.0
                                await callback(symbol, bid, ask, mid)

        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"Alpaca stream error: {e}. Reconnecting in 3s...")
            await asyncio.sleep(3)
