"""
Sheets Logger — Google Sheets Integration
Logs every trade and persists open position state.
Solves the Render free tier no-persistence problem.

Setup:
1. Create a Google Service Account and download the JSON credentials.
2. Share your Google Sheet with the service account email.
3. Set GOOGLE_CREDS_JSON (the full JSON content as a string) in Render env vars.
4. Set GOOGLE_SHEET_ID to the ID from your sheet URL.

Sheet structure (auto-created if missing):
  Sheet "Trades": one row per exit event
  Sheet "State":  one row per open position (for crash recovery)
"""
import asyncio
import json
import logging
import os
from datetime import datetime

logger = logging.getLogger("SheetsLogger")

GOOGLE_CREDS_JSON = os.environ.get("GOOGLE_CREDS_JSON", "")
GOOGLE_SHEET_ID   = os.environ.get("GOOGLE_SHEET_ID", "")

TRADES_SHEET = "Trades"
STATE_SHEET  = "State"

TRADE_HEADERS = [
    "Date", "Pair", "Side", "Exit Type", "Exit %",
    "Entry Price 1", "Entry Price 2", "Exit Price 1", "Exit Price 2",
    "Gross PnL ($)", "Fees ($)", "Net PnL ($)", "Reason", "Capital Balance ($)"
]

STATE_HEADERS = [
    "pair_key", "sym1", "sym2", "side", "tranches_filled", "exits_done",
    "trade_id_1", "trade_id_2", "units_1", "units_2",
    "original_units_1", "original_units_2",
    "avg_price_1", "avg_price_2", "realized_pnl", "entry_time"
]


def _get_service():
    """Build and return a Google Sheets service client."""
    try:
        from google.oauth2.service_account import Credentials
        from googleapiclient.discovery import build

        creds_dict = json.loads(GOOGLE_CREDS_JSON)
        creds = Credentials.from_service_account_info(
            creds_dict,
            scopes=["https://www.googleapis.com/auth/spreadsheets"]
        )
        return build("sheets", "v4", credentials=creds, cache_discovery=False)
    except Exception as e:
        logger.error(f"Sheets auth error: {e}")
        return None


async def _run_sync(func, *args, **kwargs):
    """Run a synchronous Google API call in a thread."""
    return await asyncio.to_thread(func, *args, **kwargs)


async def ensure_headers():
    """Create sheets and headers if they don't exist yet."""
    if not GOOGLE_SHEET_ID or not GOOGLE_CREDS_JSON:
        return

    def _setup():
        svc = _get_service()
        if not svc:
            return
        sheets_api = svc.spreadsheets()

        # Get existing sheet names
        meta = sheets_api.get(spreadsheetId=GOOGLE_SHEET_ID).execute()
        existing = {s["properties"]["title"] for s in meta["sheets"]}

        requests = []
        for name in [TRADES_SHEET, STATE_SHEET]:
            if name not in existing:
                requests.append({"addSheet": {"properties": {"title": name}}})

        if requests:
            sheets_api.batchUpdate(
                spreadsheetId=GOOGLE_SHEET_ID,
                body={"requests": requests}
            ).execute()

        # Write headers if row 1 is empty
        for sheet_name, headers in [(TRADES_SHEET, TRADE_HEADERS), (STATE_SHEET, STATE_HEADERS)]:
            check = sheets_api.values().get(
                spreadsheetId=GOOGLE_SHEET_ID,
                range=f"{sheet_name}!A1:Z1"
            ).execute()
            if not check.get("values"):
                sheets_api.values().update(
                    spreadsheetId=GOOGLE_SHEET_ID,
                    range=f"{sheet_name}!A1",
                    valueInputOption="RAW",
                    body={"values": [headers]}
                ).execute()

    try:
        await _run_sync(_setup)
    except Exception as e:
        logger.error(f"ensure_headers error: {e}")


async def log_trade(monitor, net_pnl: float, reason: str,
                    exit_pct: float, capital_balance: float):
    """Append one row to the Trades sheet."""
    if not GOOGLE_SHEET_ID or not GOOGLE_CREDS_JSON:
        return

    p1 = monitor.mid_prices[monitor.sym1]
    p2 = monitor.mid_prices[monitor.sym2]

    row = [
        datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
        monitor.display,
        monitor.position.get("side", ""),
        f"Exit {monitor.position['exits_done']}/{len([1,2])}",
        f"{exit_pct*100:.0f}%",
        round(monitor.position.get("avg_price_1", 0), 5),
        round(monitor.position.get("avg_price_2", 0), 5),
        round(p1, 5),
        round(p2, 5),
        "",         # Gross — not tracked separately here
        "",         # Fees
        round(net_pnl, 2),
        reason,
        round(capital_balance, 2),
    ]

    def _append():
        svc = _get_service()
        if not svc:
            return
        svc.spreadsheets().values().append(
            spreadsheetId=GOOGLE_SHEET_ID,
            range=f"{TRADES_SHEET}!A1",
            valueInputOption="RAW",
            insertDataOption="INSERT_ROWS",
            body={"values": [row]}
        ).execute()

    try:
        await _run_sync(_append)
        logger.info(f"[SheetsLogger] Trade logged: {monitor.display} {reason} ${net_pnl:.2f}")
    except Exception as e:
        logger.error(f"log_trade error: {e}")


async def save_state(monitors: dict):
    """
    Overwrite the State sheet with current open positions.
    Called periodically so state can be recovered after a restart.
    """
    if not GOOGLE_SHEET_ID or not GOOGLE_CREDS_JSON:
        return

    rows = [STATE_HEADERS]
    for monitor in monitors.values():
        if monitor.position["tranches_filled"] == 0:
            continue
        p = monitor.position
        rows.append([
            monitor.pair_key,
            monitor.sym1,
            monitor.sym2,
            p.get("side", ""),
            p.get("tranches_filled", 0),
            p.get("exits_done", 0),
            p.get("trade_id_1", ""),
            p.get("trade_id_2", ""),
            p.get("units_1", 0),
            p.get("units_2", 0),
            p.get("original_units_1", 0),
            p.get("original_units_2", 0),
            p.get("avg_price_1", 0),
            p.get("avg_price_2", 0),
            p.get("realized_pnl", 0),
            p.get("entry_time", ""),
        ])

    def _write():
        svc = _get_service()
        if not svc:
            return
        # Clear then write
        svc.spreadsheets().values().clear(
            spreadsheetId=GOOGLE_SHEET_ID,
            range=f"{STATE_SHEET}!A1:Z1000"
        ).execute()
        if len(rows) > 1:
            svc.spreadsheets().values().update(
                spreadsheetId=GOOGLE_SHEET_ID,
                range=f"{STATE_SHEET}!A1",
                valueInputOption="RAW",
                body={"values": rows}
            ).execute()

    try:
        await _run_sync(_write)
    except Exception as e:
        logger.error(f"save_state error: {e}")


async def load_state() -> list:
    """
    Load open positions from State sheet on startup.
    Returns list of position dicts for crash recovery.
    """
    if not GOOGLE_SHEET_ID or not GOOGLE_CREDS_JSON:
        return []

    def _read():
        svc = _get_service()
        if not svc:
            return []
        result = svc.spreadsheets().values().get(
            spreadsheetId=GOOGLE_SHEET_ID,
            range=f"{STATE_SHEET}!A1:Z1000"
        ).execute()
        return result.get("values", [])

    try:
        rows = await _run_sync(_read)
        if len(rows) <= 1:
            return []
        headers = rows[0]
        states = []
        for row in rows[1:]:
            d = dict(zip(headers, row))
            states.append(d)
        logger.info(f"[SheetsLogger] Loaded {len(states)} open positions from Sheets.")
        return states
    except Exception as e:
        logger.error(f"load_state error: {e}")
        return []
