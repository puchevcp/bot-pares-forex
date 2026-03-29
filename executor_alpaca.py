"""
Executor — Alpaca Order Execution
Replaces executor.py for use with Alpaca instead of OANDA.
Handles fractional shares so small capital amounts work fine.
"""
import logging
from alpaca_client import market_order, close_position, ALPACA_ENV

logger = logging.getLogger("Executor")

FEE_RATE = 0.0   # Alpaca paper/live has zero commission for stocks/ETFs


# ═══════════════════════════════════════════════════════════════
#  UNIT CALCULATION
# ═══════════════════════════════════════════════════════════════
def calculate_qty(capital_usd: float, price: float) -> float:
    """
    Convert USD capital to share quantity (fractional shares supported).
    Returns float rounded to 2 decimals.
    """
    if price <= 0:
        return 0.0
    return round(capital_usd / price, 2)


# ═══════════════════════════════════════════════════════════════
#  ENTRY EXECUTION
# ═══════════════════════════════════════════════════════════════
async def execute_entry(monitor, tranche_idx: int) -> bool:
    """
    Execute a pair entry: long sym1 + short sym2 (or vice versa).
    Returns True on success.
    """
    from pair_monitor import ENTRY_TRANCHES

    side         = monitor.position["side"] or "LONG_1_SHORT_2"
    pct          = ENTRY_TRANCHES[tranche_idx][1]
    half_capital = monitor.capital * pct / 2.0

    p1 = monitor.mid_prices[monitor.sym1]
    p2 = monitor.mid_prices[monitor.sym2]

    if p1 == 0 or p2 == 0:
        logger.error(f"[{monitor.display}] Price is 0, skipping entry.")
        return False

    qty1 = calculate_qty(half_capital, p1)
    qty2 = calculate_qty(half_capital, p2)

    if qty1 == 0 or qty2 == 0:
        logger.error(f"[{monitor.display}] Qty is 0, skipping entry.")
        return False

    if side == "LONG_1_SHORT_2":
        side1, side2 = "buy", "sell"
    else:
        side1, side2 = "sell", "buy"

    env_label = "PAPER" if ALPACA_ENV == "paper" else "LIVE"
    logger.warning(f"[{env_label}] Placing orders: {monitor.sym1} {side1} {qty1} | {monitor.sym2} {side2} {qty2}")

    trade1 = await market_order(monitor.sym1, qty1, side1)
    if not trade1:
        logger.error(f"[{monitor.display}] Leg 1 failed.")
        return False

    trade2 = await market_order(monitor.sym2, qty2, side2)
    if not trade2:
        logger.error(f"[{monitor.display}] Leg 2 failed. Reversing leg 1...")
        await market_order(monitor.sym1, qty1, "sell" if side1 == "buy" else "buy")
        return False

    fill_price_1 = float(trade1.get("filled_avg_price") or p1)
    fill_price_2 = float(trade2.get("filled_avg_price") or p2)

    monitor.record_entry(
        tranche_idx=tranche_idx,
        side=side,
        trade_id_1=trade1.get("id", ""),
        trade_id_2=trade2.get("id", ""),
        units_1=qty1,
        units_2=qty2,
        price_1=fill_price_1,
        price_2=fill_price_2,
    )
    return True


# ═══════════════════════════════════════════════════════════════
#  EXIT EXECUTION
# ═══════════════════════════════════════════════════════════════
async def execute_partial_exit(monitor, exit_idx: int) -> float:
    """Execute a partial exit tranche. Returns net PnL in USD."""
    from pair_monitor import EXIT_TRANCHES

    pct       = EXIT_TRANCHES[exit_idx][1]
    close_q1  = round(monitor.position["original_units_1"] * pct, 2)
    close_q2  = round(monitor.position["original_units_2"] * pct, 2)

    logger.info(f"[{monitor.display}] Partial exit {exit_idx+1}: {pct*100:.0f}%")

    # Close partial position
    await close_position(monitor.sym1, close_q1)
    await close_position(monitor.sym2, close_q2)

    # Calculate PnL from current prices
    p1   = monitor.mid_prices[monitor.sym1]
    p2   = monitor.mid_prices[monitor.sym2]
    avg1 = monitor.position["avg_price_1"]
    avg2 = monitor.position["avg_price_2"]

    if monitor.position["side"] == "LONG_1_SHORT_2":
        pnl = (p1 - avg1) * close_q1 + (avg2 - p2) * close_q2
    else:
        pnl = (avg1 - p1) * close_q1 + (p2 - avg2) * close_q2

    net_pnl = round(pnl, 2)  # No fees on Alpaca

    monitor.position["units_1"] -= close_q1
    monitor.position["units_2"] -= close_q2

    is_full = (exit_idx + 1) >= len(EXIT_TRANCHES)
    monitor.record_exit(net_pnl, full_close=is_full)

    logger.info(f"[{monitor.display}] Partial exit done. Net: ${net_pnl:.2f}")
    return net_pnl


async def execute_full_exit(monitor, reason: str = "STOP_LOSS") -> float:
    """Force-close entire position. Returns net PnL in USD."""
    logger.warning(f"[{monitor.display}] Full exit ({reason})")

    await close_position(monitor.sym1)
    await close_position(monitor.sym2)

    p1   = monitor.mid_prices[monitor.sym1]
    p2   = monitor.mid_prices[monitor.sym2]
    avg1 = monitor.position["avg_price_1"]
    avg2 = monitor.position["avg_price_2"]
    u1   = monitor.position["units_1"]
    u2   = monitor.position["units_2"]

    if monitor.position["side"] == "LONG_1_SHORT_2":
        pnl = (p1 - avg1) * u1 + (avg2 - p2) * u2
    else:
        pnl = (avg1 - p1) * u1 + (p2 - avg2) * u2

    net_pnl = round(pnl, 2)
    monitor.record_exit(net_pnl, full_close=True)
    logger.info(f"[{monitor.display}] Full exit done ({reason}). Net: ${net_pnl:.2f}")
    return net_pnl
