"""
Pair Monitor — Position Lifecycle Manager
One instance per active pair. Tracks live Z-score and triggers
entry/exit signals based on configurable thresholds.
"""
import asyncio
import logging
from datetime import datetime, timedelta

logger = logging.getLogger("PairMonitor")

# ═══════════════════════════════════════════════════════════════
#  STRATEGY PARAMETERS
# ═══════════════════════════════════════════════════════════════
ENTRY_TRANCHES = [(2.0, 0.50), (2.5, 0.50)]   # (z_threshold, capital_pct)
EXIT_TRANCHES  = [(1.0, 0.50), (0.0, 0.50)]   # (z_threshold, qty_pct)
STOP_LOSS_Z    = 4.0
TIME_STOP_DAY_1    = 3    # Close 50% after 3 days
TIME_STOP_DAY_2    = 5    # Close 100% after 5 days
STALE_EXIT_HOURS   = 24   # Force close if in profit after 24h
SEARCH_TIMEOUT_MIN = 45   # Kill monitor if no entry after 45 min


class PairMonitor:
    """
    Manages a single forex pair's trading lifecycle.
    Does NOT execute orders — signals the Orchestrator to do so.
    """

    def __init__(self, pair_info: dict, capital: float):
        self.sym1         = pair_info["sym1"]
        self.sym2         = pair_info["sym2"]
        self.pair_key     = pair_info["pair_key"]
        self.display      = pair_info["display"]
        self.hedge_ratio  = pair_info["hedge_ratio"]
        self.spread_mean  = pair_info["spread_mean"]
        self.spread_std   = pair_info["spread_std"]
        self.capital      = capital          # USD allocated to this pair
        self.active       = True
        self.launched_at  = datetime.utcnow()

        self.mid_prices: dict[str, float] = {self.sym1: 0.0, self.sym2: 0.0}

        # Position state
        self.position = {
            "side":              None,   # "LONG_1_SHORT_2" or "SHORT_1_LONG_2"
            "tranches_filled":   0,
            "exits_done":        0,
            "entry_time":        None,
            "trade_id_1":        None,   # OANDA trade ID for sym1 leg
            "trade_id_2":        None,   # OANDA trade ID for sym2 leg
            "units_1":           0.0,    # Current open units for sym1
            "units_2":           0.0,    # Current open units for sym2
            "original_units_1":  0.0,
            "original_units_2":  0.0,
            "avg_price_1":       0.0,
            "avg_price_2":       0.0,
            "realized_pnl":      0.0,
        }

        # Pending signal queue (read by orchestrator)
        self._signal_queue: asyncio.Queue = asyncio.Queue()

    # ─── Price Update ────────────────────────────────────────────
    def update_price(self, instrument: str, mid: float):
        if instrument in self.mid_prices:
            self.mid_prices[instrument] = mid

    # ─── Z-Score Calculation ─────────────────────────────────────
    def current_z(self) -> float | None:
        p1 = self.mid_prices[self.sym1]
        p2 = self.mid_prices[self.sym2]
        if p1 == 0.0 or p2 == 0.0 or self.spread_std == 0:
            return None
        spread = p1 - self.hedge_ratio * p2
        return (spread - self.spread_mean) / self.spread_std

    # ─── Estimated Floating PnL ──────────────────────────────────
    def floating_pnl(self) -> float:
        """Rough USD estimate of current unrealized PnL."""
        if self.position["tranches_filled"] == 0:
            return 0.0
        p1 = self.mid_prices[self.sym1]
        p2 = self.mid_prices[self.sym2]
        avg1 = self.position["avg_price_1"]
        avg2 = self.position["avg_price_2"]
        u1   = self.position["units_1"]
        u2   = self.position["units_2"]
        if avg1 == 0 or avg2 == 0:
            return 0.0

        if self.position["side"] == "LONG_1_SHORT_2":
            pnl = (p1 - avg1) * u1 + (avg2 - p2) * u2
        else:
            pnl = (avg1 - p1) * u1 + (p2 - avg2) * u2
        return round(pnl, 2)

    # ─── Signal Emission ─────────────────────────────────────────
    def _emit(self, signal_type: str, **kwargs):
        """Put a signal on the queue for the orchestrator to pick up."""
        self._signal_queue.put_nowait({
            "type":     signal_type,
            "monitor":  self,
            **kwargs
        })

    # ─── Main Tick ───────────────────────────────────────────────
    async def process_tick(self):
        """
        Called on every price update. Evaluates strategy logic
        and emits signals when conditions are met.
        """
        z = self.current_z()
        if z is None:
            return

        tranches_filled = self.position["tranches_filled"]
        exits_done      = self.position["exits_done"]

        # ── No position: look for entry ──────────────────────────
        if tranches_filled == 0:
            # Kill monitor if no entry after timeout
            minutes_waiting = (datetime.utcnow() - self.launched_at).total_seconds() / 60
            if minutes_waiting > SEARCH_TIMEOUT_MIN:
                self._emit("TIMEOUT")
                return

            # Check entry tranches
            for idx, (z_thresh, _) in enumerate(ENTRY_TRANCHES):
                if abs(z) >= z_thresh:
                    side = "LONG_1_SHORT_2" if z < 0 else "SHORT_1_LONG_2"
                    self._emit("ENTRY", tranche_idx=idx, side=side, z_score=z)
                    return

        # ── Position open: manage ────────────────────────────────
        else:
            # Stop Loss
            if abs(z) >= STOP_LOSS_Z:
                self._emit("STOP_LOSS", z_score=z)
                return

            # Time Stop
            time_signal = self._check_time_stop()
            if time_signal:
                self._emit("TIME_STOP", reason=time_signal, z_score=z)
                return

            # Stale Exit
            if self._check_stale_exit():
                self._emit("STALE_EXIT", z_score=z)
                return

            # Second entry tranche
            if tranches_filled == 1 and len(ENTRY_TRANCHES) > 1:
                _, z_thresh2 = ENTRY_TRANCHES[1][0], ENTRY_TRANCHES[1][0]
                if abs(z) >= ENTRY_TRANCHES[1][0]:
                    self._emit("ENTRY", tranche_idx=1, side=self.position["side"], z_score=z)
                    return

            # Take Profit exits
            if exits_done < len(EXIT_TRANCHES):
                z_thresh_exit = EXIT_TRANCHES[exits_done][0]
                # Exit when spread reverts (z crosses threshold back toward 0)
                if self.position["side"] == "LONG_1_SHORT_2" and z >= -z_thresh_exit:
                    self._emit("TAKE_PROFIT", exit_idx=exits_done, z_score=z)
                elif self.position["side"] == "SHORT_1_LONG_2" and z <= z_thresh_exit:
                    self._emit("TAKE_PROFIT", exit_idx=exits_done, z_score=z)

    # ─── Time & Stale Checks ─────────────────────────────────────
    def _check_time_stop(self) -> str | None:
        if not self.position["entry_time"]:
            return None
        entry = datetime.fromisoformat(self.position["entry_time"])
        days  = (datetime.utcnow() - entry).total_seconds() / 86400
        if days >= TIME_STOP_DAY_2:
            return "TIME_STOP_D5"
        if days >= TIME_STOP_DAY_1:
            return "TIME_STOP_D3"
        return None

    def _check_stale_exit(self) -> bool:
        if not self.position["entry_time"]:
            return False
        entry = datetime.fromisoformat(self.position["entry_time"])
        hours = (datetime.utcnow() - entry).total_seconds() / 3600
        return hours >= STALE_EXIT_HOURS and self.floating_pnl() > 0

    # ─── State Update (called by Orchestrator after execution) ───
    def record_entry(self, tranche_idx: int, side: str,
                     trade_id_1: str, trade_id_2: str,
                     units_1: float, units_2: float,
                     price_1: float, price_2: float):
        if self.position["tranches_filled"] == 0:
            self.position["side"]       = side
            self.position["entry_time"] = datetime.utcnow().isoformat()

        self.position["trade_id_1"]  = trade_id_1
        self.position["trade_id_2"]  = trade_id_2
        self.position["units_1"]    += units_1
        self.position["units_2"]    += units_2
        self.position["original_units_1"] = self.position["units_1"]
        self.position["original_units_2"] = self.position["units_2"]
        self.position["avg_price_1"] = price_1
        self.position["avg_price_2"] = price_2
        self.position["tranches_filled"] += 1
        logger.info(f"[{self.display}] Entry recorded: tranche {tranche_idx+1} | {side}")

    def record_exit(self, pnl: float, full_close: bool = False):
        self.position["exits_done"] += 1
        self.position["realized_pnl"] += pnl
        if full_close or self.position["exits_done"] >= len(EXIT_TRANCHES):
            self.active = False
        logger.info(f"[{self.display}] Exit recorded: PnL ${pnl:.2f} | active={self.active}")
