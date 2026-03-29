"""
Alpaca Pairs Trading Orchestrator
Same logic as orchestrator_forex.py but uses Alpaca instead of OANDA.

Environment Variables (set in Render):
  ALPACA_API_KEY      - Alpaca API Key ID
  ALPACA_API_SECRET   - Alpaca API Secret Key
  ALPACA_ENV          - "paper" (default) or "live"
  TELEGRAM_TOKEN      - Telegram bot token
  CHAT_ID             - Telegram chat ID
  CAPITAL_PER_PAIR    - USD per pair slot (default: 500)
  MAX_PAIRS           - Simultaneous pairs (default: 6)
  STOP_LOSS_USD       - Max loss per pair in USD (default: 40)
  PORTFOLIO_TP_USD    - Close all if total PnL reaches this (0 = disabled)
  SCAN_INTERVAL_MIN   - Minutes between scans (default: 60)
  GOOGLE_CREDS_JSON   - Google service account JSON (for Sheets logging)
  GOOGLE_SHEET_ID     - Google Sheet ID
  PORT                - HTTP port (set automatically by Render)
"""
import asyncio
import logging
import os
from aiohttp import web

from alpaca_client import stream_prices
from pair_scanner_alpaca import scan_all_pairs
from pair_monitor import PairMonitor
from executor_alpaca import execute_entry, execute_partial_exit, execute_full_exit
from telegram_notifier import send_telegram
from sheets_logger import ensure_headers, log_trade, save_state, load_state

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("Orchestrator")

CAPITAL_PER_PAIR  = float(os.environ.get("CAPITAL_PER_PAIR", "500"))
MAX_PAIRS         = int(os.environ.get("MAX_PAIRS", "6"))
STOP_LOSS_USD     = float(os.environ.get("STOP_LOSS_USD", "40.0"))
PORTFOLIO_TP_USD  = float(os.environ.get("PORTFOLIO_TP_USD", "0"))
SCAN_INTERVAL_MIN = int(os.environ.get("SCAN_INTERVAL_MIN", "60"))
ENTRY_Z_MIN       = 2.0


class Orchestrator:

    def __init__(self):
        self.monitors:           dict[str, PairMonitor] = {}
        self.accumulated_pnl     = 0.0
        self.accumulated_tp      = 0.0
        self.accumulated_sl      = 0.0
        self.last_scan_winners   = []
        self._price_callbacks    = {}

    def active_count(self) -> int:
        return len(self.monitors)

    def total_balance(self) -> float:
        return (MAX_PAIRS * CAPITAL_PER_PAIR) + self.accumulated_pnl

    async def run(self):
        logger.info("🚀 Alpaca Pairs Bot starting...")
        await ensure_headers()
        await self._restore_state()
        await send_telegram(
            f"🚀 <b>Alpaca Pairs Bot iniciado</b>\n"
            f"Entorno: <b>{os.environ.get('ALPACA_ENV','paper').upper()}</b>\n"
            f"Capital: ${MAX_PAIRS * CAPITAL_PER_PAIR:,.0f} "
            f"({MAX_PAIRS} slots × ${CAPITAL_PER_PAIR})\n"
            f"SL por par: ${STOP_LOSS_USD}"
        )
        await asyncio.gather(
            self._scan_loop(),
            self._signal_processor_loop(),
            self._summary_loop(),
            self._state_save_loop(),
            self._portfolio_tp_loop(),
        )

    async def _scan_loop(self):
        while True:
            await self.scan_and_launch()
            await asyncio.sleep(SCAN_INTERVAL_MIN * 60)

    async def scan_and_launch(self):
        logger.info("📡 Running pair scan...")
        winners            = await scan_all_pairs()
        self.last_scan_winners = winners
        hot            = [
            w for w in winners
            if w["abs_z"] >= ENTRY_Z_MIN and w["pair_key"] not in self.monitors
        ]
        slots_available = MAX_PAIRS - len(self.monitors)
        for pair_info in hot[:slots_available]:
            await self._launch_monitor(pair_info)

    async def _launch_monitor(self, pair_info: dict):
        key     = pair_info["pair_key"]
        monitor = PairMonitor(pair_info, capital=CAPITAL_PER_PAIR)
        self.monitors[key] = monitor
        for sym in [monitor.sym1, monitor.sym2]:
            self._price_callbacks.setdefault(sym, []).append(monitor)
        logger.info(f"🔍 Monitor: {monitor.display} | Z={pair_info['z_score']}")
        await send_telegram(
            f"🔍 <b>Nuevo par monitoreado</b>\n"
            f"Par: <b>{monitor.display}</b>\n"
            f"Z-Score: {pair_info['z_score']:.2f} | p-value: {pair_info['p_value']}\n"
            f"Sector: {pair_info.get('sector','—')}"
        )

    async def _price_stream_loop(self):
        while True:
            symbols = list({
                sym for m in self.monitors.values()
                for sym in [m.sym1, m.sym2]
            })
            if not symbols:
                await asyncio.sleep(5)
                continue

            async def on_price(instrument, bid, ask, mid):
                for m in self._price_callbacks.get(instrument, []):
                    m.update_price(instrument, mid)
                    await m.process_tick()

            await stream_prices(symbols, on_price)

    async def _signal_processor_loop(self):
        asyncio.create_task(self._price_stream_loop())
        while True:
            await asyncio.sleep(0.05)
            for key, monitor in list(self.monitors.items()):
                while not monitor._signal_queue.empty():
                    signal = await monitor._signal_queue.get()
                    await self._handle_signal(signal, monitor)

    async def _handle_signal(self, signal: dict, monitor: PairMonitor):
        sig_type = signal["type"]
        z        = signal.get("z_score", 0)

        if sig_type == "ENTRY":
            success = await execute_entry(monitor, signal["tranche_idx"])
            if success:
                await self._notify_entry(monitor, signal["tranche_idx"], z)
                await save_state(self.monitors)

        elif sig_type == "TAKE_PROFIT":
            net_pnl = await execute_partial_exit(monitor, signal["exit_idx"])
            self.accumulated_pnl += net_pnl
            self.accumulated_tp  += max(0, net_pnl)
            await log_trade(monitor, net_pnl, "TAKE_PROFIT", 0.5, self.total_balance())
            await self._notify_exit(monitor, "TAKE_PROFIT", net_pnl, z)
            if not monitor.active:
                await self._remove_monitor(monitor.pair_key)

        elif sig_type in ("STOP_LOSS", "TIME_STOP", "STALE_EXIT", "TIMEOUT"):
            reason = signal.get("reason", sig_type)
            if monitor.position["tranches_filled"] > 0:
                if sig_type == "STOP_LOSS" and monitor.floating_pnl() > -STOP_LOSS_USD:
                    return
                net_pnl = await execute_full_exit(monitor, reason)
                self.accumulated_pnl += net_pnl
                self.accumulated_sl  += abs(min(0, net_pnl))
                await log_trade(monitor, net_pnl, sig_type, 1.0, self.total_balance())
                await self._notify_exit(monitor, sig_type, net_pnl, z)
            await self._remove_monitor(monitor.pair_key)

    async def _remove_monitor(self, pair_key: str):
        monitor = self.monitors.pop(pair_key, None)
        if monitor:
            for sym in [monitor.sym1, monitor.sym2]:
                self._price_callbacks[sym] = [
                    m for m in self._price_callbacks.get(sym, [])
                    if m.pair_key != pair_key
                ]
        await save_state(self.monitors)
        await self.scan_and_launch()

    async def _restore_state(self):
        states = await load_state()
        for s in states:
            if not s.get("sym1"):
                continue
            pair_info = {
                "sym1": s["sym1"], "sym2": s["sym2"],
                "pair_key": s["pair_key"],
                "display": f"{s['sym1']}/{s['sym2']}",
                "hedge_ratio": 1.0, "spread_mean": 0.0, "spread_std": 1.0,
            }
            monitor = PairMonitor(pair_info, capital=CAPITAL_PER_PAIR)
            for field in ["side", "tranches_filled", "exits_done", "trade_id_1",
                          "trade_id_2", "units_1", "units_2", "original_units_1",
                          "original_units_2", "avg_price_1", "avg_price_2",
                          "realized_pnl", "entry_time"]:
                val = s.get(field)
                if val is not None:
                    try:
                        monitor.position[field] = (
                            float(val) if field not in
                            ["side", "trade_id_1", "trade_id_2", "entry_time"]
                            else val
                        )
                    except (ValueError, TypeError):
                        monitor.position[field] = val
            self.monitors[pair_info["pair_key"]] = monitor
            for sym in [monitor.sym1, monitor.sym2]:
                self._price_callbacks.setdefault(sym, []).append(monitor)
            logger.info(f"♻️ Restored: {monitor.display}")

    async def _state_save_loop(self):
        while True:
            await asyncio.sleep(300)
            await save_state(self.monitors)

    async def _portfolio_tp_loop(self):
        if PORTFOLIO_TP_USD <= 0:
            return
        while True:
            await asyncio.sleep(30)
            total = sum(m.floating_pnl() for m in self.monitors.values())
            if total >= PORTFOLIO_TP_USD:
                for m in list(self.monitors.values()):
                    if m.position["tranches_filled"] > 0:
                        net = await execute_full_exit(m, "PORTFOLIO_TP")
                        self.accumulated_pnl += net
                        await log_trade(m, net, "PORTFOLIO_TP", 1.0, self.total_balance())
                        await self._remove_monitor(m.pair_key)
                await send_telegram(f"🎯 <b>PORTFOLIO TP</b> — ${total:.2f} alcanzado.")

    async def _summary_loop(self):
        while True:
            await asyncio.sleep(600)
            await self._send_summary()

    async def _send_summary(self):
        lines  = ["📊 <b>PORTFOLIO SUMMARY (10 min)</b>\n"]
        active = 0
        for m in self.monitors.values():
            z     = m.current_z()
            z_str = f"{z:.2f}" if z is not None else "—"
            if m.position["tranches_filled"] > 0:
                active += 1
                lines.append(
                    f"  📍 <b>{m.display}</b> | Z={z_str} | "
                    f"Floating: ${m.floating_pnl():+.2f}"
                )
            else:
                lines.append(f"  🔍 <b>{m.display}</b> | Z={z_str} | Buscando...")
        lines.append(f"\n💰 <b>Balance: ${self.total_balance():,.2f}</b>")
        lines.append(f"✅ TP: ${self.accumulated_tp:.2f} | ❌ SL: ${self.accumulated_sl:.2f}")
        lines.append(f"📈 Activos: {active}/{MAX_PAIRS}")
        await send_telegram("\n".join(lines))

    async def _notify_entry(self, m: PairMonitor, idx: int, z: float):
        p1 = m.mid_prices[m.sym1]
        p2 = m.mid_prices[m.sym2]
        await send_telegram(
            f"🏦 <b>ENTRADA {idx+1}/2</b> | {m.display}\n"
            f"Z-Score: {z:.2f} | Capital: ${m.capital * 0.5:.0f}\n"
            f"📍 {m.sym1}: ${p1:.2f} | {m.sym2}: ${p2:.2f}\n"
            f"💰 Balance: ${self.total_balance():,.2f}"
        )

    async def _notify_exit(self, m: PairMonitor, reason: str, net_pnl: float, z: float):
        icon = "🟢" if net_pnl >= 0 else "🔴"
        await send_telegram(
            f"{icon} <b>{reason}</b> | {m.display}\n"
            f"Z: {z:.2f} | <b>NET: ${net_pnl:+.2f}</b>\n"
            f"💰 Balance: ${self.total_balance():,.2f}"
        )


# ═══════════════════════════════════════════════════════════════
#  HEALTH SERVER
# ═══════════════════════════════════════════════════════════════
async def health_handler(request):
    orch   = request.app.get("orchestrator")
    status = {
        "status":    "running",
        "env":       os.environ.get("ALPACA_ENV", "paper"),
        "active":    orch.active_count() if orch else 0,
        "max_pairs": MAX_PAIRS,
        "balance":   round(orch.total_balance(), 2) if orch else 0,
        "monitors":  [
            {"pair": m.display, "in_trade": m.position["tranches_filled"] > 0,
             "z_score": m.current_z(), "floating": m.floating_pnl()}
            for m in (orch.monitors.values() if orch else [])
        ]
    }
    return web.json_response(status)


async def start_health_server(orchestrator):
    app = web.Application()
    app["orchestrator"] = orchestrator
    app.router.add_get("/", health_handler)
    app.router.add_get("/health", health_handler)
    port   = int(os.environ.get("PORT", "10000"))
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logger.info(f"🌐 Health server on port {port}")


async def main():
    orchestrator = Orchestrator()
    await start_health_server(orchestrator)
    await orchestrator.run()


if __name__ == "__main__":
    asyncio.run(main())
