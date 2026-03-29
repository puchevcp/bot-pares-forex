"""
Pair Scanner — Cointegration Analysis for Alpaca (ETF/Stock Pairs)
Replaces pair_scanner.py for use with Alpaca instead of OANDA.
"""
import asyncio
import logging
import numpy as np
import pandas as pd
import statsmodels.api as sm
from statsmodels.tsa.stattools import adfuller
from itertools import combinations
from alpaca_client import fetch_candles

logger = logging.getLogger("PairScanner")

# ═══════════════════════════════════════════════════════════════
#  ETF / STOCK PAIR GROUPS (economically correlated)
# ═══════════════════════════════════════════════════════════════
SECTORS = {
    "Precious Metals":  ["GLD", "SLV", "GDX"],
    "SP500 ETFs":       ["SPY", "IVV", "VOO"],
    "Oil Majors":       ["XOM", "CVX", "COP"],
    "Tech Giants":      ["MSFT", "GOOGL", "META"],
    "Banks":            ["JPM", "BAC", "WFC", "GS"],
    "Retail":           ["WMT", "TGT", "COST"],
    "Energy ETFs":      ["XLE", "VDE", "OIH"],
    "Cross Sector":     ["GLD", "TLT", "SPY", "QQQ"],
}

COINTEGRATION_PVALUE = 0.05
MIN_CANDLES          = 300
ZSCORE_WINDOW        = 480


def test_pair(closes1: pd.Series, closes2: pd.Series, sym1: str, sym2: str) -> dict | None:
    """Test two price series for cointegration."""
    df = pd.merge(
        closes1.rename("c1"),
        closes2.rename("c2"),
        left_index=True, right_index=True
    ).dropna()

    if len(df) < MIN_CANDLES:
        return None

    try:
        X            = sm.add_constant(df["c2"])
        model        = sm.OLS(df["c1"], X).fit()
        hedge_ratio  = model.params.iloc[1]
        spread       = df["c1"] - hedge_ratio * df["c2"]
        p_value      = adfuller(spread, autolag="AIC")[1]

        if p_value >= COINTEGRATION_PVALUE:
            return None

        window       = min(ZSCORE_WINDOW, len(spread) // 2)
        rolling_mean = spread.rolling(window=window).mean()
        rolling_std  = spread.rolling(window=window).std()
        z_series     = (spread - rolling_mean) / rolling_std
        current_z    = z_series.iloc[-1]

        if np.isnan(current_z):
            return None

        return {
            "sym1":        sym1,
            "sym2":        sym2,
            "pair_key":    f"{sym1}_{sym2}",
            "display":     f"{sym1}/{sym2}",
            "p_value":     round(p_value, 4),
            "hedge_ratio": hedge_ratio,
            "z_score":     round(current_z, 2),
            "abs_z":       round(abs(current_z), 2),
            "spread_mean": rolling_mean.iloc[-1],
            "spread_std":  rolling_std.iloc[-1],
        }
    except Exception as e:
        logger.debug(f"test_pair error {sym1}/{sym2}: {e}")
        return None


async def scan_all_pairs(timeframe: str = "1Hour", limit: int = 1000) -> list:
    """Scan all sector pairs and return cointegrated ones ranked by |Z-score|."""
    all_symbols = set()
    for syms in SECTORS.values():
        all_symbols.update(syms)
    all_symbols = sorted(all_symbols)

    logger.info(f"📡 Scanner: Fetching {len(all_symbols)} symbols from Alpaca...")

    sem        = asyncio.Semaphore(5)
    price_data = {}

    async def fetch_one(sym):
        async with sem:
            candles = await fetch_candles(sym, timeframe=timeframe, limit=limit)
            if len(candles) >= MIN_CANDLES:
                closes = pd.Series(
                    [c["close"] for c in candles],
                    index=pd.to_datetime([c["time"] for c in candles])
                )
                price_data[sym] = closes

    await asyncio.gather(*[fetch_one(sym) for sym in all_symbols])
    logger.info(f"📡 Scanner: Fetched {len(price_data)}/{len(all_symbols)} symbols.")

    winners    = []
    seen_pairs = set()

    for sector_name, sector_syms in SECTORS.items():
        available = [s for s in sector_syms if s in price_data]
        for s1, s2 in combinations(available, 2):
            key = tuple(sorted([s1, s2]))
            if key in seen_pairs:
                continue
            seen_pairs.add(key)

            result = await asyncio.to_thread(
                test_pair, price_data[s1], price_data[s2], s1, s2
            )
            if result:
                result["sector"] = sector_name
                winners.append(result)

    winners.sort(key=lambda x: x["abs_z"], reverse=True)
    logger.info(f"📡 Scanner: {len(winners)} cointegrated pairs found.")
    return winners
