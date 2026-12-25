"""The equity panel: a point-in-time S&P 500 data set for factor research (SOPHIE's factor long/short plan,
sophie-code docs/plans/factor-ls.md, step 2). The design is in docs/equity-panel.md.

    data/equity_panel/                    what SOPHIE reads (registered as datasets; nothing else in here)
        bars/year=YYYY/part-0.parquet     date, symbol, open, high, low, close, volume, factor, sector, year
        fundamentals/fundamentals.parquet symbol, field, value, available, period_end, form, filed, cik
        membership/membership.parquet     symbol, start, end, index, company
    data/equity_panel_sync/               bookkeeping, never inside the panel (SOPHIE fingerprints it)
        manifest.json                     sources, counts, cleaning results, file hashes
        edgar/<cik>.parquet               extracted EDGAR facts, refreshed after a week

Modules: sources (every network call, injectable), edgar (company facts -> point-in-time rows),
clean (named checks with counts), sync (build, publish, register, status).
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
PANEL = ROOT / "data" / "equity_panel"
SYNC_DIR = ROOT / "data" / "equity_panel_sync"
MANIFEST = SYNC_DIR / "manifest.json"
START = "2005-01-01"  # the panel's first date: 20 years of history
INDEX = "sp500"
BENCHMARK = "SPY"
DATASETS = {"bars": "sp500_bars", "fundamentals": "sp500_fund", "membership": "sp500_membership"}
QLIB_NAME = "sp500_qlib"


def norm_symbol(sym: str) -> str:
    """One spelling everywhere: upper case, share classes with '-' (BRK.B, BRK/B -> BRK-B), as yfinance and SEC do."""
    return str(sym).strip().upper().replace(".", "-").replace("/", "-")
