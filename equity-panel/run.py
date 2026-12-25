"""Build the point-in-time S&P 500 equity panel (prices, membership, sectors, EDGAR fundamentals).

    poetry run python equity-panel/run.py                    # full rebuild, then register with SOPHIE
    poetry run python equity-panel/run.py --limit 20         # trial: the first 20 of today's members
    poetry run python equity-panel/run.py --no-fundamentals  # prices and membership only (no SEC access)
    poetry run python equity-panel/run.py --status           # what the last build holds

The logic lives in src/tools/equity_panel/ (also used by the Sophie data plugin's equity_panel_sync tool);
docs/equity-panel.md has the design. Exit code 1 when the build reported errors.
"""

import argparse
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
sys.stdout.reconfigure(encoding="utf-8")

from dotenv import load_dotenv  # noqa: E402

from src.tools.equity_panel.sync import format_status, last_status, register_with_sophie, sync_equity_panel  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--limit", type=int, default=None, help="only the first N of today's members (a trial)")
    ap.add_argument("--no-fundamentals", action="store_true", help="skip SEC EDGAR")
    ap.add_argument("--no-register", action="store_true", help="do not register the datasets with SOPHIE")
    ap.add_argument("--status", action="store_true", help="print the last build and exit")
    a = ap.parse_args()
    load_dotenv(pathlib.Path(__file__).resolve().parent.parent / ".env")
    if a.status:
        print(format_status(last_status()))
        return 0
    m = sync_equity_panel(limit=a.limit, fundamentals=not a.no_fundamentals)
    if not a.no_register:
        print("registered with SOPHIE:", ", ".join(register_with_sophie()))
    print(format_status(m))
    return 1 if m.get("errors") else 0


if __name__ == "__main__":
    sys.exit(main())
