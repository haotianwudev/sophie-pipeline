"""Bring the local unified SPX chain archive up to date with the live GCS capture.

    poetry run python spx-option-snapshot/sync_live_chain.py            # pull + publish new days
    poetry run python spx-option-snapshot/sync_live_chain.py --dry-run  # show what would change
    poetry run python spx-option-snapshot/sync_live_chain.py --republish  # re-reshape every live day

Exit code 0 when everything is in step, 1 when a day was quarantined, a session was never captured,
or gcloud is not signed in. The logic lives in src/tools/spx_chain_sync.py (also used by the Sophie
data plugin's spx_chain_sync tool); docs/spx-chain-local-sync.md has the design.
"""

import argparse
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
sys.stdout.reconfigure(encoding="utf-8")

from src.tools.spx_chain_sync import format_status, sync_live_chain  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--dry-run", action="store_true", help="report what would change, write nothing")
    ap.add_argument("--republish", action="store_true", help="re-reshape every mirrored day")
    a = ap.parse_args()
    status = sync_live_chain(dry_run=a.dry_run, republish=a.republish)
    print(format_status(status))
    return 0 if status["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
