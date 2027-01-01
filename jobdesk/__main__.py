"""`python -m jobdesk ...` (see cli.py)."""

import sys

from jobdesk.cli import main

if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main(sys.argv[1:]))
