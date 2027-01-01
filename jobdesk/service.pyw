"""The job desk service, with no console window: the Windows task "SOPHIE job desk" runs this at logon with the
pipeline's pythonw.exe. Its output goes to SOPHIE's jobs/desk.log."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # the sophie-pipeline folder, so `jobdesk` imports

from jobdesk.cli import main  # noqa: E402

sys.exit(main(["serve"]))
