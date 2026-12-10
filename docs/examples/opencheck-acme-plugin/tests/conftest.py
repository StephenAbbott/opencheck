"""Run offline, against a throwaway data folder, whatever the shell says."""

from __future__ import annotations

import os
import tempfile

os.environ["OPENCHECK_DISABLE_DOTENV"] = "1"
os.environ.setdefault("OPENCHECK_DATA_ROOT", tempfile.mkdtemp(prefix="acme-plugin-"))
