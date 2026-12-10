"""The credentials list behind the reuser's setup guide stays honest.

See ``opencheck/credentials.py``. Each test names the place a new key has to
be added when it fails.
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

from opencheck import credentials
from opencheck.config import Settings
from opencheck.credentials import (
    ACCESS_ORDER,
    ACCESS_WORDS,
    CREDENTIAL_NAME_MARKERS,
    CREDENTIALS,
    NOT_CREDENTIALS,
)
from opencheck.sources import REGISTRY
from opencheck.sources.probes import PROBES

REPO = Path(__file__).resolve().parents[2]
BACKEND = REPO / "backend"


def _aliases() -> set[str]:
    return {
        field.alias or name
        for name, field in Settings.model_fields.items()
    }


def test_every_entry_is_named_once() -> None:
    names = [c.env for c in CREDENTIALS]
    assert len(names) == len(set(names))


def test_every_credential_shaped_setting_is_listed() -> None:
    shaped = {
        alias for alias in _aliases()
        if any(marker in alias for marker in CREDENTIAL_NAME_MARKERS)
    }
    missing = shaped - set(credentials.by_env()) - NOT_CREDENTIALS
    assert not missing, (
        "Add these settings to CREDENTIALS in opencheck/credentials.py "
        f"(or to NOT_CREDENTIALS with a reason): {sorted(missing)}"
    )


def test_every_listed_credential_is_a_setting() -> None:
    unknown = set(credentials.by_env()) - _aliases()
    assert not unknown, f"Not a setting in config.py: {sorted(unknown)}"


def test_not_credentials_are_settings_and_not_listed() -> None:
    assert NOT_CREDENTIALS <= _aliases()
    assert not NOT_CREDENTIALS & set(credentials.by_env())


def test_every_key_gated_source_is_named() -> None:
    named = {s for c in CREDENTIALS for s in c.sources}
    gated = {
        sid for sid, adapter in REGISTRY.items()
        if adapter.info.requires_api_key
    }
    missing = gated - named
    assert not missing, (
        f"These sources declare requires_api_key but no credential names "
        f"them: {sorted(missing)}"
    )


def test_every_named_source_is_registered() -> None:
    named = {s for c in CREDENTIALS for s in c.sources}
    unknown = named - set(REGISTRY)
    assert not unknown, f"Not in sources.REGISTRY: {sorted(unknown)}"


def test_every_probe_requirement_is_listed() -> None:
    needed = {env for probe in PROBES.values() for env in probe.requires_env}
    missing = needed - set(credentials.by_env())
    assert not missing, f"Probes need credentials not listed: {sorted(missing)}"


def test_access_values_are_worded_and_ordered() -> None:
    assert set(ACCESS_ORDER) == set(ACCESS_WORDS)
    for c in CREDENTIALS:
        assert c.access in ACCESS_WORDS
        assert c.how.strip().endswith((".", ")"))
        assert c.sources or c.feature, f"{c.env} unlocks nothing named"
        if c.url:
            assert c.url.startswith("https://"), c.env


def test_every_credential_is_in_env_example() -> None:
    text = (REPO / ".env.example").read_text(encoding="utf-8")
    present = set(re.findall(r"^#?\s*([A-Z][A-Z0-9_]+)=", text, re.MULTILINE))
    missing = set(credentials.by_env()) - present
    assert not missing, f"Add to .env.example: {sorted(missing)}"


def test_generated_guide_is_current() -> None:
    result = subprocess.run(
        [sys.executable, "scripts/generate_setup_docs.py", "--check"],
        cwd=BACKEND,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
