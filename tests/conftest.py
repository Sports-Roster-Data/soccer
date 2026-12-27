"""Shared test configuration: import paths and an isolated corrections log."""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = Path(__file__).resolve().parent / 'fixtures'

for path in (str(ROOT / 'src'), str(ROOT / 'editor')):
    if path not in sys.path:
        sys.path.insert(0, path)

import roster_corrections  # noqa: E402


@pytest.fixture(autouse=True)
def isolated_corrections(tmp_path, monkeypatch):
    """Point the corrections log at a per-test directory."""
    directory = tmp_path / 'corrections'
    directory.mkdir()
    monkeypatch.setattr(roster_corrections, 'CORRECTIONS_DIR', directory)
    return directory
