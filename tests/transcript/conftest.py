"""
Pytest fixtures for transcript-based tests.
"""
from pathlib import Path

import pytest


def pytest_addoption(parser):
    parser.addoption(
        "--transcript", default=None,
        help="Run only transcripts matching this substring (e.g. --transcript 01)"
    )


@pytest.fixture
def isolated_bb_dir(tmp_path: Path) -> Path:
    """Create isolated BB_DIRECTORY for transcript tests.

    Each transcript test gets its own isolated store directory to ensure
    tests don't interfere with each other when run in parallel.

    Returns:
        Path to isolated BB_DIRECTORY (with store.json and sha256/ created)
    """
    bb_dir = tmp_path / "bb_store"
    store_dir = bb_dir / "sha256"
    store_dir.mkdir(parents=True)
    (bb_dir / "store.json").write_text('{"schema_version": 1}\n', encoding="utf-8")
    return bb_dir
