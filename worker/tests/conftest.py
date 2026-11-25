from __future__ import annotations

from pathlib import Path
from types import ModuleType

import pytest

from wh_test_helpers import load_daemon


@pytest.fixture(scope="session")
def daemon() -> ModuleType:
    return load_daemon()


@pytest.fixture
def fake_bin(tmp_path: Path) -> Path:
    path = tmp_path / "bin"
    path.mkdir()
    return path
