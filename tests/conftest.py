from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def isolated_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    server_home = tmp_path / "server-home"
    server_home.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("BCN_HOME", str(server_home))
    monkeypatch.setenv("HOME", str(server_home))
    monkeypatch.setenv("USERPROFILE", str(server_home))
    return server_home
