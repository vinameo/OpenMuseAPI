"""Pytest configuration — isolate DB and capture files per test session."""
import os
import tempfile
from pathlib import Path

_TEST_TMP = Path(tempfile.mkdtemp(prefix="muse_kit_test_"))
os.environ.setdefault("MUSE_KIT_DB_PATH", str(_TEST_TMP / "test.db"))
os.environ["MUSE_KIT_ENABLE_WS"] = "0"
os.environ["MUSE_KIT_ENABLE_WORKER"] = "0"
os.environ["MUSE_KIT_ENABLE_KEEPALIVE"] = "0"
os.environ["MUSE_KIT_ENABLE_MCP"] = "0"
os.environ["MUSE_KIT_LOAD_PERSISTED"] = "0"
os.environ["MUSE_KIT_API_KEY"] = ""

import pytest

from server.services import bridge_client, capture_store


@pytest.fixture(autouse=True)
def _isolated_capture_store(tmp_path, monkeypatch):
    """Redirect global CaptureStore to a per-test temporary directory and isolate persisted profiles."""
    isolated = capture_store.CaptureStore(capture_dir=tmp_path / "captures")
    monkeypatch.setattr(capture_store, "_store", isolated)
    bridge_client.get_bridge_client()._persisted_profiles.clear()
    yield
    bridge_client.get_bridge_client()._persisted_profiles.clear()
