"""Boot test for the Streamlit front page (app.py) via streamlit's AppTest (no browser)."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
APP = str(ROOT / "app.py")
HAS_LAKE = (ROOT / "data" / "final" / "game_probs").is_dir()


def _assert_front_page(at: AppTest) -> None:
    assert not at.exception, [e.value for e in at.exception]
    assert [t.value for t in at.title] == ["OddsBook Lake"]
    assert any(b.label == "Run the demo" for b in at.button)
    assert not at.error, [e.value for e in at.error]  # no section fell back to an error box


@pytest.mark.skipif(not HAS_LAKE, reason="local lake data (data/final/game_probs) is absent")
def test_app_renders_with_local_lake():
    at = AppTest.from_file(APP, default_timeout=120).run()
    _assert_front_page(at)
    headers = [h.value for h in at.header]
    assert "Results for week 14" in headers
    message = at.code[-1].value
    assert message.startswith("Hi Alexander") and "[" not in message  # real numbers filled in


def test_app_renders_without_data(tmp_path, monkeypatch):
    """An empty project root (config only, no data/ or reports/) still renders cleanly."""
    (tmp_path / "config").mkdir()
    shutil.copy(ROOT / "config" / "sources.yaml", tmp_path / "config" / "sources.yaml")
    monkeypatch.setenv("ODDSBOOK_ROOT", str(tmp_path))
    at = AppTest.from_file(APP, default_timeout=60).run()
    _assert_front_page(at)
    assert any("Nothing loaded yet" in i.value for i in at.info)
