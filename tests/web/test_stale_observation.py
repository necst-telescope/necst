import time
from types import SimpleNamespace

import pytest

from necst.web import operator_console as console


def _stale(monkeypatch, lifecycle, percent, age=6000.0):
    monkeypatch.setattr(console, "_active_launcher_categories", lambda state: set())
    monkeypatch.setattr(console, "_progress_snapshot_update_age_sec", lambda s: age)
    monkeypatch.setattr(
        console, "_recent_safety_release_request_age_sec", lambda *a, **k: None
    )
    operator_status = {
        "server_time_unix": time.time(),
        "system": {"state": lifecycle},
        "progress": {"percent": percent},
        "observation": {"record_name": "necst_allan_test"},
    }
    return console._stale_observation_state(SimpleNamespace(), {}, operator_status)


@pytest.mark.parametrize("lifecycle", ["finished", "aborted", "error", "failed"])
def test_percent_left_by_ended_observation_is_not_running(monkeypatch, lifecycle):
    stale = _stale(monkeypatch, lifecycle, 100.0)
    assert not stale["progress_running"]
    assert not stale["running_stale"]


@pytest.mark.parametrize("lifecycle, percent", [("running", None), ("unknown", 50.0)])
def test_observation_without_final_state_is_stale(monkeypatch, lifecycle, percent):
    assert _stale(monkeypatch, lifecycle, percent)["running_stale"]
    assert not _stale(monkeypatch, lifecycle, percent, age=1.0)["running_stale"]
