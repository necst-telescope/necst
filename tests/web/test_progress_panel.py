"""Local, ROS-free integration checks for the Panel dashboard.

Run with pytest --noconftest tests/web/test_progress_panel.py.
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.request import urlopen

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def manager(monkeypatch):
    # Avoid importing necst.__init__ (requires a configured ROS installation).
    monkeypatch.syspath_prepend(str(ROOT / "necst"))
    from web import progress_manager

    return progress_manager


@pytest.fixture
def monitor(manager, monkeypatch):
    pytest.importorskip("panel")
    with tempfile.TemporaryDirectory(dir="/tmp") as home:
        monkeypatch.setenv("HOME", home)
        monkeypatch.delenv("TELESCOPE", raising=False)
        monkeypatch.delenv("PYTHONPATH", raising=False)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        root = Path(home) / "progress"
        writer = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin/progress-demo.py"),
                "--root",
                str(root),
                "--write-only",
            ]
        )
        args = dict(
            progress_script=ROOT / "bin/progress.py",
            progress_root=root,
            host="127.0.0.1",
            port=port,
            no_ros=True,
            log_dir=Path(home),
        )
        owner = manager.ProgressMonitorManager(**args)
        try:
            for _ in range(100):
                if (root / "current_observation_progress.json").exists():
                    break
                time.sleep(0.05)
            else:
                pytest.fail("Synthetic writer produced no snapshot")
            assert owner.launch()[0]
            for _ in range(150):
                if owner.check_health()[0]:
                    break
                time.sleep(0.1)
            else:
                pytest.fail(
                    f"Panel failed to start: {Path(owner.status().stderr_path).read_text()}"
                )
            yield owner, manager.ProgressMonitorManager(**args), writer
        finally:
            owner.stop_if_owned()
            writer.terminate()
            writer.wait(timeout=5)


def test_health_and_ownership_without_http(manager, monkeypatch, request):
    def no_http(*args, **kwargs):
        pytest.fail("local Progress health must use the Unix socket")

    monkeypatch.setattr(manager.urllib.request, "urlopen", no_http)
    # Request the fixture only after disabling HTTP, including during launch.
    owner, external, _ = request.getfixturevalue("monitor")
    assert owner.status().status == "managed"
    ok, _, data = external.launch()
    assert ok and data["status"] == "external" and not data["owned_by_console"]
    assert external.stop_if_owned()[0]
    assert owner.check_health()[0]
    assert manager.read_time_sync_health(owner.url) == {"enabled": False}
    assert owner.stop_if_owned()[0]
    assert not manager.progress_health.socket_path(owner.port).exists()
    assert not external.check_health()[0]


def test_export_urls(monitor):
    owner, _, _ = monitor
    for suffix in ("state?events=12", "events?limit=200", "progress", "plan", "health"):
        with urlopen(owner.url + "api/" + suffix, timeout=5) as response:
            payload = json.load(response)
            assert response.headers["Cache-Control"] == "no-store"
            if suffix.startswith("state"):
                assert payload["snapshot"]["observation"]["type"] == "OTF"
                assert len(payload["events"]) <= 12
            elif suffix.startswith("events"):
                assert isinstance(payload, list)
            else:
                assert isinstance(payload, dict)


def test_panel_push_and_layout(monitor):
    playwright = pytest.importorskip("playwright.sync_api")
    owner, _, writer = monitor
    with playwright.sync_playwright() as pw:
        browser = pw.chromium.launch(channel=os.environ.get("CHROME_CHANNEL"))
        page = browser.new_page(viewport={"width": 1500, "height": 1040})
        errors = []
        requests = []
        page.on("pageerror", lambda exc: errors.append(str(exc)))
        page.on(
            "request",
            lambda req: (
                requests.append(req.url)
                if "/api/" in req.url or "webawesome" in req.url
                else None
            ),
        )
        page.route("**/api/**", lambda route: route.abort())
        page.goto(owner.url)
        page.wait_for_function(
            "document.querySelector('#heroTarget').textContent.includes('Orion')"
        )
        assert page.locator("[data-card-id]").count() == 10
        assert page.locator("#bar progress").count() == 1
        assert not page.locator("wa-card,wa-button,wa-badge").count()
        elapsed = page.inner_text("#tileElapsedValue")
        page.wait_for_function(
            "v => document.querySelector('#tileElapsedValue').textContent !== v",
            arg=elapsed,
        )
        page.click("#plotScalePlus")
        page.click("#layoutMenuButton")
        page.click("#layoutToggle")
        page.wait_for_selector("body.layout-unlocked")
        page.locator('[data-card-id="position"] .card-font-btn').last.click()
        page.reload()
        page.wait_for_function(
            "document.querySelector('#heroTarget').textContent.includes('Orion')"
        )
        assert page.inner_text("#plotScaleReadout") == "108%"
        assert (
            page.locator('[data-card-id="position"]').get_attribute("data-font-scale")
            == "1.05"
        )
        page.click("#terminalOpen")
        page.wait_for_function("document.querySelector('#terminalDrawer').open")
        assert "OTF" in page.inner_text("#terminal")
        writer.terminate()
        writer.wait(timeout=5)
        page.wait_for_function(
            "document.querySelector('#freshBadge').textContent.includes('Stale')"
        )
        path = owner.progress_root / "current_observation_progress.json"
        snapshot = json.loads(path.read_text())
        snapshot["lifecycle"]["state"] = "finished"
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(snapshot))
        tmp.replace(path)
        page.wait_for_function(
            "document.querySelector('#freshBadge').textContent === 'finished'"
        )
        owner.stop_if_owned()
        page.wait_for_function(
            "document.querySelector('#freshBadge').textContent === 'Offline'"
        )
        assert not requests
        assert not errors
        browser.close()
