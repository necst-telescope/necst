#!/usr/bin/env python3
from pathlib import Path
import json
import sys

root = Path(__file__).resolve().parent
app = (root / "app.js").read_text()
report = {"checks": [], "failures": []}


def check(name, ok, detail=""):
    rec = {"name": name, "ok": bool(ok), "detail": detail}
    report["checks"].append(rec)
    if not ok:
        report["failures"].append(rec)


check(
    "v3.10 staged partial path removed",
    "spectraBundlePartial" not in app and "STAGED_" not in app,
)
check("completed running mean function exists", "completedRunningMeanSpectrum" in app)
check("replay frame function exists", "renderReplayFrame" in app)
check(
    "wall-clock replay advancement constants exist",
    "REPLAY_LIGHT_RENDER_INTERVAL_MS" in app or "PLAY_INTERVAL_MS" in app,
)
check("TP shared margin exists", "TP_TIME_MARGIN" in app)
check("data source modes exist", ("direct" in app.lower() and "rsync" in app.lower()))

out = root / "validation_report_v3_11_regression.json"
out.write_text(json.dumps(report, indent=2, ensure_ascii=False))
print(json.dumps(report, indent=2, ensure_ascii=False))
sys.exit(1 if report["failures"] else 0)
