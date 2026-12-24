#!/usr/bin/env python3
from pathlib import Path

root = Path(__file__).resolve().parent
app = (root / "app.js").read_text()
html = (root / "index.html").read_text()
checks = [
    ("RadioPointing scan option", "RADIO_POINTING_SCAN" in html and "RP_SCAN" in app),
    (
        "RadioPointing point option",
        "RADIO_POINTING_POINT" in html and "RP_POINT" in app,
    ),
    (
        "Skydip runtime option",
        "SKYDIP" in html and "runtimeCommand:true" in app.replace(" ", ""),
    ),
    (
        "Accumulation selector",
        "accumulationScope" in html
        and "current_repeat" in app
        and "all_repeats" in app,
    ),
    (
        "Skydip no OFF logic",
        "skydip uses HOT/SKY/OTHER and no OFF"
        in (root / "run_v35_logic_checks.js").read_text(),
    ),
    ("Data source selector", "dataSource" in html and "dataSourceModes" in app),
    ("Shared TP time margin", "TP_TIME_MARGIN" in app),
]
failed = [name for name, ok in checks if not ok]
print({"checks": len(checks), "failed": failed})
raise SystemExit(1 if failed else 0)
