#!/usr/bin/env python3
"""観測のふりをする。start と finish はメインPC、record は分光計PCで動かす。"""
import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "necst"))
from quicklook.synthetic import (  # noqa: E402
    QUICKLOOK_SECTION,
    create_record,
    default_streams,
    snapshot_toml,
)

env = os.environ.get
p = argparse.ArgumentParser()
p.add_argument("step", choices=["start", "record", "finish"])
p.add_argument("name", help="記録の名前")
p.add_argument("--mode", choices=["PSW", "OTF"], default="PSW")
p.add_argument("--duration", type=float, default=40.0)
p.add_argument(
    "--record-root",
    type=Path,
    default=env("NECST_RECORD_ROOT", str(Path.home() / "data")),
)
p.add_argument(
    "--progress-root",
    type=Path,
    default=env("NECST_PROGRESS_ROOT", "/tmp/necst_progress"),
)
a = p.parse_args()


def write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text)
    os.replace(tmp, path)


if a.step == "record":
    record = Path(a.record_root) / a.name
    record.mkdir(parents=True)  # 同じ名前の記録があれば止まる
    write(record / "spectral_recording_snapshot.toml", snapshot_toml(default_streams()))
    write(record / "recording_window_setup.toml", QUICKLOOK_SECTION)
    create_record(
        record,
        mode=a.mode,
        duration_sec=a.duration,
        realtime=True,
        write_sidecars=False,
    )
else:
    root = Path(a.progress_root)
    state = "running" if a.step == "start" else "finished"
    write(
        root / a.name / "observation_progress.json",
        json.dumps(
            {
                "schema_version": 1,
                "observation": {"type": a.mode, "record_name": a.name},
                "lifecycle": {"state": state},
            }
        ),
    )
    write(root / "current_observation_record.txt", a.name + "\n")
