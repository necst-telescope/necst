"""Pull the compact quicklook output from the spectrometer PC with rsync.

The analysis PC runs this loop (``bin/quicklook-mirror``). It never writes to
the spectrometer PC. Order per cycle (``data_source_and_rsync_strategy_ja.md``):

1. immutable files first: session static JSON and closed TP chunks
   (``--ignore-existing``, so closed chunks are transferred only once);
2. mutable small files: ``latest/*``, status JSON, flags (overwrite).

Sync state is written to the local ``mirror_status.json`` which is excluded from
rsync. Sync lag never changes product status.
"""

from __future__ import annotations

import logging
import math
import shlex
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional

from .contract import (
    atomic_write_json,
    mirror_status_path,
    read_json,
    source_status_path,
)

logger = logging.getLogger("necst.quicklook.mirror")

COMMON_OPTIONS = [
    "-rt",
    "--partial-dir=.rsync-partial",
    "--delay-updates",
    "--exclude=mirror_status.json",
    "--exclude=*.tmp",
]


@dataclass
class SyncThresholds:
    delayed_sec: float = 10.0
    stale_sec: float = 30.0
    disconnected_failures: int = 3


def build_commands(
    source: str, dest: Path, *, rsync: str = "rsync", extra: Optional[List[str]] = None
) -> List[List[str]]:
    src = source.rstrip("/") + "/"
    dst = str(dest).rstrip("/") + "/"
    base = [rsync, *COMMON_OPTIONS, *(extra or [])]
    immutable = base + [
        "--ignore-existing",
        "--include=sessions/",
        "--include=sessions/*/",
        "--include=sessions/*/manifest.json",
        "--include=sessions/*/timeseries/",
        "--include=sessions/*/timeseries/tp_chunk_*.npz",
        "--exclude=*",
        src,
        dst,
    ]
    mutable = base + [
        "--include=current_session.json",
        "--include=source_status.json",
        "--include=sessions/",
        "--include=sessions/*/",
        "--include=sessions/*/*.json",
        "--include=sessions/*/latest/***",
        "--include=sessions/*/flags/***",
        "--exclude=*",
        src,
        dst,
    ]
    return [immutable, mutable]


def classify(
    *,
    exit_code: Optional[int],
    consecutive_failures: int,
    last_success_unix: Optional[float],
    sync_lag_sec: Optional[float],
    now: float,
    thresholds: SyncThresholds,
) -> str:
    if consecutive_failures >= thresholds.disconnected_failures:
        return "disconnected"
    if last_success_unix is None:
        return "disconnected" if exit_code not in (None, 0) else "starting"
    since = now - last_success_unix
    if since >= thresholds.stale_sec:
        return "stale"
    if sync_lag_sec is not None and sync_lag_sec >= thresholds.delayed_sec:
        return "delayed"
    if since >= thresholds.delayed_sec:
        return "delayed"
    return "live"


class RsyncMirror:
    def __init__(
        self,
        source: str,
        dest: Path,
        *,
        interval_sec: float = 2.0,
        timeout_sec: float = 30.0,
        rsync: str = "rsync",
        extra_options: Optional[List[str]] = None,
        thresholds: Optional[SyncThresholds] = None,
    ) -> None:
        self.source = source
        self.dest = Path(dest)
        self.interval_sec = float(interval_sec)
        self.timeout_sec = float(timeout_sec)
        self.commands = build_commands(
            source, self.dest, rsync=rsync, extra=extra_options
        )
        self.thresholds = thresholds or SyncThresholds()
        self.consecutive_failures = 0
        self.last_success_unix: Optional[float] = None
        self.last_exit_code: Optional[int] = None
        self.last_error = ""
        self.n_syncs = 0

    def sync_once(self) -> int:
        start = time.time()
        code = 0
        for cmd in self.commands:
            try:
                proc = subprocess.run(
                    cmd, capture_output=True, text=True, timeout=self.timeout_sec
                )
                code = proc.returncode
                if code not in (0, 24):  # 24: files vanished during transfer
                    self.last_error = (proc.stderr or proc.stdout).strip()[-500:]
                    break
                code = 0
            except subprocess.TimeoutExpired:
                code, self.last_error = -1, f"rsync timed out after {self.timeout_sec}s"
                break
            except OSError as exc:
                code, self.last_error = -2, f"cannot run rsync: {exc}"
                break
        end = time.time()
        self.n_syncs += 1
        self.last_exit_code = code
        if code == 0:
            self.consecutive_failures = 0
            self.last_success_unix = end
            self.last_error = ""
        else:
            self.consecutive_failures += 1
            logger.warning(f"rsync failed ({code}): {self.last_error}")
        self.write_status(start, end)
        return code

    def write_status(self, start: float, end: float) -> None:
        source = read_json(source_status_path(self.dest), {}) or {}
        latest = source.get("latest_record_time_unix")
        now = time.time()
        lag = None
        running = source.get("producer_state") not in ("stopped", None)
        if running and isinstance(latest, (int, float)) and math.isfinite(latest):
            lag = max(0.0, now - float(latest))
        state = classify(
            exit_code=self.last_exit_code,
            consecutive_failures=self.consecutive_failures,
            last_success_unix=self.last_success_unix,
            sync_lag_sec=lag,
            now=now,
            thresholds=self.thresholds,
        )
        atomic_write_json(
            mirror_status_path(self.dest),
            {
                "data_source_mode": "rsync_mirror",
                "source": self.source,
                "last_sync_start_unix": start,
                "last_sync_end_unix": end,
                "last_sync_exit_code": self.last_exit_code,
                "last_sync_elapsed_sec": end - start,
                "last_success_unix": self.last_success_unix,
                "consecutive_failures": self.consecutive_failures,
                "available_time_unix": latest,
                "sync_lag_sec": lag,
                "sync_state": state,
                "interval_sec": self.interval_sec,
                "thresholds": {
                    "delayed_sec": self.thresholds.delayed_sec,
                    "stale_sec": self.thresholds.stale_sec,
                    "disconnected_failures": self.thresholds.disconnected_failures,
                },
                "last_error": self.last_error,
                "n_syncs": self.n_syncs,
                "commands": [shlex.join(c) for c in self.commands],
            },
        )

    def run(self, should_stop=None) -> None:
        self.dest.mkdir(parents=True, exist_ok=True)
        while should_stop is None or not should_stop():
            start = time.time()
            self.sync_once()
            time.sleep(max(0.0, self.interval_sec - (time.time() - start)))
