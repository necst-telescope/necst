#!/usr/bin/env python3
"""Show NECST observation progress.

Default data source is the lightweight progress files written by
ObservationProgressReporter.  This keeps the command useful even when started
after the observation process has already published its latest state.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import time
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence
from urllib.parse import parse_qs, urlparse

try:
    from necst.web import status_model
except ModuleNotFoundError:
    # Allow direct source-tree execution as ``python3 bin/progress.py`` in an
    # environment where ROS/neclib is not importable yet.  Importing ``necst``
    # normally executes necst/__init__.py, so load this stdlib-only helper by
    # file path as a fallback.
    import importlib.util

    _status_model_path = (
        Path(__file__).resolve().parents[1] / "necst" / "web" / "status_model.py"
    )
    _status_model_spec = importlib.util.spec_from_file_location(
        "necst_progress_status_model", _status_model_path
    )
    if _status_model_spec is None or _status_model_spec.loader is None:
        raise
    status_model = importlib.util.module_from_spec(_status_model_spec)
    _status_model_spec.loader.exec_module(status_model)

try:
    from necst.web import static_files
except ModuleNotFoundError:
    # Same source-tree fallback as status_model above: ``static_files`` is
    # stdlib-only, so load it by path when ``necst`` itself is not importable.
    import importlib.util

    _static_files_path = (
        Path(__file__).resolve().parents[1] / "necst" / "web" / "static_files.py"
    )
    _static_files_spec = importlib.util.spec_from_file_location(
        "necst_progress_static_files", _static_files_path
    )
    if _static_files_spec is None or _static_files_spec.loader is None:
        raise
    static_files = importlib.util.module_from_spec(_static_files_spec)
    _static_files_spec.loader.exec_module(static_files)

_SITE_SUMMARY: Optional[Dict[str, Any]] = None


def progress_site_summary() -> Dict[str, Any]:
    """Site / telescope names for the page header (resolved once, best effort)."""

    global _SITE_SUMMARY
    if _SITE_SUMMARY is not None:
        return _SITE_SUMMARY
    summary: Dict[str, Any] = {
        "telescope": os.environ.get("TELESCOPE") or None,
        "observatory": None,
    }
    try:
        from necst.web import site_config as _site_config

        observatory = _site_config.resolve_site_config().observatory
        if observatory:
            summary["observatory"] = observatory
    except Exception:
        pass
    _SITE_SUMMARY = summary
    return summary


try:
    import tomllib  # Python 3.11+
except ModuleNotFoundError:  # pragma: no cover - old Python fallback
    tomllib = None  # type: ignore[assignment]


ENCODER_MOTION_DEADBAND_DEG = 5.0e-4
ENCODER_MOTION_START_CUMULATIVE_DEG = 8.0e-4
ENCODER_MOTION_HOLD_SEC = 0.8


def safe_name(value: Any) -> str:
    original = str(value or "unknown")
    sanitized = re.sub(r"[^A-Za-z0-9_.-]+", "_", original)
    sanitized = re.sub(r"_+", "_", sanitized).strip("_") or "record"
    if sanitized != original:
        digest = hashlib.sha1(
            original.encode("utf-8", errors="surrogatepass")
        ).hexdigest()[:8]
        sanitized = f"{sanitized}_{digest}"
    return sanitized


def progress_root(value: Optional[str] = None) -> Path:
    return Path(
        value or os.environ.get("NECST_PROGRESS_ROOT", "/tmp/necst_progress")
    ).expanduser()


def live_status_max_age_sec() -> float:
    """Maximum age for live ROS status before it is treated as stale.

    This is intentionally short because Plan View uses live status to decide
    which scan-line section is current.  A stale section status is worse than
    no live status; it makes the dashboard jump to a delayed line fraction.
    """
    try:
        return max(
            0.2, float(os.environ.get("NECST_PROGRESS_LIVE_STATUS_MAX_AGE_SEC", "2.0"))
        )
    except Exception:
        return 2.0


def strip_record_file_header(text: str) -> str:
    """Remove leading NECST FileWriter comment headers if present."""
    lines = text.splitlines()
    start = 0
    while start < len(lines) and (
        not lines[start].strip() or lines[start].lstrip().startswith("#")
    ):
        start += 1
    return "\n".join(lines[start:])


def read_json(path: Path) -> Optional[Dict[str, Any]]:
    try:
        return json.loads(strip_record_file_header(path.read_text(encoding="utf-8")))
    except FileNotFoundError:
        return None
    except json.JSONDecodeError as exc:
        return {"_error": f"invalid JSON in {path}: {exc}"}
    except Exception as exc:
        return {"_error": f"failed to read {path}: {exc}"}


def read_jsonl(
    path: Optional[Path], limit: Optional[int] = None
) -> List[Dict[str, Any]]:
    if path is None:
        return []
    try:
        raw_lines = path.read_text(encoding="utf-8").splitlines()
    except Exception:
        return []
    entries: List[Dict[str, Any]] = []
    for line in raw_lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        try:
            payload = json.loads(line)
        except Exception:
            continue
        if isinstance(payload, dict):
            entries.append(payload)
    if limit is not None and limit >= 0:
        return entries[-limit:]
    return entries


def current_snapshot_path(root: Path) -> Path:
    return root / "current_observation_progress.json"


def current_record_name(root: Path) -> Optional[str]:
    try:
        text = (
            (root / "current_observation_record.txt")
            .read_text(encoding="utf-8")
            .strip()
        )
        return text or None
    except Exception:
        return None


def latest_events_path(
    root: Path, snapshot: Optional[Dict[str, Any]] = None
) -> Optional[Path]:
    record = None
    if snapshot:
        record = (snapshot.get("observation") or {}).get("record_name")
    record = record or current_record_name(root)
    if record:
        safe = safe_name(record)
        path = root / safe / "observation_events.jsonl"
        if path.exists():
            return path
    candidates = sorted(
        root.glob("*/observation_events.jsonl"),
        key=lambda p: p.stat().st_mtime if p.exists() else 0,
        reverse=True,
    )
    return candidates[0] if candidates else None


def read_recent_events(path: Optional[Path], limit: int) -> List[Dict[str, Any]]:
    if limit <= 0:
        return []
    return read_jsonl(path, limit=limit)


def read_all_events(path: Optional[Path]) -> List[Dict[str, Any]]:
    return read_jsonl(path, limit=None)


def _finite_float(value: Any) -> Optional[float]:
    try:
        out = float(value)
    except Exception:
        return None
    return out if math.isfinite(out) else None



def _topic_age_sec(
    live_payload: Mapping[str, Any],
    key: str,
    payload: Optional[Mapping[str, Any]] = None,
    *,
    now_unix: Optional[float] = None,
) -> Optional[float]:
    """Return the age of a live ROS topic sample, if known.

    Console live telemetry records ``last_message_age_sec`` explicitly.  The
    standalone progress monitor may also carry a payload timestamp.  Treat
    missing age as unknown, not fresh.
    """
    ages = live_payload.get("last_message_age_sec")
    if isinstance(ages, Mapping):
        age = _finite_float(ages.get(key))
        if age is not None:
            return age
    if payload is not None:
        now = float(now_unix if now_unix is not None else time.time())
        for ts_key in (
            "publish_time_unix",
            "time_unix",
            "command_time_unix",
            "encoder_time_unix",
            "query_time_unix",
        ):
            ts = _finite_float(payload.get(ts_key))
            if ts is not None:
                return max(0.0, now - ts)
    return None


def _topic_receipt_age_sec(
    live_payload: Mapping[str, Any],
    key: str,
) -> Optional[float]:
    """Return age since the local subscriber actually received this topic.

    This intentionally does *not* use timestamps carried inside the message.
    For antenna command and control topics, message timestamps may describe the
    planned command time rather than the wall-clock arrival time.  Using those
    timestamps made old or interpolated command data look live after abort.
    """
    ages = live_payload.get("last_message_age_sec")
    if isinstance(ages, Mapping):
        age = _finite_float(ages.get(key))
        if age is not None:
            return age
    return None


def _topic_received_fresh(
    live_payload: Mapping[str, Any],
    key: str,
) -> bool:
    age = _topic_receipt_age_sec(live_payload, key)
    return bool(age is not None and age <= live_status_max_age_sec())


def _topic_is_fresh(
    live_payload: Mapping[str, Any],
    key: str,
    payload: Optional[Mapping[str, Any]] = None,
) -> bool:
    age = _topic_age_sec(live_payload, key, payload)
    return bool(age is not None and age <= live_status_max_age_sec())


def _clear_command_fields(mapping: Dict[str, Any]) -> None:
    for key in (
        "command_lon_deg",
        "command_lat_deg",
        "cmd_az_deg",
        "cmd_el_deg",
        "az_cmd_deg",
        "el_cmd_deg",
        "command_frame",
        "command_unit",
        "command_time_unix",
        "command_name",
    ):
        mapping.pop(key, None)


def _clear_tracking_fields(mapping: Dict[str, Any]) -> None:
    for key in (
        "tracking_ok",
        "tracking_error_deg",
        "tracking_status_time_unix",
        "tracking_status_age_sec",
        "tracking_status_source",
    ):
        mapping.pop(key, None)


def _live_truth_scrub_stale_motion(
    out: Dict[str, Any],
    live_payload: Mapping[str, Any],
    *,
    command_valid: bool,
) -> None:
    """Remove stale planned/sidecar motion fields when live ROS says idle.

    Motion display is based on explicit fresh motion/status topics first
    (section status, command queue, control status).  Encoder-delta motion is
    only a fallback and uses a deadband, because the low-order encoder digits
    can jitter while the antenna is physically stopped.
    """
    if not isinstance(out, dict) or not isinstance(live_payload, Mapping):
        return

    antenna = out.setdefault("antenna", {})
    if isinstance(antenna, dict) and not command_valid:
        _clear_command_fields(antenna)
        _clear_tracking_fields(antenna)
        antenna["command_valid"] = False
        antenna["tracking_status_available"] = False
        antenna.setdefault("command_source", "none")

    queue = live_payload.get("queue_status") if isinstance(live_payload.get("queue_status"), Mapping) else {}
    section = live_payload.get("section_status") if isinstance(live_payload.get("section_status"), Mapping) else {}
    control = live_payload.get("control") if isinstance(live_payload.get("control"), Mapping) else {}
    encoder_motion = live_payload.get("encoder_motion") if isinstance(live_payload.get("encoder_motion"), Mapping) else {}

    section_fresh = _topic_received_fresh(live_payload, "section_status")
    section_active = bool(section_fresh and section.get("active"))
    section_stage = str(section.get("section_kind") or section.get("section_label") or "").strip()

    queue_fresh = _topic_received_fresh(live_payload, "queue_status")
    try:
        queue_depth = int(queue.get("queue_depth", 0)) if isinstance(queue, Mapping) else 0
    except Exception:
        queue_depth = 0
    queue_active = bool(queue_fresh and (queue.get("active") or queue_depth > 0))

    control_fresh = _topic_received_fresh(live_payload, "control")
    control_stage = str(control.get("section_kind") or control.get("section_label") or "").strip()
    control_active = bool(
        control_fresh
        and (control.get("controlled") or control.get("tight") or control_stage)
    )

    encoder_motion_fresh = _topic_received_fresh(live_payload, "encoder")
    encoder_moving = bool(encoder_motion_fresh and encoder_motion.get("moving"))

    # command_valid keeps Tracking diagnostics meaningful, but by itself it is
    # not physical movement.  Prefer explicit motion topics; use the encoder
    # only as a deadbanded fallback for manual motion cases.
    live_motion_active = bool(section_active or queue_active or control_active or encoder_moving)
    if section_active:
        motion_source = "section_status"
    elif queue_active:
        motion_source = "queue_status"
    elif control_active:
        motion_source = "control_status"
    elif encoder_moving:
        motion_source = "encoder_delta"
    elif command_valid:
        motion_source = "command"
    else:
        motion_source = "none"

    activity = out.setdefault("activity", {})
    if not isinstance(activity, dict):
        return
    activity["live_motion_active"] = live_motion_active
    activity["live_motion_source"] = motion_source
    activity["encoder_motion_deadband_deg"] = encoder_motion.get("deadband_deg")
    activity["encoder_motion_delta_az_deg"] = encoder_motion.get("delta_az_deg")
    activity["encoder_motion_delta_el_deg"] = encoder_motion.get("delta_el_deg")

    if section_active:
        if section_stage:
            activity["motion_stage"] = section_stage
            activity["control_section_kind"] = section_stage
        activity["control_section_active"] = True
        activity["control_section_fresh"] = True
        activity["control_section_age_sec"] = _topic_age_sec(live_payload, "section_status", section)
        return

    if queue_active:
        if not activity.get("motion_stage") or str(activity.get("motion_stage")).lower() in {"idle", "none", "unknown"}:
            activity["motion_stage"] = "moving"
        return

    if control_active:
        if control_stage:
            activity["motion_stage"] = control_stage
            activity["control_section_kind"] = control_stage
        elif not activity.get("motion_stage") or str(activity.get("motion_stage")).lower() in {"idle", "none", "unknown"}:
            activity["motion_stage"] = "moving"
        return

    if encoder_moving:
        activity["motion_stage"] = "moving"
        return

    # Fresh command without explicit movement can still support tracking error
    # display, but it must not preserve or invent a Moving state.

    # If fresh live status does not support motion, old sidecar/planned values
    # such as ON/line/moving must not remain visible as current state.
    for key in (
        "motion_stage",
        "drive_kind",
        "active_task",
        "control_section_kind",
        "control_section_label",
        "control_id",
        "control_section_uid",
        "control_status_basis",
        "control_section_start_unix",
        "control_section_stop_unix",
        "control_section_command_time_unix",
        "control_section_publish_time_unix",
        "control_section_query_time_unix",
        "control_section_duration_sec",
        "control_section_fraction",
        "phase",
    ):
        activity.pop(key, None)
    activity["active_task"] = "idle"
    activity["phase"] = "IDLE"
    activity["motion_stage"] = "idle"
    activity["drive_kind"] = "idle"
    activity["control_section_active"] = False
    activity["control_section_fresh"] = False
    activity["control_section_age_sec"] = _topic_age_sec(live_payload, "section_status", section)

    geometry = out.get("geometry")
    if isinstance(geometry, dict):
        for key in (
            "current_line_label",
            "live_section_geometry",
        ):
            geometry.pop(key, None)
def _first_present(mapping: Mapping[str, Any], *keys: str) -> Any:
    for key in keys:
        try:
            value = mapping.get(key)
        except Exception:
            value = None
        if value not in (None, ""):
            return value
    return None


def _finite_int(value: Any) -> Optional[int]:
    try:
        out = int(value)
    except Exception:
        return None
    return out


def _bool_config(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return bool(value)
    token = str(value).strip().lower()
    if token in {"1", "true", "yes", "on", "enable", "enabled"}:
        return True
    if token in {"0", "false", "no", "off", "disable", "disabled"}:
        return False
    return default


def _config_section_to_plain_dict(
    section: Any, prefix: str
) -> Optional[Dict[str, Any]]:
    """Convert a neclib ConfigurationView or mapping to unprefixed keys."""
    if isinstance(section, Mapping):
        return dict(section)
    if hasattr(section, "items"):
        try:
            return dict(section.items())
        except Exception:
            pass
    if hasattr(section, "parameters"):
        try:
            raw = dict(section.parameters)
        except Exception:
            return None
        prefix_norm = prefix.replace(".", "_") + "_"
        out: Dict[str, Any] = {}
        for key, value in raw.items():
            key_s = str(key)
            if key_s.startswith(prefix_norm):
                key_s = key_s[len(prefix_norm) :]
            out[key_s] = value
        return out
    return None


def _progress_time_sync_from_necst_config() -> Optional[Dict[str, Any]]:
    """Read [progress.time_sync] from the active NECST/neclib site config.

    This intentionally fails closed.  Progress monitor must remain usable even
    when it is run outside a fully configured NECST/ROS environment.
    """
    try:
        from necst import config as necst_config  # type: ignore
    except Exception:
        return None
    for key in ("progress.time_sync", "progress_time_sync"):
        try:
            section = necst_config.get(key)
        except Exception:
            continue
        plain = _config_section_to_plain_dict(section, key)
        if plain is not None:
            return plain
    return None


def _progress_time_sync_from_toml_text(text: str) -> Optional[Dict[str, Any]]:
    """Extract only [progress.time_sync] from TOML-like site config text.

    Some existing NECST site config files contain constructs that the stdlib
    TOML parser rejects even though neclib can read them.  The fallback reader
    must therefore avoid parsing the entire site file.  It only parses the
    requested section so that an unrelated legacy table elsewhere cannot disable
    the optional progress time-sync indicator.
    """
    if tomllib is None:
        return None
    lines = text.splitlines()
    section_lines: List[str] = []
    in_section = False
    header_pattern = re.compile(r"^\s*\[([^\[\]]+)\]\s*(?:#.*)?$")
    array_header_pattern = re.compile(r"^\s*\[\[([^\[\]]+)\]\]\s*(?:#.*)?$")
    for line in lines:
        header = header_pattern.match(line)
        array_header = array_header_pattern.match(line)
        table_name = None
        if header:
            table_name = header.group(1).strip()
        elif array_header:
            table_name = array_header.group(1).strip()
        if table_name is not None:
            if table_name == "progress.time_sync" or table_name.startswith(
                "progress.time_sync."
            ):
                in_section = True
                section_lines.append(line)
                continue
            if in_section:
                break
        if in_section:
            section_lines.append(line)
    if not section_lines:
        return None
    snippet = "\n".join(section_lines) + "\n"
    try:
        data = tomllib.loads(snippet)
    except Exception:
        return None
    progress = data.get("progress") if isinstance(data, Mapping) else None
    if not isinstance(progress, Mapping):
        return None
    section = progress.get("time_sync")
    return dict(section) if isinstance(section, Mapping) else None


def _progress_time_sync_from_toml_file() -> Optional[Dict[str, Any]]:
    """Fallback section reader used when necst/neclib import is unavailable."""
    telescope = os.environ.get("TELESCOPE")
    filename = f"{telescope}_config.toml" if telescope else "config.toml"
    roots: List[Path] = []
    necst_root = os.environ.get("NECST_ROOT")
    if necst_root:
        roots.append(Path(necst_root).expanduser())
    roots.append(Path.home() / ".necst")
    for root in roots:
        path = root / filename
        try:
            section = _progress_time_sync_from_toml_text(
                path.read_text(encoding="utf-8")
            )
        except Exception:
            continue
        if isinstance(section, Mapping):
            return dict(section)
    return None


def _normalize_time_sync_hosts(raw_hosts: Any) -> List[Dict[str, Any]]:
    hosts: List[Dict[str, Any]] = []
    if raw_hosts is None:
        return hosts
    items: Iterable[Any]
    if isinstance(raw_hosts, Mapping):
        mapped: List[Any] = []
        for name, value in raw_hosts.items():
            if isinstance(value, Mapping):
                entry = dict(value)
                entry.setdefault("name", name)
                mapped.append(entry)
            else:
                mapped.append({"name": name, "host": value})
        items = mapped
    elif isinstance(raw_hosts, (list, tuple)):
        items = raw_hosts
    else:
        items = [raw_hosts]

    for item in items:
        if isinstance(item, str):
            name = item.strip()
            host = name
            method = "auto"
        elif isinstance(item, Mapping):
            host_value = (
                item.get("host")
                if item.get("host") not in (None, "")
                else item.get("address")
            )
            host = str(host_value or "").strip()
            name = str(item.get("name") or host).strip()
            method = str(item.get("method") or "auto").strip().lower()
        else:
            continue
        if not host:
            continue
        hosts.append({"name": name or host, "host": host, "method": method or "auto"})
    return hosts


def load_progress_time_sync_config() -> Optional[Dict[str, Any]]:
    """Return normalized progress time-sync config, or None when absent/disabled.

    The only intended configuration location is the active site config, e.g.
    OMU1p85m_config.toml or NANTEN2_config.toml.  No separate profile switch is
    introduced; TELESCOPE/neclib already selects the site.
    """
    raw = _progress_time_sync_from_necst_config()
    if raw is None:
        raw = _progress_time_sync_from_toml_file()
    if not isinstance(raw, Mapping):
        return None
    hosts = _normalize_time_sync_hosts(raw.get("hosts"))
    enabled = _bool_config(raw.get("enabled"), default=bool(hosts))
    if not enabled or not hosts:
        return None
    interval = _finite_float(raw.get("interval_sec"))
    timeout = _finite_float(raw.get("timeout_sec"))
    ok_offset = _finite_float(raw.get("ok_offset_ms"))
    warn_offset = _finite_float(raw.get("warn_offset_ms"))
    bad_after = _finite_int(raw.get("bad_after_failures"))
    return {
        "enabled": True,
        "hosts": hosts,
        "interval_sec": max(10.0, interval if interval is not None else 60.0),
        "timeout_sec": max(0.2, timeout if timeout is not None else 2.0),
        "ok_offset_ms": max(0.0, ok_offset if ok_offset is not None else 5.0),
        "warn_offset_ms": max(0.0, warn_offset if warn_offset is not None else 20.0),
        "bad_after_failures": max(1, bad_after if bad_after is not None else 3),
    }


def _compact_command(argv: Sequence[str]) -> str:
    return " ".join(str(x) for x in argv)


def _parse_float_token(value: Any) -> Optional[float]:
    if value is None:
        return None
    match = re.search(r"[-+]?\d+(?:\.\d*)?(?:[eE][-+]?\d+)?", str(value))
    return _finite_float(match.group(0)) if match else None


def _split_ntp_assignments(text: str) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for token in re.split(r",\s*|\s+", text.replace("\n", " ")):
        if "=" not in token:
            continue
        key, value = token.split("=", 1)
        key = key.strip().lower()
        if key:
            out[key] = value.strip().strip(',')
    return out


class TimeSyncPoller:
    """Low-frequency best-effort NTP/chrony monitor for progress.py only."""

    def __init__(self, config: Mapping[str, Any]) -> None:
        self.hosts = list(config.get("hosts") or [])
        self.interval_sec = float(config.get("interval_sec") or 60.0)
        self.timeout_sec = float(config.get("timeout_sec") or 2.0)
        self.ok_offset_ms = float(config.get("ok_offset_ms") or 5.0)
        self.warn_offset_ms = float(config.get("warn_offset_ms") or 20.0)
        if self.warn_offset_ms < self.ok_offset_ms:
            self.warn_offset_ms = self.ok_offset_ms
        self.bad_after_failures = int(config.get("bad_after_failures") or 3)
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._failures: Dict[str, int] = {}
        self._state: Dict[str, Any] = {
            "enabled": True,
            "status": "unknown",
            "label": "unknown",
            "summary": "time sync: not checked yet",
            "checked_at_unix": None,
            "hosts": [],
        }
        self._thread = threading.Thread(
            target=self._loop, name="necst-progress-time-sync", daemon=True
        )
        self._thread.start()

    @classmethod
    def from_site_config(cls) -> Optional["TimeSyncPoller"]:
        config = load_progress_time_sync_config()
        if not config:
            return None
        return cls(config)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._state)

    def close(self) -> None:
        self._stop.set()
        try:
            if self._thread.is_alive():
                self._thread.join(timeout=1.0)
        except Exception:
            pass

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.poll_once()
            except Exception as exc:
                with self._lock:
                    self._state = {
                        "enabled": True,
                        "status": "unknown",
                        "label": "unknown",
                        "summary": (
                            "time sync: monitor error "
                            f"({exc.__class__.__name__})"
                        ),
                        "checked_at_unix": time.time(),
                        "hosts": [],
                    }
            self._stop.wait(self.interval_sec)

    def poll_once(self) -> None:
        checked_at = time.time()
        results: List[Dict[str, Any]] = []
        for host_cfg in self.hosts:
            if not isinstance(host_cfg, Mapping):
                continue
            result = self._check_host(host_cfg)
            key = str(result.get("name") or result.get("host") or "host")
            if result.get("status") in {"ok", "warn", "bad"} and not result.get(
                "query_failed"
            ):
                self._failures[key] = 0
            else:
                self._failures[key] = self._failures.get(key, 0) + 1
                result["failures"] = self._failures[key]
                if self._failures[key] >= self.bad_after_failures:
                    result["status"] = "bad"
                    result["synced"] = False
            results.append(result)

        statuses = [str(r.get("status") or "unknown") for r in results]
        ok_count = statuses.count("ok")
        total = len(statuses)
        offsets = [
            abs(float(r["offset_ms"]))
            for r in results
            if _finite_float(r.get("offset_ms")) is not None
        ]
        max_offset = max(offsets) if offsets else None
        if total <= 0:
            status = "unknown"
        elif ok_count == total:
            status = "ok"
        elif any(s in {"bad", "warn"} for s in statuses):
            status = "bad"
        else:
            status = "unknown"
        label = (
            "sync"
            if status == "ok"
            else ("nosync" if status == "bad" else "unknown")
        )
        worst = next(
            (r for r in results if str(r.get("status")) in {"bad", "warn"}),
            next((r for r in results if str(r.get("status")) == "unknown"), None),
        )
        parts = [f"time sync: {label}", f"{ok_count}/{total} OK"]
        if max_offset is not None:
            parts.append(f"max offset {max_offset:.3g} ms")
        if worst is not None and status != "ok":
            reason = str(worst.get("reason") or worst.get("status") or "unknown")
            parts.append(f"worst {worst.get('name')}: {reason}")
        state = {
            "enabled": True,
            "status": status,
            "label": label,
            "summary": ", ".join(parts),
            "checked_at_unix": checked_at,
            "ok_count": ok_count,
            "host_count": total,
            "max_offset_ms": max_offset,
            "hosts": results,
        }
        with self._lock:
            self._state = state

    def _run_command(self, argv: Sequence[str]) -> Dict[str, Any]:
        exe = str(argv[0]) if argv else ""
        if not exe or shutil.which(exe) is None:
            return {
                "ok": False,
                "command_available": False,
                "reason": f"{exe or 'command'} not found",
                "command": _compact_command(argv),
            }
        try:
            proc = subprocess.run(
                list(argv),
                text=True,
                capture_output=True,
                timeout=self.timeout_sec,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return {
                "ok": False,
                "command_available": True,
                "reason": "timeout",
                "command": _compact_command(argv),
            }
        except Exception as exc:
            return {
                "ok": False,
                "command_available": True,
                "reason": exc.__class__.__name__,
                "command": _compact_command(argv),
            }
        text = (proc.stdout or "") + ("\n" + proc.stderr if proc.stderr else "")
        return {
            "ok": proc.returncode == 0 and bool((proc.stdout or "").strip()),
            "command_available": True,
            "returncode": proc.returncode,
            "stdout": proc.stdout or "",
            "stderr": proc.stderr or "",
            "text": text,
            "reason": f"exit {proc.returncode}" if proc.returncode != 0 else "",
            "command": _compact_command(argv),
        }

    def _check_host(self, host_cfg: Mapping[str, Any]) -> Dict[str, Any]:
        name = str(host_cfg.get("name") or host_cfg.get("host") or "host")
        host = str(host_cfg.get("host") or host_cfg.get("address") or name)
        method = str(host_cfg.get("method") or "auto").strip().lower()
        methods = (
            ["chrony", "ntpq", "xntpdq", "ntpdc"]
            if method == "auto"
            else [method]
        )
        last: Optional[Dict[str, Any]] = None
        for candidate in methods:
            result = self._check_host_with_method(name, host, candidate)
            last = result
            # In auto mode, try the next tool only for command/query failures.
            if method == "auto" and result.get("query_failed"):
                continue
            return result
        return last or {
            "name": name,
            "host": host,
            "method": method,
            "status": "unknown",
            "synced": None,
            "reason": "no method usable",
            "query_failed": True,
        }

    def _check_host_with_method(
        self, name: str, host: str, method: str
    ) -> Dict[str, Any]:
        if method in {"chrony", "chronyc"}:
            if host in {"localhost", "127.0.0.1", "::1"}:
                argv = ["chronyc", "-n", "tracking"]
            else:
                argv = ["chronyc", "-n", "-h", host, "tracking"]
            run = self._run_command(argv)
            if not run.get("ok"):
                return self._query_failed_result(name, host, "chrony", run)
            return self._classify_host_result(
                name,
                host,
                "chrony",
                self._parse_chronyc_tracking(str(run.get("stdout") or "")),
            )
        if method == "ntpq":
            argv = ["ntpq", "-n", "-c", "rv", "-c", "peers", host]
            run = self._run_command(argv)
            if not run.get("ok"):
                return self._query_failed_result(name, host, "ntpq", run)
            return self._classify_host_result(
                name,
                host,
                "ntpq",
                self._parse_ntpq_output(str(run.get("stdout") or "")),
            )
        if method == "xntpdq":
            for argv in (
                ["xntpdq", "-n", "-c", "rv", "-c", "peers", host],
                ["xntpdq", "-n", "-p", host],
            ):
                run = self._run_command(argv)
                if run.get("ok"):
                    return self._classify_host_result(
                        name,
                        host,
                        "xntpdq",
                        self._parse_ntpq_output(str(run.get("stdout") or "")),
                    )
                last = run
            return self._query_failed_result(name, host, "xntpdq", last)
        if method == "ntpdc":
            argv = ["ntpdc", "-n", "-c", "sysinfo", "-c", "peers", host]
            run = self._run_command(argv)
            if not run.get("ok"):
                return self._query_failed_result(name, host, "ntpdc", run)
            return self._classify_host_result(
                name,
                host,
                "ntpdc",
                self._parse_ntpdc_output(str(run.get("stdout") or "")),
            )
        return {
            "name": name,
            "host": host,
            "method": method,
            "status": "unknown",
            "synced": None,
            "reason": f"unsupported method {method!r}",
            "query_failed": True,
        }

    def _query_failed_result(
        self, name: str, host: str, method: str, run: Optional[Mapping[str, Any]]
    ) -> Dict[str, Any]:
        return {
            "name": name,
            "host": host,
            "method": method,
            "status": "unknown",
            "synced": None,
            "offset_ms": None,
            "source": "",
            "reason": str((run or {}).get("reason") or "query failed"),
            "query_failed": True,
            "command": str((run or {}).get("command") or ""),
        }

    def _classify_host_result(
        self, name: str, host: str, method: str, parsed: Mapping[str, Any]
    ) -> Dict[str, Any]:
        synced = parsed.get("synced")
        offset_ms = _finite_float(parsed.get("offset_ms"))
        if synced is False:
            status = "bad"
            reason = str(parsed.get("reason") or "unsynchronised")
        elif offset_ms is not None and abs(offset_ms) > self.warn_offset_ms:
            status = "bad"
            reason = f"offset {offset_ms:+.3g} ms"
        elif offset_ms is not None and abs(offset_ms) > self.ok_offset_ms:
            status = "warn"
            reason = f"offset {offset_ms:+.3g} ms"
        elif synced is True:
            status = "ok"
            reason = "synchronised"
        else:
            status = "unknown"
            reason = str(parsed.get("reason") or "sync state unknown")
        return {
            "name": name,
            "host": host,
            "method": method,
            "status": status,
            "synced": synced,
            "offset_ms": offset_ms,
            "source": parsed.get("source") or "",
            "stratum": parsed.get("stratum"),
            "reach": parsed.get("reach"),
            "reason": reason,
            "query_failed": False,
        }

    def _parse_chronyc_tracking(self, text: str) -> Dict[str, Any]:
        out: Dict[str, Any] = {"synced": None, "offset_ms": None, "source": ""}
        for line in text.splitlines():
            if ":" not in line:
                continue
            key, value = line.split(":", 1)
            key_l = key.strip().lower()
            value_s = value.strip()
            if key_l == "reference id":
                out["source"] = value_s
            elif key_l == "stratum":
                out["stratum"] = _finite_int(value_s)
            elif key_l == "system time":
                seconds = _parse_float_token(value_s)
                if seconds is not None:
                    sign = -1.0 if "slow" in value_s.lower() else 1.0
                    out["offset_ms"] = sign * seconds * 1000.0
            elif key_l == "leap status":
                token = value_s.lower()
                if "normal" in token:
                    out["synced"] = True
                elif "not" in token or "unsynchron" in token:
                    out["synced"] = False
                    out["reason"] = value_s
        stratum = _finite_int(out.get("stratum"))
        if stratum is not None and stratum >= 16:
            out["synced"] = False
            out.setdefault("reason", f"stratum {stratum}")
        return out

    def _parse_ntpq_output(self, text: str) -> Dict[str, Any]:
        out: Dict[str, Any] = {"synced": None, "offset_ms": None, "source": ""}
        assignments = _split_ntp_assignments(text)
        if "offset" in assignments:
            # ntpq rv reports offset in milliseconds.
            out["offset_ms"] = _parse_float_token(assignments.get("offset"))
        if "stratum" in assignments:
            out["stratum"] = _finite_int(assignments.get("stratum"))
        leap = str(assignments.get("leap") or "").lower()
        if leap in {"00", "leap_none", "none"}:
            out["synced"] = True
        elif leap in {"11", "leap_alarm", "alarm"}:
            out["synced"] = False
            out["reason"] = f"leap {leap}"
        for line in text.splitlines():
            stripped = line.lstrip()
            if not stripped or stripped[0] not in {"*", "o"}:
                continue
            fields = stripped[1:].split()
            if fields:
                out["source"] = fields[0]
                out["synced"] = True
            if len(fields) >= 9:
                offset = _finite_float(fields[8])
                if offset is not None:
                    out["offset_ms"] = offset
            if len(fields) >= 7:
                out["reach"] = fields[6]
            break
        stratum = _finite_int(out.get("stratum"))
        if stratum is not None and stratum >= 16:
            out["synced"] = False
            out.setdefault("reason", f"stratum {stratum}")
        if out.get("synced") is None and "sync_unspec" in text.lower():
            out["synced"] = False
            out.setdefault("reason", "sync_unspec")
        return out

    def _parse_ntpdc_output(self, text: str) -> Dict[str, Any]:
        out: Dict[str, Any] = {"synced": None, "offset_ms": None, "source": ""}
        for line in text.splitlines():
            if ":" in line:
                key, value = line.split(":", 1)
                key_l = key.strip().lower()
                value_s = value.strip()
                if key_l == "system peer":
                    out["source"] = value_s
                    if value_s and value_s not in {"0.0.0.0", "none"}:
                        out["synced"] = True
                elif key_l == "stratum":
                    out["stratum"] = _finite_int(value_s)
                elif key_l == "leap indicator":
                    token = value_s.lower()
                    if token.startswith("00") or "none" in token:
                        out["synced"] = True
                    elif token.startswith("11") or "alarm" in token:
                        out["synced"] = False
                        out["reason"] = value_s
            stripped = line.lstrip()
            if stripped and stripped[0] in {"*", "o"}:
                fields = stripped[1:].split()
                if fields:
                    out["source"] = fields[0]
                    out["synced"] = True
                # ntpdc peers usually ends with delay, offset, dispersion.
                if len(fields) >= 3:
                    offset = _finite_float(fields[-2])
                    if offset is not None:
                        out["offset_ms"] = (
                            offset * 1000.0 if abs(offset) < 1.0 else offset
                        )
        stratum = _finite_int(out.get("stratum"))
        if stratum is not None and stratum >= 16:
            out["synced"] = False
            out.setdefault("reason", f"stratum {stratum}")
        return out


def angular_delta_deg(measured: float, commanded: float) -> float:
    """Shortest signed angular difference measured - commanded in degrees."""
    try:
        return ((float(measured) - float(commanded) + 180.0) % 360.0) - 180.0
    except Exception:
        return float(measured) - float(commanded)


def _msg_coord(msg: Any, *, prefix: str) -> Dict[str, Any]:
    lon = _finite_float(getattr(msg, "lon", None))
    lat = _finite_float(getattr(msg, "lat", None))
    payload: Dict[str, Any] = {}
    if lon is not None:
        payload[f"{prefix}_lon_deg"] = lon
    if lat is not None:
        payload[f"{prefix}_lat_deg"] = lat
    frame = getattr(msg, "frame", None)
    unit = getattr(msg, "unit", None)
    name = getattr(msg, "name", None)
    ts = _finite_float(getattr(msg, "time", None))
    if frame not in (None, ""):
        payload[f"{prefix}_frame"] = str(frame)
    if unit not in (None, ""):
        payload[f"{prefix}_unit"] = str(unit)
    if name not in (None, ""):
        payload[f"{prefix}_name"] = str(name)
    if ts is not None:
        payload[f"{prefix}_time_unix"] = ts
    return payload


FINAL_LIFECYCLE_STATES = {"finished", "error", "aborted"}


def apply_dynamic_remaining(
    snapshot: Optional[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Return a display/API snapshot with ETA counted down from completion time.

    ObservationProgressReporter writes an estimated_completion_unix whenever it
    has enough event-history data.  The sidecar itself is updated only at state
    transitions, so a watch/web client should derive the current remaining time
    from the completion timestamp while the observation is still active.
    """
    if not isinstance(snapshot, dict):
        return snapshot
    timing = snapshot.get("time")
    lifecycle = (
        snapshot.get("lifecycle") if isinstance(snapshot.get("lifecycle"), dict) else {}
    )
    if not isinstance(timing, dict):
        return snapshot
    state = str(lifecycle.get("state") or "").lower()
    if state in FINAL_LIFECYCLE_STATES:
        if timing.get("estimated_remaining_sec") is not None:
            timing["estimated_remaining_sec"] = 0.0
        return snapshot
    completion = _finite_float(timing.get("estimated_completion_unix"))
    if completion is not None:
        timing["estimated_remaining_sec"] = max(0.0, completion - time.time())
    return snapshot


_RADEC_FRAMES = {"j2000", "radec", "ra/dec", "equatorial", "fk5", "icrs"}
_GALACTIC_FRAMES = {"galactic", "gal", "lb", "l,b"}


def _frame_token(frame: Any) -> str:
    return str(frame or "").strip().lower().replace(" ", "")


def _is_radec_frame(frame: Any) -> bool:
    token = _frame_token(frame)
    return (
        token in _RADEC_FRAMES
        or "j2000" in token
        or "radec" in token
        or token.startswith("fk5")
    )


def _is_galactic_frame(frame: Any) -> bool:
    token = _frame_token(frame)
    return token in _GALACTIC_FRAMES or "gal" in token


def _source_sky_coord_from_geometry(
    geom: Mapping[str, Any],
) -> tuple[Optional[tuple[float, float]], str, str]:
    """Return the best source/reference sky coordinate stored in progress geometry."""
    for key in ("target", "reference"):
        value = geom.get(key)
        pair = _coord_pair(value)
        if pair is None:
            continue
        frame = _coord_frame(value, str(geom.get("frame") or ""))
        return pair, frame, key
    return None, "", ""


def _skycoord_from_lonlat_frame(lon_deg: float, lat_deg: float, frame: Any) -> Any:
    """Create an Astropy SkyCoord for common NECST source coordinate frames.

    RA/Dec <-> Galactic conversion must stay in Astropy rather than a hand-coded
    browser rotation matrix.  The browser only formats fields already derived here.
    """
    from astropy import units as u  # type: ignore
    from astropy.coordinates import FK5, SkyCoord  # type: ignore
    from astropy.time import Time  # type: ignore

    token = _frame_token(frame)
    if token == "icrs":
        return SkyCoord(
            ra=float(lon_deg) * u.deg, dec=float(lat_deg) * u.deg, frame="icrs"
        )
    if _is_radec_frame(frame):
        return SkyCoord(
            ra=float(lon_deg) * u.deg,
            dec=float(lat_deg) * u.deg,
            frame=FK5(equinox=Time("J2000")),
        )
    if _is_galactic_frame(frame):
        return SkyCoord(
            l=float(lon_deg) * u.deg, b=float(lat_deg) * u.deg, frame="galactic"
        )
    return None


def _derive_radec_galactic_from_geometry(geom: Mapping[str, Any]) -> Dict[str, Any]:
    pair, frame, source_key = _source_sky_coord_from_geometry(geom)
    out: Dict[str, Any] = {}
    if pair is None:
        return out
    lon_deg, lat_deg = pair
    if source_key:
        out["source_coordinate_key"] = source_key
    if frame:
        out["source_coordinate_frame"] = frame

    # Preserve native-frame values even when Astropy is unavailable.  This keeps
    # LB->display and RA/Dec->display useful, while avoiding any self-written
    # cross-frame conversion.
    if _is_radec_frame(frame):
        out["target_radec_j2000"] = [float(lon_deg) % 360.0, float(lat_deg), "J2000"]
    if _is_galactic_frame(frame):
        out["target_galactic_lb"] = [float(lon_deg) % 360.0, float(lat_deg), "galactic"]

    try:
        coord = _skycoord_from_lonlat_frame(float(lon_deg), float(lat_deg), frame)
        if coord is None:
            return out
        from astropy import units as u  # type: ignore
        from astropy.coordinates import FK5  # type: ignore
        from astropy.time import Time  # type: ignore

        fk5 = coord.transform_to(FK5(equinox=Time("J2000")))
        gal = coord.galactic
        out["target_radec_j2000"] = [
            float(fk5.ra.to_value(u.deg)) % 360.0,
            float(fk5.dec.to_value(u.deg)),
            "J2000",
        ]
        out["target_galactic_lb"] = [
            float(gal.l.to_value(u.deg)) % 360.0,
            float(gal.b.to_value(u.deg)),
            "galactic",
        ]
        out["coordinate_transform_backend"] = "astropy"
    except Exception as exc:
        # Progress display must never break an observation.  If Astropy is not
        # importable in an offline analysis environment, browser/CLI simply show
        # the native-frame coordinate and leave the cross-frame row blank.
        out["coordinate_transform_backend"] = "unavailable"
        out["coordinate_transform_note"] = (
            f"Astropy coordinate transform unavailable: {exc.__class__.__name__}"
        )
    return out


def _site_longitude_from_snapshot(snapshot: Mapping[str, Any]) -> Optional[float]:
    for section, keys in (
        ("site", ("longitude_deg", "lon_deg", "site_lon_deg")),
        ("observer", ("longitude_deg", "lon_deg", "site_lon_deg")),
        ("observation", ("site_longitude_deg", "longitude_deg", "lon_deg")),
        ("telescope", ("longitude_deg", "lon_deg", "site_lon_deg")),
    ):
        obj = snapshot.get(section)
        if not isinstance(obj, Mapping):
            continue
        for key in keys:
            value = _finite_float(obj.get(key))
            if value is not None:
                return value
    return None


def _format_lst_hms(hours: Any) -> Optional[str]:
    value = _finite_float(hours)
    if value is None:
        return None
    value = value % 24.0
    total = int(round(value * 3600.0)) % (24 * 3600)
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def _lst_hours_with_neclib(unix_sec: float) -> Optional[float]:
    """Use NECST/neclib's canonical Observer.lst when the runtime config exists."""
    try:
        from neclib.coordinates import Observer  # type: ignore
        from necst import config as necst_config  # type: ignore

        location = getattr(necst_config, "location", None)
        if location is None:
            return None
        lst = Observer(location).lst(float(unix_sec))
        if hasattr(lst, "hour"):
            return float(lst.hour)
        if hasattr(lst, "to_value"):
            return float(lst.to_value("hourangle"))
        return float(lst)
    except Exception:
        return None


def _lst_hours_with_astropy(unix_sec: float, lon_deg: float) -> Optional[float]:
    """Use Astropy for LST when neclib Observer is not importable."""
    try:
        from astropy import units as u  # type: ignore
        from astropy.time import Time  # type: ignore

        return float(
            Time(float(unix_sec), format="unix", scale="utc")
            .sidereal_time("mean", longitude=float(lon_deg) * u.deg)
            .hour
        )
    except Exception:
        return None


def _derive_lst(
    snapshot: Mapping[str, Any], *, server_time_unix: Optional[float] = None
) -> Dict[str, Any]:
    timing = snapshot.get("time") if isinstance(snapshot.get("time"), Mapping) else {}
    unix_sec = _finite_float(timing.get("updated_at_unix"))
    if unix_sec is None:
        unix_sec = _finite_float(server_time_unix)
    if unix_sec is None:
        return {}

    lst_hours = _lst_hours_with_neclib(float(unix_sec))
    backend = "neclib.Observer.lst" if lst_hours is not None else ""
    lon_deg = _site_longitude_from_snapshot(snapshot)
    if lst_hours is None and lon_deg is not None:
        lst_hours = _lst_hours_with_astropy(float(unix_sec), float(lon_deg))
        backend = "astropy.time.Time.sidereal_time" if lst_hours is not None else ""
    text = _format_lst_hms(lst_hours)
    if text is None:
        return {}
    out: Dict[str, Any] = {"lst_hours": float(lst_hours) % 24.0, "lst_hms": text}
    if backend:
        out["lst_backend"] = backend
    if lon_deg is not None:
        out["lst_longitude_deg"] = float(lon_deg)
    return out


def apply_display_derivations(
    snapshot: Optional[Dict[str, Any]], *, server_time_unix: Optional[float] = None
) -> Optional[Dict[str, Any]]:
    """Add display-only coordinate/LST derivations to a snapshot.

    The progress sidecar remains the source of truth and keeps original frames.
    Derived fields are added under ``snapshot["display"]`` so CLI/API/Web can
    format the same values.  Cross-frame sky transforms are performed only by
    Astropy; LST is taken from neclib Observer when available, otherwise Astropy.
    """
    if not isinstance(snapshot, dict):
        return snapshot
    out = copy.deepcopy(snapshot)
    geom = out.get("geometry") if isinstance(out.get("geometry"), Mapping) else {}
    display: Dict[str, Any] = {}
    if isinstance(geom, Mapping):
        display.update(_derive_radec_galactic_from_geometry(geom))
    display.update(_derive_lst(out, server_time_unix=server_time_unix))
    if display:
        out.setdefault("display", {}).update(display)
    return out


def _live_payload_has_position(live_payload: Mapping[str, Any]) -> bool:
    """Return True when live ROS telemetry has enough antenna data to display.

    Observation progress files may legitimately be absent while the telescope is
    idle.  In that case the dashboard should still show current encoder Az/El
    when ROS is running, but it must not fabricate an observation merely because
    unrelated topics such as weather or queue status are available.
    """
    if not isinstance(live_payload, Mapping):
        return False
    encoder = (
        live_payload.get("encoder")
        if isinstance(live_payload.get("encoder"), Mapping)
        else {}
    )

    # An idle snapshot must represent the actual telescope position.  Use only
    # the real encoder topic here.  AntennaPointingStatus is a diagnostic topic
    # and may be invalid or extrapolated when no command is active.
    return (
        _finite_float(encoder.get("encoder_lon_deg")) is not None
        and _finite_float(encoder.get("encoder_lat_deg")) is not None
    )


def make_idle_live_snapshot(
    live_payload: Mapping[str, Any], *, now_unix: Optional[float] = None
) -> Dict[str, Any]:
    """Build a minimal display-only snapshot for idle live telemetry.

    This snapshot is used only by progress.py.  It is not written back to
    ``current_observation_progress.json`` and therefore does not affect the
    observation runtime.
    """
    now = float(now_unix if now_unix is not None else time.time())
    return {
        "observation": {
            "type": "idle",
            "record_name": "-",
            "obs_file": "-",
            "target": "-",
        },
        "lifecycle": {
            "state": "idle",
            "status": "idle",
        },
        "plan": {
            "label": "no active observation",
            "mode": "-",
            "role": "idle",
            "total": 0,
        },
        "activity": {
            "phase": "IDLE",
            "drive_kind": "idle",
            "motion_stage": "idle",
            "data_state": "no active observation",
        },
        "geometry": {
            "kind": "idle",
            "frame": "altaz",
            "unit": "deg",
        },
        "data": {
            "expected_metadata_position": "-",
            "expected_metadata_id": "-",
        },
        "time": {
            "updated_at_unix": now,
            "elapsed_sec": None,
            "estimated_remaining_sec": None,
            "remaining_method": "idle/live-telemetry",
            "remaining_confidence": "n/a",
        },
        "display": {
            "idle_live_telemetry": True,
            "idle_message": "No active observation; showing live antenna telemetry.",
        },
    }


def merge_live_telemetry(
    snapshot: Optional[Dict[str, Any]], live: Optional[Mapping[str, Any]]
) -> Optional[Dict[str, Any]]:
    """Return a display-only snapshot augmented with live ROS telemetry.

    The progress JSON files remain the source of truth while an observation is
    active.  Live ROS values are merged only in the CLI/web process so the
    observation runtime stays free of high-frequency subscriptions.

    If no progress snapshot exists but live antenna position telemetry is
    available, return a minimal ``idle`` snapshot so observers can still see
    current encoder Az/El before starting an observation.  This idle snapshot is
    display-only and is never written to disk.
    """
    if not live:
        return snapshot
    live_payload = dict(live)
    if not isinstance(snapshot, dict):
        if not _live_payload_has_position(live_payload):
            return snapshot
        snapshot = make_idle_live_snapshot(live_payload)
    out = copy.deepcopy(snapshot)
    out["live"] = live_payload

    antenna_update: Dict[str, Any] = {}
    cmd = (
        live_payload.get("command")
        if isinstance(live_payload.get("command"), dict)
        else {}
    )
    enc = (
        live_payload.get("encoder")
        if isinstance(live_payload.get("encoder"), dict)
        else {}
    )
    # AntennaPointingStatus is a diagnostic topic derived from altaz + encoder
    # and may contain interpolated/extrapolated command values even after the
    # real altaz command stream stops.  Do not use it for Current, Command,
    # Tracking, or Moving state in operator-facing displays.
    pointing: Dict[str, Any] = {}
    az_unwrap = (
        live_payload.get("az_unwrap_status")
        if isinstance(live_payload.get("az_unwrap_status"), dict)
        else {}
    )
    # Always start from direct encoder telemetry.  Command display is stricter:
    # it must represent a real, fresh altaz command topic callback only, not an
    # observation plan, old progress snapshot, AntennaPointingStatus, or
    # interpolated section.  Otherwise Command Az/El can keep moving after abort
    # even when no real command topic is being published.
    command_valid = False
    command_source = "none"
    live_ages = (
        live_payload.get("last_message_age_sec")
        if isinstance(live_payload.get("last_message_age_sec"), dict)
        else {}
    )
    command_topic_age = _topic_receipt_age_sec(live_payload, "command")
    command_topic_fresh = _topic_received_fresh(live_payload, "command")
    direct_cmd_az = _finite_float(
        _first_present(cmd, "command_lon_deg", "cmd_az_deg", "az_cmd_deg")
    )
    direct_cmd_el = _finite_float(
        _first_present(cmd, "command_lat_deg", "cmd_el_deg", "el_cmd_deg")
    )
    if direct_cmd_az is not None and direct_cmd_el is not None and command_topic_fresh:
        antenna_update.update(cmd)
        command_valid = True
        command_source = "command_topic"
    if enc:
        antenna_update.update(enc)

    # Intentionally ignore AntennaPointingStatus for normal display.
    # Tracking error is taken only from topic.antenna_tracking below.
    if az_unwrap and az_unwrap.get("enabled"):
        antenna_update["az_unwrap"] = dict(az_unwrap)
        antenna_update["az_unwrap_enabled"] = True
        antenna_update["az_unwrap_valid"] = bool(az_unwrap.get("valid", False))
        antenna_update["az_unwrap_branch"] = az_unwrap.get("branch")
        antenna_update["az_unwrap_raw_az_deg"] = az_unwrap.get("raw_az_deg")
        antenna_update["az_unwrap_state"] = az_unwrap.get("state")
        antenna_update["az_unwrap_reason"] = az_unwrap.get("reason")
    tracking = (
        live_payload.get("tracking")
        if isinstance(live_payload.get("tracking"), dict)
        else {}
    )
    tracking_fresh = bool(tracking and _topic_received_fresh(live_payload, "tracking"))
    terr = _finite_float(tracking.get("error_deg")) if tracking else None
    tracking_available = bool(command_valid and tracking_fresh and terr is not None)
    if tracking_available:
        tstat = _finite_float(tracking.get("time_unix"))
        antenna_update["tracking_status_available"] = True
        antenna_update["tracking_ok"] = bool(tracking.get("ok", False))
        antenna_update["tracking_error_deg"] = terr
        if tstat is not None:
            antenna_update["tracking_status_time_unix"] = tstat
        antenna_update["tracking_status_age_sec"] = _topic_receipt_age_sec(
            live_payload, "tracking"
        )
        antenna_update["tracking_status_source"] = "antenna_tracking"
    else:
        # Do not compute a tracking error from the latest command and latest
        # encoder samples here.  altaz_cmd is a time-tagged command stream and
        # its newest sample is not necessarily the command at the encoder time.
        # NECST's antenna_tracking topic already performs the correct comparison,
        # but it is meaningful for the UI only while a fresh altaz command exists.
        antenna_update["tracking_status_available"] = False
        _clear_tracking_fields(antenna_update)
    # Command Az/El must be backed by an actually received fresh command topic.
    # The progress sidecar and observation plan may contain command-like values,
    # but those are not the live command and must not survive after abort.
    antenna_section = out.setdefault("antenna", {})
    if not command_valid:
        _clear_command_fields(antenna_section)
        _clear_command_fields(antenna_update)
    if not tracking_available:
        _clear_tracking_fields(antenna_section)
        _clear_tracking_fields(antenna_update)
    if antenna_update or isinstance(antenna_section, dict):
        antenna_update["command_valid"] = bool(command_valid)
        antenna_update["command_source"] = command_source
        if command_topic_age is not None:
            antenna_update["command_topic_age_sec"] = command_topic_age
        antenna_section.update(antenna_update)
    weather_payload = (
        live_payload.get("weather")
        if isinstance(live_payload.get("weather"), dict)
        else {}
    )
    if weather_payload:
        out.setdefault("weather", {}).update(weather_payload)
    queue_payload = (
        live_payload.get("queue_status")
        if isinstance(live_payload.get("queue_status"), dict)
        else {}
    )
    if queue_payload:
        out.setdefault("antenna_command_queue", {}).update(queue_payload)
    spec_payload = (
        live_payload.get("spectrometer_status")
        if isinstance(live_payload.get("spectrometer_status"), dict)
        else {}
    )
    if spec_payload:
        out.setdefault("spectrometer", {}).update(spec_payload)
    chopper_payload = (
        live_payload.get("chopper_status")
        if isinstance(live_payload.get("chopper_status"), dict)
        else {}
    )
    if chopper_payload:
        out.setdefault("chopper", {}).update(chopper_payload)

    lifecycle = out.get("lifecycle") if isinstance(out.get("lifecycle"), dict) else {}
    final_state = str(lifecycle.get("state") or "").lower() in {
        "finished",
        "error",
        "aborted",
    }
    section_status = (
        live_payload.get("section_status")
        if isinstance(live_payload.get("section_status"), dict)
        else {}
    )
    ctrl = (
        live_payload.get("control")
        if isinstance(live_payload.get("control"), dict)
        else {}
    )
    if section_status and not final_state:
        activity = out.setdefault("activity", {})
        geometry = out.setdefault("geometry", {})
        data = out.setdefault("data", {})
        # Preserve the observation-progress line index before live antenna
        # section status may overwrite geometry.current_line_index0.  The
        # former answers "which planned OTF item is being processed", while
        # the latter answers "which antenna scan-line section is active now".
        # Mixing them makes Plan View jump to the next line during OFF,
        # standby, or accelerate intervals.
        progress_line_index = geometry.get("current_line_index0")
        if isinstance(progress_line_index, int) and progress_line_index >= 0:
            geometry.setdefault("progress_line_index0", progress_line_index)
        section_kind = section_status.get("section_kind")
        section_label = section_status.get("section_label")
        line_index = section_status.get("line_index")
        if section_kind not in (None, ""):
            activity["motion_stage"] = section_kind
            activity["control_section_kind"] = section_kind
        if section_label not in (None, ""):
            activity["control_section_label"] = section_label
            geometry["current_line_label"] = section_label
        if section_status.get("control_id") not in (None, ""):
            activity["control_id"] = section_status.get("control_id")
        activity["control_tight"] = bool(section_status.get("tight", False))
        activity["control_section_uid"] = section_status.get("section_uid")
        activity["control_section_plan_index"] = section_status.get(
            "section_plan_index"
        )
        activity["control_section_sequence_index"] = section_status.get(
            "section_sequence_index"
        )
        activity["control_section_line_index"] = line_index
        activity["control_status_basis"] = section_status.get("status_basis")
        activity["control_section_active"] = bool(section_status.get("active", False))
        activity["control_section_science_line"] = bool(
            section_status.get("science_line", False)
        )
        activity["control_section_interrupt_ok"] = bool(
            section_status.get("interrupt_ok", False)
        )
        activity["control_section_start_unix"] = section_status.get(
            "section_start_unix"
        )
        activity["control_section_stop_unix"] = section_status.get("section_stop_unix")
        activity["control_section_duration_sec"] = section_status.get(
            "section_duration_sec"
        )
        activity["control_section_command_time_unix"] = section_status.get(
            "command_time_unix"
        )
        activity["control_section_query_time_unix"] = section_status.get(
            "query_time_unix"
        )
        activity["control_section_publish_time_unix"] = section_status.get(
            "publish_time_unix"
        )
        pub_time = section_status.get("publish_time_unix")
        try:
            section_age = max(0.0, time.time() - float(pub_time))
        except Exception:
            section_age = None
        activity["control_section_age_sec"] = section_age
        activity["control_section_fresh"] = bool(
            section_age is not None and section_age <= live_status_max_age_sec()
        )
        if section_status.get("fraction_valid"):
            activity["control_section_fraction"] = section_status.get(
                "nominal_fraction"
            )
        if isinstance(line_index, int) and line_index >= 0:
            geometry["current_line_index0"] = line_index
            if data.get("latest_control_line_index") is None:
                data["latest_control_line_index"] = line_index
        if section_status.get("geometry_valid"):
            geometry["live_section_geometry"] = {
                "frame": section_status.get("section_frame"),
                "unit": section_status.get("section_unit"),
                "start": [
                    section_status.get("section_start_lon_deg"),
                    section_status.get("section_start_lat_deg"),
                ],
                "stop": [
                    section_status.get("section_stop_lon_deg"),
                    section_status.get("section_stop_lat_deg"),
                ],
                "speed_deg_per_sec": section_status.get("section_speed_deg_per_sec"),
            }
    elif ctrl and not final_state:
        activity = out.setdefault("activity", {})
        geometry = out.setdefault("geometry", {})
        section_kind = ctrl.get("section_kind")
        section_label = ctrl.get("section_label")
        ctrl_id = ctrl.get("id")
        line_index = ctrl.get("line_index")
        if section_kind not in (None, ""):
            activity["motion_stage"] = section_kind
            activity["control_section_kind"] = section_kind
        if section_label not in (None, ""):
            activity["control_section_label"] = section_label
            geometry["current_line_label"] = section_label
        if ctrl_id not in (None, ""):
            activity["control_id"] = ctrl_id
        if ctrl.get("tight") is not None:
            activity["control_tight"] = bool(ctrl.get("tight"))
        activity["control_section_line_index"] = line_index
        if isinstance(line_index, int) and line_index >= 0:
            geometry["current_line_index0"] = line_index
            data = out.setdefault("data", {})
            # Do not overwrite expected_metadata_line_index for non-scan-block
            # integrations; only fill a display helper when no explicit value is
            # present.
            if data.get("latest_control_line_index") is None:
                data["latest_control_line_index"] = line_index
    _live_truth_scrub_stale_motion(out, live_payload, command_valid=command_valid)
    return apply_dynamic_remaining(out)


class LiveRosCache:
    """Optional best-effort ROS telemetry cache for the progress CLI/web UI."""

    def __init__(self, *, enabled: bool = True) -> None:
        self.requested = bool(enabled)
        self.available = False
        self.error: Optional[str] = None
        self._rclpy = None
        self._node = None
        self._owns_context = False
        self._lock = threading.RLock()
        self._executor = None
        self._spin_thread: Optional[threading.Thread] = None
        self._spin_mode = "disabled"
        self.control: Dict[str, Any] = {}
        self.command: Dict[str, Any] = {}
        self.encoder: Dict[str, Any] = {}
        self.encoder_motion: Dict[str, Any] = {}
        self._previous_encoder_sample: Optional[Dict[str, float]] = None
        self._encoder_motion_anchor: Optional[Dict[str, float]] = None
        self._last_significant_encoder_motion_unix: Optional[float] = None
        self.tracking: Dict[str, Any] = {}
        self.section_status: Dict[str, Any] = {}
        self.pointing_status: Dict[str, Any] = {}
        self.az_unwrap_status: Dict[str, Any] = {}
        self.queue_status: Dict[str, Any] = {}
        self.spectrometer_status: Dict[str, Any] = {}
        self.chopper_status: Dict[str, Any] = {}
        self.weather: Dict[str, Dict[str, Any]] = {}
        self._sample_counts: Dict[str, int] = {}
        self._last_message_time_unix: Dict[str, float] = {}
        if self.requested:
            self._start()

    def _record_sample_locked(self, key: str) -> None:
        now = time.time()
        self._sample_counts[key] = int(self._sample_counts.get(key, 0)) + 1
        self._last_message_time_unix[key] = now

    def _update_encoder_motion_locked(self, payload: Dict[str, Any]) -> None:
        """Estimate actual antenna motion from encoder samples with deadband.

        The encoder can jitter in the low-order digits while the antenna is
        stopped.  Field tests showed sample-to-sample noise of about 2e-4 deg,
        so this fallback uses a larger deadband plus a small hysteresis and is
        used only when fresher explicit section/queue status is unavailable.
        """

        now = time.time()
        lon = _finite_float(payload.get("encoder_lon_deg"))
        lat = _finite_float(payload.get("encoder_lat_deg"))
        if lon is None or lat is None:
            self.encoder_motion = {
                "moving": False,
                "source": "encoder_unavailable",
                "deadband_deg": ENCODER_MOTION_DEADBAND_DEG,
                "time_unix": now,
            }
            return

        previous = self._previous_encoder_sample
        anchor = self._encoder_motion_anchor or previous
        delta_az = None
        delta_el = None
        anchor_delta_az = None
        anchor_delta_el = None
        per_sample_significant = False
        cumulative_start_significant = False
        was_recently_moving = bool(
            self._last_significant_encoder_motion_unix is not None
            and now - self._last_significant_encoder_motion_unix <= ENCODER_MOTION_HOLD_SEC
        )
        if previous is not None:
            delta_az = abs(lon - previous.get("lon", lon))
            delta_el = abs(lat - previous.get("lat", lat))
            per_sample_significant = bool(
                delta_az > ENCODER_MOTION_DEADBAND_DEG
                or delta_el > ENCODER_MOTION_DEADBAND_DEG
            )
        if anchor is not None and not was_recently_moving:
            anchor_delta_az = abs(lon - anchor.get("lon", lon))
            anchor_delta_el = abs(lat - anchor.get("lat", lat))
            cumulative_start_significant = bool(
                anchor_delta_az > ENCODER_MOTION_START_CUMULATIVE_DEG
                or anchor_delta_el > ENCODER_MOTION_START_CUMULATIVE_DEG
            )

        significant = bool(per_sample_significant or cumulative_start_significant)
        if significant:
            self._last_significant_encoder_motion_unix = now
        held = bool(
            self._last_significant_encoder_motion_unix is not None
            and now - self._last_significant_encoder_motion_unix <= ENCODER_MOTION_HOLD_SEC
        )
        moving = bool(significant or held)
        if self._encoder_motion_anchor is None or (was_recently_moving and not moving):
            self._encoder_motion_anchor = {"lon": lon, "lat": lat, "time_unix": now}
        self.encoder_motion = {
            "moving": moving,
            "source": "encoder_delta" if moving else "encoder_delta_deadband",
            "delta_az_deg": delta_az,
            "delta_el_deg": delta_el,
            "anchor_delta_az_deg": anchor_delta_az,
            "anchor_delta_el_deg": anchor_delta_el,
            "deadband_deg": ENCODER_MOTION_DEADBAND_DEG,
            "start_cumulative_deg": ENCODER_MOTION_START_CUMULATIVE_DEG,
            "hold_sec": ENCODER_MOTION_HOLD_SEC,
            "time_unix": now,
        }
        self._previous_encoder_sample = {"lon": lon, "lat": lat, "time_unix": now}

    def _start(self) -> None:
        try:
            repo_root = str(Path(__file__).resolve().parents[1])
            if repo_root not in sys.path:
                sys.path.insert(0, repo_root)
            import rclpy  # type: ignore
            from necst import config as necst_config  # type: ignore
            from necst.definitions import topic  # type: ignore

            self._rclpy = rclpy
            self._owns_context = not rclpy.ok()
            if self._owns_context:
                rclpy.init(args=None)
            self._node = rclpy.create_node("necst_progress_monitor")

            def control_cb(msg: Any) -> None:
                line_index = getattr(msg, "line_index", -1)
                try:
                    line_index = int(line_index)
                except Exception:
                    line_index = -1
                with self._lock:
                    self.control = {
                        "controlled": bool(getattr(msg, "controlled", False)),
                        "tight": bool(getattr(msg, "tight", False)),
                        "remote": bool(getattr(msg, "remote", False)),
                        "id": str(getattr(msg, "id", "")),
                        "interrupt_ok": bool(getattr(msg, "interrupt_ok", False)),
                        "time_unix": _finite_float(getattr(msg, "time", None)),
                        "section_kind": str(getattr(msg, "section_kind", "")),
                        "section_label": str(getattr(msg, "section_label", "")),
                        "line_index": line_index,
                    }
                    self._record_sample_locked("control")

            def command_cb(msg: Any) -> None:
                with self._lock:
                    self.command = _msg_coord(msg, prefix="command")
                    self._record_sample_locked("command")

            def encoder_cb(msg: Any) -> None:
                with self._lock:
                    self.encoder = _msg_coord(msg, prefix="encoder")
                    self._update_encoder_motion_locked(self.encoder)
                    self._record_sample_locked("encoder")

            def tracking_cb(msg: Any) -> None:
                # TrackingStatus is produced by NECST's antenna tracking node.
                # It compares the encoder position with the command value at the
                # encoder timestamp, using the control-side interpolation/extrapolation.
                # Progress should not recompute tracking error from two latest samples.
                with self._lock:
                    self.tracking = {
                        "ok": bool(getattr(msg, "ok", False)),
                        "error_deg": _finite_float(getattr(msg, "error", None)),
                        "time_unix": _finite_float(getattr(msg, "time", None)),
                    }
                    self._record_sample_locked("tracking")

            def section_status_cb(msg: Any) -> None:
                with self._lock:
                    self.section_status = {
                    "active": bool(getattr(msg, "active", False)),
                    "control_id": str(getattr(msg, "control_id", "")),
                    "section_uid": str(getattr(msg, "section_uid", "")),
                    "section_plan_index": int(getattr(msg, "section_plan_index", -1)),
                    "section_sequence_index": int(
                        getattr(msg, "section_sequence_index", -1)
                    ),
                    "section_kind": str(getattr(msg, "section_kind", "")),
                    "section_label": str(getattr(msg, "section_label", "")),
                    "line_index": int(getattr(msg, "line_index", -1)),
                    "section_start_unix": _finite_float(
                        getattr(msg, "section_start_unix", None)
                    ),
                    "section_stop_unix": _finite_float(
                        getattr(msg, "section_stop_unix", None)
                    ),
                    "section_duration_sec": _finite_float(
                        getattr(msg, "section_duration_sec", None)
                    ),
                    "query_time_unix": _finite_float(
                        getattr(msg, "query_time_unix", None)
                    ),
                    "publish_time_unix": _finite_float(
                        getattr(msg, "publish_time_unix", None)
                    ),
                    "command_time_unix": _finite_float(
                        getattr(msg, "command_time_unix", None)
                    ),
                    "nominal_fraction": _finite_float(
                        getattr(msg, "nominal_fraction", None)
                    ),
                    "fraction_valid": bool(getattr(msg, "fraction_valid", False)),
                    "tight": bool(getattr(msg, "tight", False)),
                    "science_line": bool(getattr(msg, "science_line", False)),
                    "interrupt_ok": bool(getattr(msg, "interrupt_ok", False)),
                    "geometry_valid": bool(getattr(msg, "geometry_valid", False)),
                    "section_frame": str(getattr(msg, "section_frame", "")),
                    "section_unit": str(getattr(msg, "section_unit", "")),
                    "section_start_lon_deg": _finite_float(
                        getattr(msg, "section_start_lon_deg", None)
                    ),
                    "section_start_lat_deg": _finite_float(
                        getattr(msg, "section_start_lat_deg", None)
                    ),
                    "section_stop_lon_deg": _finite_float(
                        getattr(msg, "section_stop_lon_deg", None)
                    ),
                    "section_stop_lat_deg": _finite_float(
                        getattr(msg, "section_stop_lat_deg", None)
                    ),
                    "section_speed_deg_per_sec": _finite_float(
                        getattr(msg, "section_speed_deg_per_sec", None)
                    ),
                    "status_basis": str(getattr(msg, "status_basis", "")),
                    }
                    self._record_sample_locked("section_status")

            def pointing_status_cb(msg: Any) -> None:
                with self._lock:
                    self.pointing_status = {
                    "valid": bool(getattr(msg, "valid", False)),
                    "publish_time_unix": _finite_float(
                        getattr(msg, "publish_time_unix", None)
                    ),
                    "command_time_unix": _finite_float(
                        getattr(msg, "command_time_unix", None)
                    ),
                    "encoder_time_unix": _finite_float(
                        getattr(msg, "encoder_time_unix", None)
                    ),
                    "cmd_az_deg": _finite_float(getattr(msg, "cmd_az_deg", None)),
                    "cmd_el_deg": _finite_float(getattr(msg, "cmd_el_deg", None)),
                    "enc_az_deg": _finite_float(getattr(msg, "enc_az_deg", None)),
                    "enc_el_deg": _finite_float(getattr(msg, "enc_el_deg", None)),
                    "delta_az_deg": _finite_float(getattr(msg, "delta_az_deg", None)),
                    "delta_el_deg": _finite_float(getattr(msg, "delta_el_deg", None)),
                    "delta_az_cos_el_deg": _finite_float(
                        getattr(msg, "delta_az_cos_el_deg", None)
                    ),
                    "tracking_error_deg": _finite_float(
                        getattr(msg, "tracking_error_deg", None)
                    ),
                    "tracking_threshold_deg": _finite_float(
                        getattr(msg, "tracking_threshold_deg", None)
                    ),
                    "tracking_ok": bool(getattr(msg, "tracking_ok", False)),
                    "cmd_age_sec": _finite_float(getattr(msg, "cmd_age_sec", None)),
                    "enc_age_sec": _finite_float(getattr(msg, "enc_age_sec", None)),
                    "command_stale": bool(getattr(msg, "command_stale", False)),
                    "encoder_stale": bool(getattr(msg, "encoder_stale", False)),
                    "basis": str(getattr(msg, "basis", "")),
                    }
                    self._record_sample_locked("pointing_status")

            def az_unwrap_status_cb(msg: Any) -> None:
                with self._lock:
                    self.az_unwrap_status = {
                    "enabled": bool(getattr(msg, "enabled", False)),
                    "valid": bool(getattr(msg, "valid", False)),
                    "mode": str(getattr(msg, "mode", "")),
                    "state": str(getattr(msg, "state", "")),
                    "reason": str(getattr(msg, "reason", "")),
                    "publish_time_unix": _finite_float(
                        getattr(msg, "publish_time_unix", None)
                    ),
                    "encoder_time_unix": _finite_float(
                        getattr(msg, "encoder_time_unix", None)
                    ),
                    "raw_az_deg": _finite_float(getattr(msg, "raw_az_deg", None)),
                    "modulo_az_deg": _finite_float(getattr(msg, "modulo_az_deg", None)),
                    "continuous_az_deg": _finite_float(
                        getattr(msg, "continuous_az_deg", None)
                    ),
                    "branch": int(getattr(msg, "branch", 0)),
                    "branch_nonzero": bool(getattr(msg, "branch_nonzero", False)),
                    "branch_changed": bool(getattr(msg, "branch_changed", False)),
                    "state_age_sec": _finite_float(getattr(msg, "state_age_sec", None)),
                    "persist_age_sec": _finite_float(
                        getattr(msg, "persist_age_sec", None)
                    ),
                }

            def queue_status_cb(msg: Any) -> None:
                with self._lock:
                    self.queue_status = {
                    "active": bool(getattr(msg, "active", False)),
                    "control_id": str(getattr(msg, "control_id", "")),
                    "mode": str(getattr(msg, "mode", "")),
                    "publish_time_unix": _finite_float(
                        getattr(msg, "publish_time_unix", None)
                    ),
                    "command_offset_sec": _finite_float(
                        getattr(msg, "command_offset_sec", None)
                    ),
                    "min_buffer_sec": _finite_float(
                        getattr(msg, "min_buffer_sec", None)
                    ),
                    "max_buffer_sec": _finite_float(
                        getattr(msg, "max_buffer_sec", None)
                    ),
                    "queue_length": int(getattr(msg, "queue_length", 0)),
                    "head_lead_sec": _finite_float(getattr(msg, "head_lead_sec", None)),
                    "tail_lead_sec": _finite_float(getattr(msg, "tail_lead_sec", None)),
                    "last_publish_wall_time_unix": _finite_float(
                        getattr(msg, "last_publish_wall_time_unix", None)
                    ),
                    "last_published_cmd_time_unix": _finite_float(
                        getattr(msg, "last_published_cmd_time_unix", None)
                    ),
                    "publish_gap_sec": _finite_float(
                        getattr(msg, "publish_gap_sec", None)
                    ),
                    "generator_exhausted": bool(
                        getattr(msg, "generator_exhausted", False)
                    ),
                    "guard_latched": bool(getattr(msg, "guard_latched", False)),
                    "reason": str(getattr(msg, "reason", "")),
                }

            def spectrometer_status_cb(msg: Any) -> None:
                self.spectrometer_status = {
                    "valid": bool(getattr(msg, "valid", False)),
                    "recorder_active": bool(getattr(msg, "recorder_active", False)),
                    "saving_enabled": bool(getattr(msg, "saving_enabled", False)),
                    "acquiring": bool(getattr(msg, "acquiring", False)),
                    "publish_time_unix": _finite_float(
                        getattr(msg, "publish_time_unix", None)
                    ),
                    "last_dump_time_unix": _finite_float(
                        getattr(msg, "last_dump_time_unix", None)
                    ),
                    "last_record_time_unix": _finite_float(
                        getattr(msg, "last_record_time_unix", None)
                    ),
                    "last_stream_time_unix": _finite_float(
                        getattr(msg, "last_stream_time_unix", None)
                    ),
                    "last_dump_age_sec": _finite_float(
                        getattr(msg, "last_dump_age_sec", None)
                    ),
                    "latest_time_spectrometer": str(
                        getattr(msg, "latest_time_spectrometer", "")
                    ),
                    "record_every_n": int(getattr(msg, "record_every_n", 0)),
                    "data_queue_size_max": int(getattr(msg, "data_queue_size_max", 0)),
                    "n_streams": int(getattr(msg, "n_streams", 0)),
                    "n_boards": int(getattr(msg, "n_boards", 0)),
                    "missing_board_count": int(getattr(msg, "missing_board_count", 0)),
                    "tp_mode": bool(getattr(msg, "tp_mode", False)),
                    "tp_range_start": int(getattr(msg, "tp_range_start", -1)),
                    "tp_range_stop": int(getattr(msg, "tp_range_stop", -1)),
                    "qlook_ch_start": int(getattr(msg, "qlook_ch_start", -1)),
                    "qlook_ch_stop": int(getattr(msg, "qlook_ch_stop", -1)),
                    "metadata_position": str(getattr(msg, "metadata_position", "")),
                    "metadata_id": str(getattr(msg, "metadata_id", "")),
                    "section_kind": str(getattr(msg, "section_kind", "")),
                    "section_label": str(getattr(msg, "section_label", "")),
                    "line_index": int(getattr(msg, "line_index", -1)),
                    "recorder_path": str(getattr(msg, "recorder_path", "")),
                    "warning": str(getattr(msg, "warning", "")),
                }

            def chopper_status_cb(msg: Any) -> None:
                try:
                    position = int(getattr(msg, "position"))
                except Exception:
                    position = None
                try:
                    insert = bool(getattr(msg, "insert"))
                except Exception:
                    insert = None
                try:
                    insert_position = int(necst_config.chopper_motor_position["insert"])
                    remove_position = int(necst_config.chopper_motor_position["remove"])
                except Exception:
                    insert_position = None
                    remove_position = None
                try:
                    simulator_boolean_only = bool(getattr(necst_config, "simulator", False))
                except Exception:
                    simulator_boolean_only = False
                # ChopperSimulator publishes only the boolean insert flag; the
                # int32 position field remains the ROS default 0.  In real
                # hardware mode, position=0 must be treated as a real counter
                # value.  In simulator mode, display position=0 + insert flag as
                # the simulator state even for NANTEN2 OUT where remove=250.

                if (
                    position is not None
                    and position == insert_position
                    and insert is not False
                ):
                    state = "in"
                elif (
                    position is not None
                    and position == remove_position
                    and insert is not True
                ):
                    state = "out"
                elif simulator_boolean_only and position == 0 and insert is True:
                    state = "in"
                elif simulator_boolean_only and position == 0 and insert is False:
                    state = "out"
                elif insert is True:
                    state = "in?"
                elif insert is False:
                    state = "out?"
                else:
                    state = "unknown"

                with self._lock:
                    self.chopper_status = {
                    "insert": insert,
                    "state": state,
                    "position": position,
                    "time_unix": _finite_float(getattr(msg, "time", None)),
                    }
                    self._record_sample_locked("chopper_status")

            def weather_cb(key: str):
                def _callback(msg: Any) -> None:
                    payload = {
                        "temperature_k": _finite_float(
                            getattr(msg, "temperature", None)
                        ),
                        "in_temperature_k": _finite_float(
                            getattr(msg, "in_temperature", None)
                        ),
                        "pressure_hpa": _finite_float(getattr(msg, "pressure", None)),
                        "humidity_percent": _finite_float(
                            getattr(msg, "humidity", None)
                        ),
                        "in_humidity_percent": _finite_float(
                            getattr(msg, "in_humidity", None)
                        ),
                        "wind_speed_mps": _finite_float(
                            getattr(msg, "wind_speed", None)
                        ),
                        "wind_direction_deg": _finite_float(
                            getattr(msg, "wind_direction", None)
                        ),
                        "rain_rate": _finite_float(getattr(msg, "rain_rate", None)),
                        "time_unix": _finite_float(getattr(msg, "time", None)),
                    }
                    with self._lock:
                        self.weather[key] = payload
                    self._record_sample_locked(f"weather/{key}")

                return _callback

            topic.antenna_control_status.subscription(self._node, control_cb)
            topic.altaz_cmd.subscription(self._node, command_cb)
            topic.antenna_encoder.subscription(self._node, encoder_cb)
            try:
                topic.antenna_tracking.subscription(self._node, tracking_cb)
            except Exception:
                # Older deployments may not expose this topic; in that case the
                # monitor should still show Az/El and simply mark tracking status
                # as unavailable.
                pass
            for topic_obj, callback in (
                (getattr(topic, "antenna_section_status", None), section_status_cb),
                (getattr(topic, "antenna_az_unwrap_status", None), az_unwrap_status_cb),
                (getattr(topic, "antenna_command_queue_status", None), queue_status_cb),
                (getattr(topic, "spectrometer_status", None), spectrometer_status_cb),
                (getattr(topic, "chopper_status", None), chopper_status_cb),
            ):
                try:
                    if topic_obj is not None:
                        topic_obj.subscription(self._node, callback)
                except Exception:
                    pass
            # Weather topics are indexed (typically /weather/ambient/out and
            # /weather/ambient/in).  Subscribe explicitly to both common keys; if
            # a site has only one of them, ROS simply leaves the other empty.
            try:
                topic.weather["out"].subscription(self._node, weather_cb("out"))
                topic.weather["in"].subscription(self._node, weather_cb("in"))
            except Exception:
                pass
            self.available = True
            self._start_background_spin()
        except Exception as exc:
            self.available = False
            self.error = str(exc)
            try:
                if self._node is not None:
                    self._node.destroy_node()
            except Exception:
                pass
            self._node = None

    def _start_background_spin(self) -> None:
        """Continuously drain ROS callbacks in a background executor.

        Request-driven ``spin_once(0)`` is not enough for the web monitor once
        v39 subscribes to several status topics.  ``spin_once`` processes at
        most one ready callback, so a 1 Hz HTTP refresh can leave section,
        pointing, queue, and spectrometer status several seconds stale.  The
        dashboard must cache live ROS telemetry independently of browser
        refreshes.
        """
        if not (self.available and self._rclpy is not None and self._node is not None):
            return
        try:
            from rclpy.executors import MultiThreadedExecutor  # type: ignore

            executor = MultiThreadedExecutor(num_threads=2)
            executor.add_node(self._node)
            self._executor = executor
            self._spin_mode = "background-executor"
            self._spin_thread = threading.Thread(
                target=executor.spin,
                name="necst-progress-ros-spin",
                daemon=True,
            )
            self._spin_thread.start()
        except Exception as exc:
            # Fall back to explicit spin_once calls used by older progress.py.
            # This is less responsive but keeps --no-ros and old ROS installs usable.
            self._executor = None
            self._spin_thread = None
            self._spin_mode = "request-spin-fallback"
            self.error = f"background ROS spin disabled: {exc}"

    def spin_once(self, timeout_sec: float = 0.0) -> None:
        if not (self.available and self._rclpy is not None and self._node is not None):
            return
        if self._executor is not None:
            return
        try:
            self._rclpy.spin_once(self._node, timeout_sec=timeout_sec)
        except Exception as exc:
            self.error = str(exc)
            self.available = False

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            now = time.time()
            last_age_sec = {
                key: max(0.0, now - float(ts))
                for key, ts in self._last_message_time_unix.items()
            }
            payload: Dict[str, Any] = {
                "available": self.available,
                "spin_mode": self._spin_mode,
                "sample_counts": dict(self._sample_counts),
                "last_message_time_unix": dict(self._last_message_time_unix),
                "last_message_age_sec": last_age_sec,
                "received_topics": sorted(self._sample_counts),
            }
            if self.error:
                payload["error"] = self.error
            if self.control:
                payload["control"] = dict(self.control)
            if self.command:
                payload["command"] = dict(self.command)
            if self.encoder:
                payload["encoder"] = dict(self.encoder)
            if self.encoder_motion:
                payload["encoder_motion"] = dict(self.encoder_motion)
            if self.tracking:
                payload["tracking"] = dict(self.tracking)
            if self.section_status:
                payload["section_status"] = dict(self.section_status)
            # AntennaPointingStatus is intentionally not exposed to the status
            # model.  It is diagnostic/extrapolated and must not drive
            # Command Az/El, Tracking, or Moving display.
            if self.az_unwrap_status:
                payload["az_unwrap_status"] = dict(self.az_unwrap_status)
            if self.queue_status:
                payload["queue_status"] = dict(self.queue_status)
            if self.spectrometer_status:
                payload["spectrometer_status"] = dict(self.spectrometer_status)
            if self.chopper_status:
                payload["chopper_status"] = dict(self.chopper_status)
            if self.weather:
                payload["weather"] = {
                    key: dict(value) for key, value in self.weather.items()
                }
            return payload

    def close(self) -> None:
        try:
            if self._executor is not None:
                try:
                    self._executor.shutdown()
                except Exception:
                    pass
        except Exception:
            pass
        try:
            if self._spin_thread is not None and self._spin_thread.is_alive():
                self._spin_thread.join(timeout=1.0)
        except Exception:
            pass
        try:
            if self._node is not None:
                self._node.destroy_node()
        except Exception:
            pass
        try:
            if self._owns_context and self._rclpy is not None and self._rclpy.ok():
                self._rclpy.shutdown()
        except Exception:
            pass


def latest_plan_path(
    root: Path, snapshot: Optional[Dict[str, Any]] = None
) -> Optional[Path]:
    record = None
    if snapshot:
        record = (snapshot.get("observation") or {}).get("record_name")
    record = record or current_record_name(root)
    if record:
        safe = safe_name(record)
        path = root / safe / "observation_plan.json"
        if path.exists():
            return path
    candidates = sorted(
        root.glob("*/observation_plan.json"),
        key=lambda p: p.stat().st_mtime if p.exists() else 0,
        reverse=True,
    )
    return candidates[0] if candidates else None


def fmt_time(seconds: Optional[float], approx: bool = False) -> str:
    if seconds is None:
        return "--:--:--"
    try:
        sec = max(0, int(float(seconds)))
    except Exception:
        return "--:--:--"
    h, r = divmod(sec, 3600)
    m, s = divmod(r, 60)
    prefix = "≈" if approx else ""
    return f"{prefix}{h:02d}:{m:02d}:{s:02d}"


def fmt_seconds_short(seconds: Optional[float], approx: bool = False) -> str:
    if seconds is None:
        return "--.-s"
    try:
        value = max(0.0, float(seconds))
    except Exception:
        return "--.-s"
    prefix = "≈" if approx else ""
    if value < 3600.0:
        return f"{prefix}{value:.1f}s"
    return f"{prefix}{value / 3600.0:.2f}h"


def compact_eta_method(value: Any, *, max_len: int = 34) -> str:
    text = str(value or "-")
    if text == "-":
        return text
    replacements = {
        "elapsed_plan_fraction_sanity": "sanity",
        "event_history_inter_item_gap": "gap",
        "event_history_item_key": "item",
        "event_history": "hist",
        "scan_block": "block",
    }
    parts = []
    for part in text.split("+"):
        part = part.strip()
        parts.append(replacements.get(part, part))
    out = "+".join(parts)
    if len(out) <= max_len:
        return out
    keep = max(8, max_len - 2)
    return out[:keep] + "…"


def pct_bar(percent: Optional[float], width: int = 50) -> str:
    try:
        p = max(0.0, min(100.0, float(percent)))
    except Exception:
        p = 0.0
    n = int(round(width * p / 100.0))
    return "[" + "#" * n + "-" * (width - n) + f"] {p:5.1f}%"


def _geom_of(item: Mapping[str, Any]) -> Mapping[str, Any]:
    geom = item.get("geometry") if isinstance(item, Mapping) else None
    return geom if isinstance(geom, Mapping) else {}


def _display_geom_context(geom: Mapping[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for key in (
        "target_name",
        "target",
        "reference",
        "offset",
        "mode",
        "frame",
        "unit",
    ):
        if key in geom:
            out[key] = geom[key]
    return out


def _flatten_plan_items_for_display(
    plan: Optional[Mapping[str, Any]],
) -> List[Dict[str, Any]]:
    """Flatten scan-block children for observer-facing progress summaries.

    This mirrors the browser Plan View logic.  Parent plan items are kept so
    point/OFF/HOT items remain visible, while scan_block lines are expanded into
    per-line pseudo-items for OTF line progress.
    """
    raw_items = plan.get("items") if isinstance(plan, Mapping) else None
    if not isinstance(raw_items, list):
        return []
    out: List[Dict[str, Any]] = []
    for raw in raw_items:
        if not isinstance(raw, Mapping):
            continue
        item = dict(raw)
        out.append(item)
        geom = _geom_of(item)
        lines = geom.get("lines")
        if geom.get("kind") in {"scan_block", "scan_block_line"} and isinstance(
            lines, list
        ):
            for line in lines:
                if not isinstance(line, Mapping):
                    continue
                child = dict(item)
                merged_geom = dict(_display_geom_context(geom))
                merged_geom.update(dict(line))
                merged_geom.setdefault("kind", "scan_block_line")
                if "frame" not in merged_geom and geom.get("frame") is not None:
                    merged_geom["frame"] = geom.get("frame")
                if "unit" not in merged_geom and geom.get("unit") is not None:
                    merged_geom["unit"] = geom.get("unit")
                child["geometry"] = merged_geom
                child["_parent_item_uid"] = item.get("item_uid")
                child["item_uid"] = (
                    f"{item.get('item_uid') or 'scan_block'}:line:{line.get('line_index0', len(out))}"
                )
                child.setdefault("index0", item.get("index0"))
                out.append(child)
    return out


def _display_item_mode(item: Mapping[str, Any]) -> str:
    geom = _geom_of(item)
    return str(item.get("mode") or geom.get("mode") or "").upper()


def _int_or_none(value: Any) -> Optional[int]:
    try:
        if value is None:
            return None
        out = int(value)
    except Exception:
        return None
    return out


def _live_scan_line_state(snapshot: Mapping[str, Any]) -> Dict[str, Any]:
    """Return authoritative live scan-line state for display decisions.

    The observation-progress snapshot and antenna section status answer
    different questions.  ``geometry.current_line_index0`` from the former can
    advance while the telescope is still in OFF, standby, or accelerate.  Plan
    View must therefore use an antenna line as ``current`` only when the new
    AntennaSectionStatus says that the current-time section is an actual science
    line.
    """
    activity = (
        snapshot.get("activity")
        if isinstance(snapshot.get("activity"), Mapping)
        else {}
    )
    geometry = (
        snapshot.get("geometry")
        if isinstance(snapshot.get("geometry"), Mapping)
        else {}
    )

    basis = str(activity.get("control_status_basis") or "").lower()
    active = bool(activity.get("control_section_active", False))
    fresh = activity.get("control_section_fresh", True) is not False
    authoritative = (
        active
        and fresh
        and basis not in {"", "idle", "future-buffered", "no-current-section"}
    )

    section_line = _int_or_none(activity.get("control_section_line_index"))
    if section_line is None and authoritative:
        section_line = _int_or_none(geometry.get("current_line_index0"))

    progress_line = _int_or_none(geometry.get("progress_line_index0"))
    if progress_line is None and not authoritative:
        progress_line = _int_or_none(geometry.get("current_line_index0"))

    kind = str(
        activity.get("control_section_kind") or activity.get("motion_stage") or ""
    ).lower()
    science_line = bool(activity.get("control_section_science_line", False))
    line_active = science_line or kind in {"line", "scanning"}

    return {
        "authoritative": authoritative,
        "basis": basis,
        "kind": kind,
        "has_line": section_line is not None and section_line >= 0,
        "line_index": section_line,
        "progress_line_index": progress_line,
        "line_active": line_active,
    }


def _display_status_for_item(
    item: Mapping[str, Any],
    snapshot: Mapping[str, Any],
    events: Iterable[Mapping[str, Any]],
) -> str:
    plan = snapshot.get("plan") if isinstance(snapshot.get("plan"), Mapping) else {}
    lifecycle = (
        snapshot.get("lifecycle")
        if isinstance(snapshot.get("lifecycle"), Mapping)
        else {}
    )
    geometry = (
        snapshot.get("geometry")
        if isinstance(snapshot.get("geometry"), Mapping)
        else {}
    )
    cur = plan.get("item_uid")
    uid = item.get("item_uid")
    parent = item.get("_parent_item_uid")
    current_range = _index_range_from_mapping(plan)
    final_state = str(lifecycle.get("state") or "").lower() in FINAL_LIFECYCLE_STATES

    event_list = list(events or [])
    for event in event_list:
        if event.get("event") == "plan_item_finished" and event.get("item_uid") in {
            uid,
            parent,
        }:
            return "done"
    item_range = _index_range_from_mapping(item)
    for event in event_list:
        if event.get("event") != "plan_item_finished":
            continue
        event_range = _index_range_from_mapping(event)
        if (
            item_range is not None
            and event_range is not None
            and _ranges_overlap(item_range, event_range)
        ):
            return "done"

    try:
        live_line = int(geometry.get("current_line_index0"))
        item_line = int(_geom_of(item).get("line_index0", item.get("line_index0")))
        has_line = True
    except Exception:
        live_line = item_line = -1
        has_line = False
    if not final_state and cur and parent == cur and has_line:
        live_state = _live_scan_line_state(snapshot)
        if live_state.get("authoritative"):
            if live_state.get("has_line"):
                live_line = int(live_state["line_index"])
                if item_line < live_line:
                    return "done"
                if item_line == live_line:
                    return "current"
                return "pending"
            progress_line = live_state.get("progress_line_index")
            if isinstance(progress_line, int):
                if item_line < progress_line:
                    return "done"
                return "pending"
            # A live section exists but it is not a scan-line section.  Do not
            # fall back to marking every child of the active scan block as
            # current; that is the unstable Plan View behaviour seen on sky.
            return "pending"
        if item_line < live_line:
            return "done"
        if item_line == live_line:
            return "current"
        return "pending"

    overlaps_current = bool(
        current_range and item_range and _ranges_overlap(current_range, item_range)
    )
    if not final_state and (
        (cur and (uid == cur or parent == cur)) or overlaps_current
    ):
        return "current"
    return "pending"


def summarize_display_plan(
    snapshot: Optional[Mapping[str, Any]],
    full_plan: Optional[Mapping[str, Any]],
    events: Iterable[Mapping[str, Any]],
) -> Dict[str, Any]:
    """Build an observer-facing progress summary.

    Display should answer an observer's question first:
    "what observing unit am I in, and how many useful units remain?".
    Internal NECST item indices are retained as schedule_step, but they are not
    the primary progress unit for OTF/Grid/PSW/Skydip.
    """
    snap = snapshot if isinstance(snapshot, Mapping) else {}
    obs = (
        snap.get("observation") if isinstance(snap.get("observation"), Mapping) else {}
    )
    current_plan = snap.get("plan") if isinstance(snap.get("plan"), Mapping) else {}
    geom = snap.get("geometry") if isinstance(snap.get("geometry"), Mapping) else {}
    obs_type = str(obs.get("type") or "").lower()

    rows: List[Dict[str, Any]] = []
    for item in _flatten_plan_items_for_display(full_plan):
        g = _geom_of(item)
        kind = str(g.get("kind") or "")
        has_line = (
            kind in {"scan_line", "scan_block_line"}
            and g.get("start") is not None
            and g.get("stop") is not None
        )
        has_point = kind in {"point", "grid_point"} and (
            g.get("target") is not None
            or g.get("reference") is not None
            or g.get("offset") is not None
        )
        has_skydip = kind == "skydip_elevation" or (
            "sky" in obs_type
            and (
                g.get("target") is not None
                or g.get("el_deg") is not None
                or g.get("elevation_deg") is not None
            )
        )
        if not (has_line or has_point or has_skydip):
            continue
        mode = _display_item_mode(item) or ("ON" if has_line else "POINT")
        rows.append(
            {
                "item": item,
                "kind": kind,
                "has_line": has_line,
                "has_point": has_point,
                "has_skydip": has_skydip,
                "mode": mode,
                "status": _display_status_for_item(item, snap, events),
            }
        )

    line_rows = [row for row in rows if row["has_line"] and (row["mode"] in {"", "ON"})]
    if not line_rows:
        line_rows = [row for row in rows if row["has_line"]]
    point_rows = [row for row in rows if row["has_point"]]
    on_point_rows = [
        row for row in point_rows if row["mode"] == "ON" or row["kind"] == "grid_point"
    ]
    skydip_rows = [row for row in rows if row["has_skydip"]]

    def count_status(
        items: List[Dict[str, Any]],
    ) -> tuple[int, int, int, int, Optional[int]]:
        done = sum(1 for row in items if row["status"] == "done")
        cur = sum(1 for row in items if row["status"] == "current")
        rem = sum(1 for row in items if row["status"] == "pending")
        cur_pos: Optional[int] = None
        for idx, row in enumerate(items):
            if row["status"] == "current":
                cur_pos = idx + 1
                break
        return done, cur, rem, len(items), cur_pos

    schedule_step = "-"
    index0 = current_plan.get("index0")
    total = current_plan.get("total")
    index0_end = current_plan.get("index0_end")
    if isinstance(index0, int) and isinstance(total, int) and total > 0:
        if isinstance(index0_end, int) and index0_end >= index0:
            schedule_step = f"{index0 + 1}-{index0_end + 1}/{total}"
        else:
            schedule_step = f"{index0 + 1}/{total}"

    display_kind = "schedule"
    basis = "schedule item"
    progress_label = f"step {schedule_step}"
    current_unit_label = compact_value(current_plan.get("mode") or "-")
    completed_units: Any = "-"
    remaining_units: Any = "-"
    total_units: Any = "-"
    has_otf_lines = False
    current_line_label = "-"
    current_line_number: Optional[int] = None
    completed_lines = active_lines = remaining_lines = 0

    if line_rows:
        done, cur, rem, total_n, cur_pos = count_status(line_rows)
        display_kind = "OTF"
        basis = "ON scan line"
        has_otf_lines = True
        current_line_number = cur_pos
        current_line_label = f"{cur_pos if cur_pos is not None else '-'}/{total_n}"
        progress_label = f"OTF line {current_line_label}"
        current_unit_label = "scan line"
        completed_units, remaining_units, total_units = done, rem, total_n
        completed_lines, active_lines, remaining_lines = done, cur, rem
    elif "sky" in obs_type or skydip_rows:
        done, cur, rem, total_n, cur_pos = count_status(skydip_rows or rows)
        display_kind = "Skydip"
        basis = "elevation step"
        fallback_pos = index0 + 1 if isinstance(index0, int) else None
        step_pos = cur_pos if cur_pos is not None else fallback_pos
        progress_label = f"Skydip step {step_pos if step_pos is not None else '-'}/{total_n if total_n else '-'}"
        current_unit_label = "elevation"
        completed_units, remaining_units, total_units = done, rem, total_n
    elif "grid" in obs_type:
        basis_rows = on_point_rows or point_rows
        done, cur, rem, total_n, cur_pos = count_status(basis_rows)
        display_kind = "Grid"
        basis = "ON grid point"
        progress_label = f"Grid ON {cur_pos if cur_pos is not None else max(0, done)}/{total_n if total_n else '-'}"
        current_unit_label = compact_value(current_plan.get("mode") or "-")
        completed_units, remaining_units, total_units = done, rem, total_n
    elif "psw" in obs_type:
        basis_rows = on_point_rows or point_rows
        done, cur, rem, total_n, cur_pos = count_status(basis_rows)
        display_kind = "PSW"
        basis = "ON target visit"
        progress_label = f"PSW ON {cur_pos if cur_pos is not None else max(0, done)}/{total_n if total_n else '-'}"
        current_unit_label = compact_value(current_plan.get("mode") or "-")
        completed_units, remaining_units, total_units = done, rem, total_n
    elif point_rows:
        done, cur, rem, total_n, cur_pos = count_status(point_rows)
        display_kind = "Point"
        basis = "pointing item"
        progress_label = f"point {cur_pos if cur_pos is not None else schedule_step}/{total_n if total_n else '-'}"
        current_unit_label = compact_value(current_plan.get("mode") or "-")
        completed_units, remaining_units, total_units = done, rem, total_n

    if obs_type == "allan":
        activity = (
            snap.get("activity") if isinstance(snap.get("activity"), Mapping) else {}
        )
        done_sec = _finite_float(activity.get("integration_elapsed_sec"))
        total_sec = _finite_float(activity.get("integ_time_sec"))
        display_kind = "Allan"
        basis = "schedule item"
        progress_label = f"Allan {schedule_step}"
        if done_sec is not None and total_sec is not None:
            progress_label += (
                f" {fmt_seconds_short(done_sec)}/{fmt_seconds_short(total_sec)}"
            )
        current_unit_label = compact_value(current_plan.get("mode") or "-")

    return {
        "display_kind": display_kind,
        "basis": basis,
        "progress_label": progress_label,
        "current_unit_label": current_unit_label,
        "completed_units": completed_units,
        "remaining_units": remaining_units,
        "total_units": total_units,
        "has_otf_lines": has_otf_lines,
        "current_line_label": current_line_label,
        "current_line_number": current_line_number,
        "total_lines": total_units if has_otf_lines else 0,
        "completed_lines": completed_lines,
        "active_lines": active_lines,
        "remaining_lines": remaining_lines,
        "schedule_step": schedule_step,
        "mode": current_plan.get("mode") or "-",
        "role": current_plan.get("role") or "-",
        "target": observer_target_name(obs, geom),
        "label": current_plan.get("label") or "-",
    }


def _index_range_from_mapping(payload: Mapping[str, Any]) -> Optional[tuple[int, int]]:
    try:
        start = int(payload.get("index0"))
    except Exception:
        return None
    try:
        end = (
            int(payload.get("index0_end"))
            if payload.get("index0_end") is not None
            else start
        )
    except Exception:
        end = start
    if end < start:
        start, end = end, start
    return start, end


def _ranges_overlap(a: tuple[int, int], b: tuple[int, int]) -> bool:
    return a[0] <= b[1] and b[0] <= a[1]


def _snapshot_plan_finished_by_events(
    plan: Mapping[str, Any], events: Iterable[Mapping[str, Any]]
) -> bool:
    """Return True when the current snapshot plan item is already finished.

    observation_progress.json deliberately keeps the last item until the next
    item starts.  Display code must therefore treat plan_item_finished events as
    stronger than the current snapshot during short inter-item gaps.
    """
    uid = plan.get("item_uid")
    uid_text = str(uid) if uid not in (None, "") else None
    plan_range = _index_range_from_mapping(plan)
    for event in events:
        if event.get("event") != "plan_item_finished":
            continue
        ev_uid = event.get("item_uid")
        if (
            uid_text is not None
            and ev_uid not in (None, "")
            and str(ev_uid) == uid_text
        ):
            return True
        ev_range = _index_range_from_mapping(event)
        if (
            plan_range is not None
            and ev_range is not None
            and _ranges_overlap(plan_range, ev_range)
        ):
            return True
    return False


def progress_display_status(
    lifecycle: Mapping[str, Any],
    plan: Mapping[str, Any],
    events: Iterable[Mapping[str, Any]],
) -> str:
    state = str(lifecycle.get("state") or "unknown").lower()
    if state in FINAL_LIFECYCLE_STATES:
        return state
    if _snapshot_plan_finished_by_events(plan, events):
        return "done/between-items"
    return state


def compact_value(value: Any) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.3f}"
    if isinstance(value, list):
        return "(" + ", ".join(compact_value(v) for v in value) + ")"
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return str(value)


def compact_record_name(value: Any, *, max_len: int = 24) -> str:
    text = str(value or "-")
    for prefix in ("necst_otf_", "necst_rsky_", "necst_skydip_", "necst_allan_", "necst_"):
        if text.startswith(prefix) and len(text) > max_len:
            text = text[len(prefix) :]
            break
    if len(text) <= max_len:
        return text
    keep = max(4, (max_len - 1) // 2)
    tail = max(4, max_len - keep - 1)
    return f"{text[:keep]}…{text[-tail:]}"


def _coord_pair(value: Any) -> Optional[tuple[float, float]]:
    if isinstance(value, (list, tuple)) and len(value) >= 2:
        try:
            return float(value[0]), float(value[1])
        except Exception:
            return None
    return None


def _coord_frame(value: Any, default: str = "") -> str:
    if (
        isinstance(value, (list, tuple))
        and len(value) >= 3
        and value[2] not in (None, "")
    ):
        return str(value[2])
    return default


def _geom_offset_actual_arcsec(
    geom: Mapping[str, Any],
) -> Optional[tuple[float, float, str]]:
    value = geom.get("offset")
    pair = _coord_pair(value)
    if pair is None:
        return None
    unit = str(geom.get("offset_unit") or geom.get("unit") or "deg").lower()
    scale = 1.0 if "arcsec" in unit else 3600.0
    x, y = pair[0] * scale, pair[1] * scale
    frame = str(
        geom.get("offset_frame") or _coord_frame(value, str(geom.get("frame") or ""))
    )
    if bool(geom.get("cos_correction")):
        lat = None
        for key in ("reference", "target"):
            ref = geom.get(key)
            rpair = _coord_pair(ref)
            if rpair is not None:
                lat = rpair[1]
                break
        if lat is not None:
            x *= math.cos(math.radians(lat))
    return x, y, frame


def offset_arcsec_text(value: Any) -> str:
    pair = _coord_pair(value)
    if pair is None:
        return "-"
    frame = _coord_frame(value)
    suffix = f" {frame}" if frame else ""
    return f"({pair[0]*3600:.1f}, {pair[1]*3600:.1f}) arcsec{suffix}"


def geometry_offset_arcsec_text(geom: Mapping[str, Any]) -> str:
    actual = _geom_offset_actual_arcsec(geom)
    if actual is None:
        return offset_arcsec_text(geom.get("offset"))
    x, y, frame = actual
    suffix = f" {frame}" if frame else ""
    return f"({x:.1f}, {y:.1f}) arcsec{suffix}"


def az_unwrap_compact_text(antenna: Mapping[str, Any]) -> str:
    if not antenna or not antenna.get("az_unwrap_enabled"):
        return ""
    branch = antenna.get("az_unwrap_branch")
    raw = _finite_float(antenna.get("az_unwrap_raw_az_deg"))
    state = compact_value(antenna.get("az_unwrap_state"))
    if branch is None:
        return "unwrap ?"
    try:
        b = int(branch)
    except Exception:
        return f"unwrap {compact_value(branch)}"
    if b == 0:
        return "unwrap 0" if state in {"-", "ok"} else f"unwrap 0 {state}"
    raw_text = "" if raw is None else f" raw={raw:.3f}deg"
    state_text = "" if state in {"-", "ok"} else f" {state}"
    return f"unwrap {b:+d}{raw_text}{state_text}"


def azel_text(lon: Any, lat: Any, frame: Any = "altaz") -> str:
    try:
        x = float(lon)
        y = float(lat)
    except Exception:
        return "-"
    f = str(frame or "").lower()
    if f in {"altaz", "azel", "alt-az"}:
        return f"Az={x:.4f} El={y:.4f} deg"
    return f"lon={x:.4f} lat={y:.4f} {frame or ''}".strip()


def observer_target_name(obs: Mapping[str, Any], geom: Mapping[str, Any]) -> str:
    """Return the best user-facing target name available for progress display."""

    def usable(value: Any) -> Optional[str]:
        text = compact_value(value)
        if text in {"-", "None", "none", "unknown", "null"}:
            return None
        return text

    for value in (geom.get("target_name"), obs.get("target")):
        text = usable(value)
        if text:
            return text

    record = usable(obs.get("record_name"))
    if record:
        tokens = re.split(r"[_\-]+", record)
        skip = {
            "necst",
            "otf",
            "grid",
            "psw",
            "sky",
            "skydip",
            "rsky",
            "hot",
            "off",
            "on",
        }
        filtered = []
        for tok in tokens:
            low = tok.lower()
            if not tok or low in skip:
                continue
            if re.fullmatch(r"20\d{6}", tok) or re.fullmatch(r"\d{4,6}", tok):
                continue
            filtered.append(tok)
        if filtered:
            return "_".join(filtered[-3:])

    obsfile = usable(obs.get("obs_file"))
    if obsfile:
        stem = Path(obsfile).stem
        tokens = [t for t in re.split(r"[_\-]+", stem) if t]
        skip = {"otf", "grid", "psw", "sky", "skydip", "rsky", "obs"}
        filtered = [t for t in tokens if t.lower() not in skip]
        if filtered:
            return "_".join(filtered)
    return "-"


def render(
    snapshot: Optional[Dict[str, Any]],
    events: Iterable[Dict[str, Any]],
    *,
    compact: bool = False,
    full_plan: Optional[Mapping[str, Any]] = None,
) -> str:
    if snapshot is None:
        return "No active NECST observation progress found."
    if "_error" in snapshot:
        return snapshot["_error"]

    obs = snapshot.get("observation") or {}
    lifecycle = snapshot.get("lifecycle") or {}
    plan = snapshot.get("plan") or {}
    activity = snapshot.get("activity") or {}
    geom = snapshot.get("geometry") or {}
    antenna = snapshot.get("antenna") or {}
    data = snapshot.get("data") or {}
    timing = snapshot.get("time") or {}
    event_list = list(events)
    display_summary = summarize_display_plan(snapshot, full_plan, event_list)

    display_status = progress_display_status(lifecycle, plan, event_list)
    state = compact_value(lifecycle.get("state")).upper()
    status_label = compact_value(display_status)
    obs_type = compact_value(obs.get("type"))
    record = compact_record_name(obs.get("record_name"))
    phase = compact_value(activity.get("phase") or plan.get("mode"))
    drive = compact_value(activity.get("drive_kind") or plan.get("drive_kind"))
    motion = compact_value(activity.get("motion_stage"))
    data_state = compact_value(activity.get("data_state"))

    index0 = plan.get("index0")
    index0_end = plan.get("index0_end")
    total = plan.get("total")
    index_label = "-"
    percent = plan.get("percent")
    if isinstance(index0, int) and isinstance(total, int) and total > 0:
        if isinstance(index0_end, int) and index0_end >= index0:
            index_label = f"{index0 + 1}-{index0_end + 1}/{total}"
            # A merged scan_block covers a range of plan items.  During the block
            # this represents the scheduled range, not per-line completion; the
            # line-level status is shown separately when available.
            percent = 100.0 * (index0_end + 1) / total
        else:
            index_label = f"{index0 + 1}/{total}"
            # Observations with known duration provide the percentage of time.
            if percent is None:
                percent = 100.0 * (index0 + 1) / total
    elif total:
        index_label = f"-/{total}"

    if compact:
        state_prefix = (
            state
            if status_label.lower() == str(lifecycle.get("state") or "").lower()
            else f"{state} status={status_label}"
        )
        eta_method = compact_eta_method(timing.get("remaining_method"), max_len=22)
        method_part = "" if eta_method == "-" else f" eta={eta_method}"
        progress_label = str(
            display_summary.get("progress_label") or f"step {index_label}"
        )
        if progress_label.startswith("OTF line "):
            progress_part = "line=" + progress_label.split("OTF line ", 1)[1]
        elif progress_label.startswith("Grid ON "):
            progress_part = "grid_on=" + progress_label.split("Grid ON ", 1)[1]
        elif progress_label.startswith("PSW ON "):
            progress_part = "psw_on=" + progress_label.split("PSW ON ", 1)[1]
        elif progress_label.startswith("Skydip step "):
            progress_part = "skydip=" + progress_label.split("Skydip step ", 1)[1]
        else:
            progress_part = progress_label.replace(" ", "=")
        counts_part = (
            f"done={display_summary.get('completed_units', '-')} "
            f"remain={display_summary.get('remaining_units', '-')} "
            f"basis={display_summary.get('basis', '-')}"
        )
        target = observer_target_name(obs, geom)
        target_part = "" if target == "-" else f" target={target}"
        return (
            f"{state_prefix} {obs_type} {progress_part} {phase} "
            f"elapsed={fmt_seconds_short(timing.get('elapsed_sec'))} "
            f"remain={fmt_seconds_short(timing.get('estimated_remaining_sec'), approx=True)} "
            f"conf={compact_value(timing.get('remaining_confidence'))}\n"
            f"drive={drive}:{motion} data={data_state}{target_part} "
            f"metadata={compact_value(data.get('expected_metadata_position'))} "
            f"id={compact_value(data.get('expected_metadata_id'))} {counts_part}{method_part}".rstrip()
        )

    lines = []

    def frame_line(content: str = "") -> str:
        return f"│ {str(content)[:58]:<58}│"

    lines.append("┌──────────────── NECST Observation Progress ────────────────┐")
    status_suffix = (
        ""
        if status_label.lower() == str(lifecycle.get("state") or "").lower()
        else f" status={status_label}"
    )
    lines.append(frame_line(f"state={(state + status_suffix)[:21]}  type={obs_type}"))
    lines.append(frame_line(f"record={record}"))
    obsfile = compact_value(obs.get("obs_file"))
    lines.append(frame_line(f"obsfile={obsfile}"))
    lines.append(
        frame_line(
            f"elapsed={fmt_seconds_short(timing.get('elapsed_sec'))} "
            f"remain={fmt_seconds_short(timing.get('estimated_remaining_sec'), approx=True)} "
            f"conf={compact_value(timing.get('remaining_confidence'))}"
        )
    )
    method = compact_eta_method(timing.get("remaining_method"), max_len=34)
    confidence = compact_value(timing.get("remaining_confidence"))
    if method != "-" or confidence != "-":
        lines.append(frame_line(f"eta_source={method} confidence={confidence}"))
    lines.append("├──────────────────── PLAN ──────────────────────────────────┤")
    label = compact_value(plan.get("label"))
    role = compact_value(plan.get("role"))
    obs_id = compact_value(plan.get("obs_id"))
    lines.append(
        frame_line(
            f"{display_summary.get('progress_label', 'step ' + index_label)}  "
            f"done={display_summary.get('completed_units', '-')}  "
            f"remaining={display_summary.get('remaining_units', '-')}"
        )
    )
    lines.append(
        frame_line(
            f"basis={display_summary.get('basis', 'schedule item')}  "
            f"current={display_summary.get('current_unit_label', phase)}  "
            f"schedule step={display_summary['schedule_step']}"
        )
    )
    lines.append(frame_line(f"phase={phase}  id={obs_id}  role(plan)={role}"))
    if label != "-":
        lines.append(frame_line(f"label={label}"))
    lines.append(f"│ {pct_bar(percent):<58}│")
    lines.append("├──────────────────── CURRENT ACTIVITY ──────────────────────┤")
    line_info = ""
    current_line = geom.get("current_line_index0")
    line_total = geom.get("line_total") or plan.get("line_total")
    if current_line is not None and line_total is not None:
        try:
            line_info = f" line={int(current_line) + 1}/{int(line_total)}"
        except Exception:
            line_info = (
                f" line={compact_value(current_line)}/{compact_value(line_total)}"
            )
    elif current_line is not None:
        line_info = f" line={compact_value(current_line)}"
    elif line_total is not None:
        line_info = f" line_total={line_total}"
    lines.append(frame_line(f"drive={drive} mot={motion} data={data_state}{line_info}"))
    if activity.get("control_section_fraction") is not None:
        frac = _finite_float(activity.get("control_section_fraction"))
        source = compact_value(activity.get("control_status_basis"))
        if frac is not None:
            lines.append(
                frame_line(
                    f"section: command_fraction={100.0*frac:.1f}% basis={source}"
                )
            )
    loc = activity.get("location_context")
    if loc:
        lines.append(frame_line(f"location_context={compact_value(loc)}"))
    lines.append("├──────────────────── COORDINATE ────────────────────────────┤")
    gkind = compact_value(geom.get("kind"))
    frame = compact_value(geom.get("frame"))
    if geom.get("start") is not None or geom.get("stop") is not None:
        lines.append(
            frame_line(
                f"plan : kind={gkind} frame={frame} start={compact_value(geom.get('start'))}"
            )
        )
        lines.append(frame_line(f"       stop={compact_value(geom.get('stop'))}"))
    elif geom.get("target") is not None:
        lines.append(
            frame_line(
                f"plan : kind={gkind} frame={frame} target={compact_value(geom.get('target'))}"
            )
        )
    elif geom:
        line_text = ""
        if (
            geom.get("current_line_index0") is not None
            or geom.get("line_total") is not None
        ):
            try:
                line_text = f" line={int(geom.get('current_line_index0')) + 1}/{int(geom.get('line_total'))}"
            except Exception:
                line_text = f" line={compact_value(geom.get('current_line_index0'))}/{compact_value(geom.get('line_total'))}"
        target_name = compact_value(geom.get("target_name"))
        extra = "" if target_name == "-" else f" target={target_name}"
        lines.append(frame_line(f"plan : kind={gkind} frame={frame}{line_text}{extra}"))
    else:
        lines.append("│ plan : -                                                     │")
    if geom.get("offset") is not None:
        label = "map offset(actual)" if geom.get("cos_correction") else "map offset"
        lines.append(frame_line(f"{label}={geometry_offset_arcsec_text(geom)}"))
    if geom.get("cos_correction") is not None:
        lines.append(
            frame_line(f"cos_correction={compact_value(geom.get('cos_correction'))}")
        )
    if antenna:
        cmd_lon = antenna.get("command_lon_deg")
        cmd_lat = antenna.get("command_lat_deg")
        enc_lon = antenna.get("encoder_lon_deg")
        enc_lat = antenna.get("encoder_lat_deg")
        if antenna.get("command_valid") is True and (cmd_lon is not None or cmd_lat is not None):
            lines.append(
                frame_line(
                    f"cmd  : {azel_text(cmd_lon, cmd_lat, antenna.get('command_frame'))}"
                )
            )
        if enc_lon is not None or enc_lat is not None:
            lines.append(
                frame_line(
                    f"enc  : {azel_text(enc_lon, enc_lat, antenna.get('encoder_frame'))}"
                )
            )
        unwrap_text = az_unwrap_compact_text(antenna)
        if unwrap_text:
            lines.append(frame_line(f"az   : {unwrap_text}"))
        if antenna.get("tracking_status_available"):
            terr = _finite_float(antenna.get("tracking_error_deg"))
            age = _finite_float(antenna.get("tracking_status_age_sec"))
            ok_text = "OK" if antenna.get("tracking_ok") else "not OK"
            terr_text = "-" if terr is None else f"{terr * 3600.0:.1f} arcsec"
            age_text = "-" if age is None else f"age={age:.1f}s"
            basis = compact_value(antenna.get("pointing_basis"))
            lines.append(frame_line(f"trk  : {ok_text} error={terr_text} {age_text}"))
            if basis != "-":
                lines.append(frame_line(f"basis: {basis}"))
            cmd_age = _finite_float(antenna.get("command_age_sec"))
            enc_age = _finite_float(antenna.get("encoder_age_sec"))
            if cmd_age is not None or enc_age is not None:
                lines.append(
                    frame_line(
                        f"age  : cmd={fmt_seconds_short(cmd_age)} enc={fmt_seconds_short(enc_age)} "
                        f"stale={bool(antenna.get('command_stale'))}/{bool(antenna.get('encoder_stale'))}"
                    )
                )
        else:
            lines.append(frame_line("trk  : status unavailable"))
        if not (cmd_lon is not None or enc_lon is not None):
            lines.append(frame_line(f"ant  : {compact_value(antenna)}"))
    lines.append("├──────────────────── DATA ──────────────────────────────────┤")
    lines.append(
        frame_line(
            f"expected: {compact_value(data.get('expected_metadata_position'))} "
            f"id={compact_value(data.get('expected_metadata_id'))} "
            f"line={compact_value(data.get('expected_metadata_line_index'))}"
        )
    )
    queue = (
        snapshot.get("antenna_command_queue")
        if isinstance(snapshot.get("antenna_command_queue"), dict)
        else {}
    )
    if queue:
        q_state = "active" if queue.get("active") else "inactive"
        q_len = compact_value(queue.get("queue_length"))
        head = fmt_seconds_short(queue.get("head_lead_sec"))
        tail = fmt_seconds_short(queue.get("tail_lead_sec"))
        gap = fmt_seconds_short(queue.get("publish_gap_sec"))
        lines.append(
            frame_line(
                f"queue: {q_state} len={q_len} head/tail={head}/{tail} gap={gap}"
            )
        )
        if queue.get("guard_latched") or queue.get("reason"):
            lines.append(
                frame_line(
                    f"queue reason={compact_value(queue.get('reason'))} "
                    f"guard={compact_value(queue.get('guard_latched'))}"
                )
            )
    spec = (
        snapshot.get("spectrometer")
        if isinstance(snapshot.get("spectrometer"), dict)
        else {}
    )
    if spec:
        acq = "acq" if spec.get("acquiring") else "no-acq"
        rec = "rec" if spec.get("recorder_active") else "no-rec"
        save = "save" if spec.get("saving_enabled") else "no-save"
        age = compact_value(spec.get("last_dump_age_sec"))
        lines.append(
            frame_line(
                f"spectrometer: {acq}/{rec}/{save} dump_age={age} "
                f"streams={compact_value(spec.get('n_streams'))} boards={compact_value(spec.get('n_boards'))}"
            )
        )
    if data.get("latest_spectrum_position") is not None:
        lines.append(
            frame_line(
                f"latest  : {compact_value(data.get('latest_spectrum_position'))} "
                f"id={compact_value(data.get('latest_spectrum_id'))} "
                f"age={compact_value(data.get('latest_spectrum_age_sec'))}"
            )
        )
    lines.append("├──────────────────── RECENT EVENTS ─────────────────────────┤")
    event_lines = event_list[-8:] or snapshot.get("recent_events", [])[-8:]
    if not event_lines:
        lines.append(frame_line("-"))
    for event in event_lines[-8:]:
        ts = event.get("time_unix")
        try:
            t = time.strftime("%H:%M:%S", time.localtime(float(ts)))
        except Exception:
            t = "--:--:--"
        body = event.get("event", "event")
        if event.get("phase"):
            body += f" phase={event.get('phase')}"
        if event.get("id") is not None:
            body += f" id={event.get('id')}"
        if event.get("line_index") is not None:
            body += f" line={event.get('line_index')}"
        lines.append(frame_line(f"{t}  {body}"))
    lines.append("└─────────────────────────────────────────────────────────────┘")
    lines.append("Press Ctrl-C to quit.  Use --follow for scrolling event log.")
    return "\n".join(lines)


def cmd_once(args: argparse.Namespace) -> int:
    root = progress_root(args.root)
    live = LiveRosCache(enabled=not args.no_ros)
    try:
        live.spin_once(0.05)
        snapshot = apply_display_derivations(
            apply_dynamic_remaining(
                merge_live_telemetry(
                    read_json(current_snapshot_path(root)), live.snapshot()
                )
            )
        )
        if args.json:
            print(
                json.dumps(snapshot or {}, ensure_ascii=False, indent=2, sort_keys=True)
            )
            return 0
        events_path = latest_events_path(root, snapshot)
        events = read_recent_events(events_path, args.events)
        plan_path = latest_plan_path(root, snapshot)
        full_plan = read_json(plan_path) if plan_path else None
        print(render(snapshot, events, compact=args.compact, full_plan=full_plan))
        return 0
    finally:
        live.close()


def cmd_watch(args: argparse.Namespace) -> int:
    root = progress_root(args.root)
    live = LiveRosCache(enabled=not args.no_ros)
    try:
        while True:
            live.spin_once(0.0)
            snapshot = apply_display_derivations(
                apply_dynamic_remaining(
                    merge_live_telemetry(
                        read_json(current_snapshot_path(root)), live.snapshot()
                    )
                )
            )
            events_path = latest_events_path(root, snapshot)
            events = read_recent_events(events_path, args.events)
            plan_path = latest_plan_path(root, snapshot)
            full_plan = read_json(plan_path) if plan_path else None
            if args.no_clear:
                print(
                    render(snapshot, events, compact=args.compact, full_plan=full_plan)
                )
                print()
            else:
                sys.stdout.write("\x1b[H\x1b[2J")
                sys.stdout.write(
                    render(snapshot, events, compact=args.compact, full_plan=full_plan)
                )
                sys.stdout.write("\n")
                sys.stdout.flush()
            time.sleep(args.interval)
    except KeyboardInterrupt:
        return 0
    finally:
        live.close()


def cmd_follow(args: argparse.Namespace) -> int:
    root = progress_root(args.root)
    snapshot = read_json(current_snapshot_path(root))
    path = latest_events_path(root, snapshot)
    if path is None:
        print("No observation_events.jsonl found.", file=sys.stderr)
        return 1
    pos = 0
    try:
        if args.from_end:
            pos = path.stat().st_size
        while True:
            try:
                with path.open("r", encoding="utf-8") as fh:
                    fh.seek(pos)
                    while True:
                        line = fh.readline()
                        if not line:
                            pos = fh.tell()
                            break
                        pos = fh.tell()
                        if args.json:
                            print(line.rstrip())
                        else:
                            try:
                                ev = json.loads(line)
                            except Exception:
                                print(line.rstrip())
                                continue
                            ts = ev.get("time_unix")
                            try:
                                t = time.strftime("%H:%M:%S", time.localtime(float(ts)))
                            except Exception:
                                t = "--:--:--"
                            print(
                                f"{t} {ev.get('event', 'event')} "
                                + " ".join(
                                    f"{k}={v}"
                                    for k, v in ev.items()
                                    if k not in {"seq", "event", "time_unix"}
                                )
                            )
            except FileNotFoundError:
                pass
            sys.stdout.flush()
            time.sleep(args.interval)
    except KeyboardInterrupt:
        return 0


def _json_response(
    handler: BaseHTTPRequestHandler, payload: Any, status: int = 200
) -> None:
    body = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True).encode(
        "utf-8"
    )
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def _text_response(
    handler: BaseHTTPRequestHandler,
    body: str,
    *,
    content_type: str = "text/html; charset=utf-8",
    status: int = 200,
) -> None:
    data = body.encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", content_type)
    handler.send_header("Cache-Control", "no-store")
    handler.send_header("Content-Length", str(len(data)))
    handler.end_headers()
    handler.wfile.write(data)


def _int_query(
    query: Dict[str, List[str]],
    name: str,
    default: int,
    *,
    minimum: int = 0,
    maximum: int = 1000,
) -> int:
    try:
        value = int(query.get(name, [default])[0])
    except Exception:
        value = default
    return max(minimum, min(maximum, value))


def build_state(
    root: Path,
    *,
    events_limit: int = 12,
    live: Optional[LiveRosCache] = None,
    time_sync: Optional[TimeSyncPoller] = None,
) -> Dict[str, Any]:
    """Build the progress.py API state from the shared read-only status model."""
    if live is not None:
        live.spin_once(0.0)
    time_sync_snapshot = (time_sync.snapshot() if time_sync is not None else None) or {}
    state = status_model.build_progress_status_state(
        root,
        events_limit=events_limit,
        live_payload=live.snapshot() if live is not None else None,
        time_sync_payload=time_sync_snapshot,
    )
    server_time_unix = state["server_time_unix"]
    snapshot = apply_display_derivations(
        apply_dynamic_remaining(
            state["snapshot"] if isinstance(state.get("snapshot"), dict) else None
        ),
        server_time_unix=server_time_unix,
    )
    all_events = state.get("status_events") or []
    plan = state.get("plan") or {}
    state.update(
        {
            "ok": isinstance(snapshot, dict)
            and bool(snapshot)
            and not snapshot.get("_error"),
            "snapshot": snapshot or {},
            "rendered": render(
                snapshot if isinstance(snapshot, dict) else None,
                all_events,
                compact=True,
                full_plan=plan if isinstance(plan, dict) else None,
            ),
            "time_sync": time_sync_snapshot,
            "site": progress_site_summary(),
            "operator_status": status_model.build_operator_status(
                snapshot if isinstance(snapshot, dict) else None,
                plan=plan if isinstance(plan, dict) else None,
                events=state.get("events") or [],
                paths=state.get("paths") or {},
                server_time_unix=server_time_unix,
            ),
        }
    )
    return state


_HTML_TEMPLATE = """<!doctype html>
<html lang="en" class="wa-dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>NECST Observation Progress</title>
<link rel="stylesheet" href="/static/vendor/webawesome-3.16.0/styles/webawesome.css">
<link rel="stylesheet" href="/static/necst-theme.css">
<script type="module" src="/static/vendor/webawesome-3.16.0/webawesome.loader.js" data-webawesome="/static/vendor/webawesome-3.16.0"></script>
<style>
:root {
  color-scheme: dark;
  --ok: var(--necst-success-text); --warn: var(--necst-warning-text); --err: var(--necst-danger-text);
  --bg: var(--necst-page); --fg: var(--necst-text); --panel: var(--necst-surface); --muted: var(--necst-text-quiet);
  --border: var(--necst-border); --plot-text: var(--necst-text);
  --c-done: #5fd48a; --c-cur: #f5b83d; --c-pend: #6b7380; --c-enc: #6db3ff;
  --grid-row-h: 4px; --grid-gap: 16px;
}
body { margin: 0; padding: 0; line-height: 1.35; font-size: var(--necst-fs-body); -webkit-text-size-adjust: 100%; text-size-adjust: 100%; }
a { color: var(--necst-brand-text); text-decoration: none; }
a:hover { text-decoration: underline; }
wa-badge { font-size: var(--necst-fs-label); font-weight: 600; }
wa-badge[variant="success"] { background-color: var(--necst-success-quiet); color: var(--necst-success-text); border-color: transparent; }
wa-badge[variant="brand"] { background-color: var(--necst-brand-quiet); color: var(--necst-brand-text); border-color: transparent; }
wa-badge[variant="warning"] { background-color: var(--necst-warning-quiet); color: var(--necst-warning-text); border-color: transparent; }
wa-badge[variant="danger"] { background-color: var(--necst-danger-quiet); color: var(--necst-danger-text); border-color: transparent; }
wa-badge[variant="neutral"] { background-color: var(--necst-surface-2); color: var(--necst-text-quiet); border-color: transparent; }
wa-badge[hidden] { display: none; }
wa-button { font-size: var(--necst-fs-body); }
wa-button::part(base) { font-size: var(--necst-fs-body); }

/* app bar (shared .necst-appbar styles live in necst-theme.css) */
.clocks { gap: 12px; }
.clock { display: inline-flex; align-items: baseline; gap: 6px; color: var(--necst-text-quiet); font-size: var(--necst-fs-label); font-weight: 600; letter-spacing: .04em; }
.clock b { color: var(--necst-text); font-size: 17px; letter-spacing: 0; font-variant-numeric: tabular-nums; }
.timesrc { font-size: var(--necst-fs-label); color: var(--necst-text-quiet); font-weight: 600; letter-spacing: .02em; }
.timesrc.ok { color: var(--necst-text-quiet); }
.timesrc.critical { color: var(--necst-danger-text); }
.timesrc.warning { color: var(--necst-warning-text); }

main { padding: 16px 24px 24px; display: flex; flex-direction: column; gap: 16px; }

/* alerts */
wa-callout#alerts { padding: 10px 16px; font-size: var(--necst-fs-body); border-radius: 10px; }
wa-callout#alerts[variant="success"] { background-color: var(--necst-success-quiet); border-color: #1d5a3a; }
wa-callout#alerts[variant="danger"] { background-color: var(--necst-danger-quiet); border-color: var(--necst-danger-border); }
wa-callout#alerts[variant="warning"] { background-color: var(--necst-warning-quiet); border-color: var(--necst-warning-border); }
.alert-row { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
.alert-dot { width: 10px; height: 10px; border-radius: 50%; flex: 0 0 auto; background: var(--necst-success-text); }
wa-callout[variant="danger"] .alert-dot { background: var(--necst-danger-text); }
wa-callout[variant="warning"] .alert-dot { background: var(--necst-warning-text); }
.alert-title { font-size: var(--necst-fs-value); font-weight: 700; }
wa-callout[variant="success"] .alert-title { color: var(--necst-success-text); }
wa-callout[variant="danger"] .alert-title { color: var(--necst-danger-text); }
wa-callout[variant="warning"] .alert-title { color: var(--necst-warning-text); }
.alert-list { display: flex; flex-wrap: wrap; gap: 4px 0; color: var(--necst-text); }
.alert-list span + span::before { content: "·"; margin: 0 .6em; color: var(--necst-text-quiet); }
.alert-list .lv-warning { color: var(--necst-warning-text); }
#message:empty { display: none; }
#message { font-size: var(--necst-fs-body); color: var(--necst-text-quiet); }

/* cards */
wa-card.card, wa-card.hero { --spacing: 16px; --wa-panel-border-radius: 12px; border-radius: 12px; border-color: var(--necst-card-border, var(--necst-border)); background-color: var(--necst-surface); box-shadow: none; box-sizing: border-box; position: relative; min-width: 0; }
wa-card.card { height: 100%; min-height: 0; overflow: hidden; font-size: var(--necst-fs-body); }
wa-card.card::part(header) { padding: 12px 16px; border-block-end-color: var(--necst-card-border, var(--necst-border)); }
wa-card.card::part(body) { display: flex; flex-direction: column; flex: 1 1 0; min-height: 0; overflow: auto; overscroll-behavior: contain; padding: 12px 16px; }
wa-card.hero::part(body) { padding: 18px 20px; }
wa-card .card-head { display: flex; align-items: baseline; gap: 10px; min-width: 0; }
wa-card .card-head h2 { margin: 0; font-size: var(--necst-fs-title); font-weight: 650; white-space: nowrap; }
wa-card .card-sub { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
wa-card .card-actions { display: inline-flex; align-items: center; gap: 6px; }
.card-content { --card-visual-scale: 1; transform-origin: top left; }
.card-content > * + * { margin-top: 10px; }

/* key / value rows */
.kv { display: grid; grid-template-columns: minmax(5.2rem, 9rem) minmax(0, 1fr); gap: 5px 14px; align-items: baseline; line-height: 1.3; }
.k { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.v { min-width: 0; overflow-wrap: break-word; word-break: normal; font-size: var(--necst-fs-value); }
.traceview .v, .eventview .v { overflow-wrap: anywhere; }
#paths .v { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.filesview .kv { grid-template-columns: 5.4rem minmax(0, 1fr); }
.v.important-pos { font-weight: 600; }
.v.ok-pos { color: var(--necst-text); }
.v.warning-pos { color: var(--necst-warning-text); font-weight: 600; }
.v.critical-pos { color: var(--necst-danger-text); font-weight: 600; }
.v.muted-pos { color: var(--necst-text-quiet); }
.status { font-weight: 700; padding: 2px 10px; border-radius: 999px; background: var(--necst-surface-2); font-size: var(--necst-fs-label); }
.status.running { color: var(--necst-success-text); background: var(--necst-success-quiet); }
.status.finished { color: var(--necst-brand-text); background: var(--necst-brand-quiet); }
.status.error, .status.aborted { color: var(--necst-danger-text); background: var(--necst-danger-quiet); }
.status.cleanup { color: var(--necst-warning-text); background: var(--necst-warning-quiet); }
.unwrap-badges { display: flex; flex-wrap: wrap; gap: 6px; }
.nowrap { white-space: nowrap; }
.small { font-size: var(--necst-fs-label); color: var(--necst-text-quiet); }
.err { color: var(--necst-danger-text); font-weight: 700; }
.important { font-weight: 700; color: var(--necst-warning-text); }
.notice { margin: 0; padding: 8px 14px; border: 1px solid var(--necst-border); border-radius: 10px; background: var(--necst-surface); color: var(--necst-text); }

/* hero */
.hero-grid { display: grid; grid-template-columns: minmax(0, 1.15fr) minmax(0, 2fr); gap: 20px 28px; align-items: start; }
.hero-title { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 10px; }
.hero-title h1 { margin: 0; font-size: var(--necst-fs-big); line-height: 1.15; font-weight: 700; overflow-wrap: anywhere; }
.hero-kv { grid-template-columns: 5.4rem minmax(0, 1fr); }
.tiles { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; }
.tile { background: var(--necst-surface-2); border: 1px solid transparent; border-radius: 10px; padding: 10px 16px 12px; min-width: 0; }
.tile.warning { border-color: var(--necst-warning-border); }
.tile.danger { border-color: var(--necst-danger-border); }
.tile .t-label { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); }
.tile .t-value { font-size: var(--necst-fs-big); font-weight: 700; line-height: 1.2; white-space: nowrap; font-variant-numeric: tabular-nums; }
.tile .t-sub { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); overflow-wrap: anywhere; }
.tile .t-sub.warning { color: var(--necst-warning-text); }
.tile .t-sub.danger { color: var(--necst-danger-text); }
.t-value.brand { color: var(--necst-brand-text); }
.t-value.ok { color: var(--necst-success-text); }
.t-value.warning { color: var(--necst-warning-text); }
.t-value.danger { color: var(--necst-danger-text); }
.hero-progress { margin-top: 14px; }
.hero-progress .row { display: flex; justify-content: space-between; font-size: var(--necst-fs-body); color: var(--necst-text-quiet); margin-bottom: 6px; }
.hero-progress .row b { color: var(--necst-text); }
wa-progress-bar { --track-height: 10px; --track-color: var(--necst-surface-2); --indicator-color: var(--necst-brand); }
.hero-details { margin-top: 12px; }
.hero-details summary { cursor: pointer; color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.hero-details .two-col { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px 32px; margin-top: 10px; }
.hero-details h3 { margin: 0 0 6px; font-size: var(--necst-fs-body); color: var(--necst-text-quiet); font-weight: 600; }

/* grid of draggable cards */
.grid { display: grid; grid-template-columns: repeat(12, minmax(0, 1fr)); grid-auto-flow: row dense; grid-auto-rows: var(--grid-row-h); gap: var(--grid-gap); align-items: stretch; }
.azel { display: grid; grid-template-columns: 1fr 1fr; gap: 6px 16px; }
.azel .a-label { color: var(--necst-text-quiet); font-size: var(--necst-fs-label); }
.azel .a-big { font-size: var(--necst-fs-big); font-weight: 700; line-height: 1.15; font-variant-numeric: tabular-nums; white-space: nowrap; }
.azel .a-cmd { color: var(--necst-text-quiet); font-size: var(--necst-fs-body); font-variant-numeric: tabular-nums; }

/* plan view */
.planview .card-content { display: flex; flex-direction: column; flex: 1 1 auto; min-height: 0; gap: 10px; }
.planview .card-content > * + * { margin-top: 0; }
.legend { display: flex; gap: 6px 16px; flex-wrap: wrap; align-items: center; color: var(--necst-text-quiet); font-size: var(--necst-fs-body); flex: 0 0 auto; }
.legend .sw { display: inline-block; width: 16px; height: 0; border-top: 3px solid currentColor; border-radius: 2px; vertical-align: middle; margin-right: 6px; }
.plotbox { flex: 1 1 auto; min-height: 220px; min-width: 0; display: flex; align-items: center; justify-content: center; overflow: hidden; box-sizing: border-box; background: var(--necst-field); border: 1px solid var(--necst-border); border-radius: 8px; --bg: var(--necst-field); color: var(--necst-text-quiet); font-size: var(--necst-fs-body); }
.plotbox svg { display: block; width: var(--plan-plot-render-w, 100%); height: var(--plan-plot-render-h, 100%); max-width: none; max-height: none; color: var(--plot-text); flex: 0 0 auto; }
.plotbox svg text { fill: currentColor; paint-order: stroke; stroke: var(--bg); stroke-width: 3px; stroke-linejoin: round; }
.axis-label { font-size: var(--card-plot-font-size, 13px); fill: currentColor; }
.plot-note { font-size: var(--card-plot-font-size, 12px); fill: currentColor; }
.planinfo { flex: 0 0 auto; grid-template-columns: 4.2rem minmax(0, 1fr); }
#plotScaleReadout { min-width: 2.6rem; text-align: right; color: var(--necst-text-quiet); font-size: var(--necst-fs-label); }

/* tables / terminal */
table { border-collapse: collapse; width: 100%; font-size: var(--necst-fs-body); table-layout: fixed; }
th, td { text-align: left; padding: 6px 10px; vertical-align: top; overflow: hidden; text-overflow: ellipsis; }
th { color: var(--necst-text-quiet); font-weight: 600; font-size: var(--necst-fs-label); }
tbody tr:nth-child(odd) { background: var(--necst-surface-2); }
tbody tr td:first-child, thead th:first-child { border-radius: 0; }
#events { overflow: auto; border: 1px solid var(--necst-border); border-radius: 8px; }
#events table { table-layout: auto; }
#events th:nth-child(1), #events td:nth-child(1) { width: 6rem; white-space: nowrap; }
#events th:nth-child(2), #events td:nth-child(2) { width: 9rem; }
#events td.ev-danger { color: var(--necst-danger-text); }
#events td.ev-warning { color: var(--necst-warning-text); }
pre { white-space: pre-wrap; overflow: auto; margin: 0; font-size: var(--necst-fs-body); font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
#terminal { max-height: none; }
wa-drawer#terminalDrawer { --size: min(780px, 94vw); }

.footer-note { padding: 0 24px 20px; color: var(--necst-text-quiet); font-size: var(--necst-fs-label); }

/* layout editor (unlock mode) */
body.layout-unlocked .grid { background-image: linear-gradient(to right, #f5b83d22 1px, transparent 1px), linear-gradient(to bottom, #f5b83d18 1px, transparent 1px); background-size: calc((100% - 11*var(--grid-gap))/12 + var(--grid-gap)) calc(var(--grid-row-h) + var(--grid-gap)); }
body.layout-unlocked wa-card.card { outline: 1px dashed #f5b83d88; cursor: grab; }
body.layout-unlocked wa-card.card .card-head h2::after { content: "  drag / resize / font"; font-size: 12px; color: var(--necst-warning-text); font-weight: 500; }
body.layout-unlocked wa-card.card.dragging { opacity: .55; cursor: grabbing; }
body.layout-unlocked wa-card.card.drag-over { outline: 2px solid #f5b83d; }
body.layout-unlocked .plotbox, body.layout-unlocked pre, body.layout-unlocked table { pointer-events: none; }
.card-font-tools { display: none; position: absolute; right: 8px; bottom: 8px; align-items: center; gap: 4px; z-index: 4; font-size: 12px; line-height: 1; touch-action: manipulation; }
body.layout-unlocked .card-font-tools, wa-card.card:hover .card-font-tools { display: flex; }
.card-font-btn, .card-font-reset { font: inherit; line-height: 1; padding: 4px 7px; border: 1px solid var(--necst-border); border-radius: 999px; background: var(--necst-surface-2); color: var(--necst-text); cursor: pointer; }
.card-font-btn:hover, .card-font-reset:hover { background: var(--necst-border); }
.card-font-reset { min-width: 2.8rem; text-align: center; color: var(--necst-text-quiet); }
body.layout-unlocked .card-font-tools { pointer-events: auto; }
.resize-grip { display: none; position: absolute; right: 3px; bottom: 3px; width: 15px; height: 15px; border-right: 2px solid var(--necst-warning-text); border-bottom: 2px solid var(--necst-warning-text); opacity: .75; cursor: nwse-resize; border-radius: 2px; z-index: 5; }
body.layout-unlocked .resize-grip { display: block; pointer-events: auto; }
body.layout-unlocked .card-font-tools { right: 26px; }
body.layout-unlocked wa-card.card.resizing { outline: 2px solid var(--necst-warning-text); cursor: nwse-resize; }

@media (max-width: 1100px) {
  .grid { grid-template-columns: repeat(6, minmax(0, 1fr)); }
}
@media (max-width: 1100px) {
  main { padding: 12px; }
  /* Narrow browser windows must fall back to a normal vertical dashboard.
     Keep user-defined order via flexbox order, but ignore grid row/column spans.
     Without this, grid-auto-rows makes each auto-placed card collapse to one
     tiny row when the viewport becomes narrow. */
  .grid { display: flex; flex-direction: column; gap: 12px; grid-template-columns: none; grid-auto-rows: auto; }
  wa-card.card[data-card-id] { grid-column: auto !important; grid-row: auto !important; min-height: auto !important; height: auto !important; overflow: visible; }
  wa-card.card::part(body) { overflow: visible; flex: 0 0 auto; }
  .planview .card-content { flex: 0 0 auto; }
  .plotbox { min-height: 260px; }
  .planview .card-content { height: auto; }
  .planview .plotbox { height: min(88vw, 520px) !important; min-height: 270px; }
  .hero-grid { grid-template-columns: minmax(0, 1fr); }
  .tiles { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .hero-details .two-col { grid-template-columns: minmax(0, 1fr); }
}
body.narrow-layout main { padding: 12px; }
body.narrow-layout .grid { display: flex; flex-direction: column; gap: 12px; grid-template-columns: none; grid-auto-rows: auto; }
body.narrow-layout wa-card.card[data-card-id] { grid-column: auto !important; grid-row: auto !important; min-height: auto !important; height: auto !important; overflow: visible; }
body.narrow-layout wa-card.card::part(body) { overflow: visible; flex: 0 0 auto; }
body.narrow-layout .planview .card-content { flex: 0 0 auto; }
body.narrow-layout .plotbox { min-height: 260px; }
body.narrow-layout .planview .card-content { height: auto; }
body.narrow-layout .planview .plotbox { height: min(88vw, 520px) !important; min-height: 270px; }
body.narrow-layout .hero-grid { grid-template-columns: minmax(0, 1fr); }
body.narrow-layout .tiles { grid-template-columns: repeat(2, minmax(0, 1fr)); }
body.narrow-layout .hero-details .two-col { grid-template-columns: minmax(0, 1fr); }
</style>
</head>
<body>
<header class="appbar necst-appbar" id="progressHeader" data-accent="neutral">
  <div class="necst-appbar-inner">
    <a class="necst-brand" href="/" title="NECST Observation Progress">
      <span class="necst-brand-text"><span class="necst-title"><b>NECST</b> Observation Progress</span><span class="necst-site" id="siteLabel">site: &ndash;</span></span>
    </a>
    <nav class="necst-seg" aria-label="Pages"><a id="navConsole" href="#">Console</a><a class="active" aria-current="page" href="/">Progress</a><a id="navQuicklook" href="#" target="_blank" rel="noopener">Quicklook &#8599;</a></nav>
    <span class="necst-appbar-spacer"></span>
    <div class="necst-pill compact clocks" title="Server time (UTC) and local sidereal time">
      <span class="clock">UTC <b id="clockUtc">--:--:--</b></span>
      <span class="clock">LST <b id="clockLst">--:--:--</b></span>
      <span class="timesrc" id="timeSrc" title="Time source reported by the spectrometer (IRIG-B)">GPS &middot; IRIG-B</span>
    </div>
    <wa-badge id="freshBadge" variant="neutral" appearance="filled-outlined" pill>Connecting&hellip;</wa-badge>
    <wa-badge variant="neutral" appearance="filled-outlined" pill title="This page only reads status; it cannot send commands">Read-only</wa-badge>
    <span class="necst-vsep" aria-hidden="true"></span>
    <wa-dropdown id="layoutMenu" placement="bottom-end">
      <wa-button slot="trigger" id="layoutMenuButton" appearance="outlined" size="s" with-caret title="Card layout tools">Layout</wa-button>
      <wa-dropdown-item id="layoutRowMinus" title="Make grid rows shorter">Row &minus;</wa-dropdown-item>
      <wa-dropdown-item id="layoutRowPlus" title="Make grid rows taller">Row +</wa-dropdown-item>
      <wa-dropdown-item id="layoutToggle" title="Unlock card layout editing">Layout: locked</wa-dropdown-item>
      <wa-dropdown-item id="layoutReset" title="Restore the standard card order and grid sizes">Reset layout</wa-dropdown-item>
    </wa-dropdown>
    <wa-button href="/api/state" target="_blank" appearance="plain" size="s" title="Raw progress state (JSON)">JSON</wa-button>
  </div>
</header>
<main>
<wa-callout id="alerts" variant="success" appearance="filled-outlined"><div class="alert-row"><span class="alert-dot"></span><span class="alert-title" id="alertTitle">No alerts</span><span class="alert-list" id="alertList"></span></div></wa-callout>
<div id="message"></div>

<wa-card class="hero" id="hero" appearance="outlined">
  <div class="hero-grid">
    <div>
      <div class="hero-title"><h1 id="heroTarget">-</h1><wa-badge id="heroType" variant="brand" appearance="filled-outlined" pill hidden></wa-badge><wa-badge id="heroState" variant="neutral" appearance="filled-outlined" pill hidden></wa-badge></div>
      <div class="kv hero-kv" id="heroKv"></div>
    </div>
    <div class="tiles">
      <div class="tile" id="tileLines"><div class="t-label" id="tileLinesLabel">Scan lines</div><div class="t-value brand" id="tileLinesValue">-</div><div class="t-sub" id="tileLinesSub">-</div></div>
      <div class="tile" id="tileElapsed"><div class="t-label">Elapsed</div><div class="t-value" id="tileElapsedValue">-</div><div class="t-sub" id="tileElapsedSub">since start</div></div>
      <div class="tile" id="tileRemaining"><div class="t-label">Remaining</div><div class="t-value" id="tileRemainingValue">-</div><div class="t-sub" id="tileRemainingSub">-</div></div>
      <div class="tile" id="tilePhase"><div class="t-label">Phase</div><div class="t-value ok" id="tilePhaseValue">-</div><div class="t-sub" id="tilePhaseSub">-</div></div>
    </div>
  </div>
  <div class="hero-progress"><div class="row"><span id="heroProgressLabel">Progress</span><b id="heroPct">0 %</b></div><wa-progress-bar id="bar" value="0" label="Observation progress"></wa-progress-bar></div>
  <details class="hero-details"><summary>All observation / plan fields</summary><div class="two-col"><div><h3>Observation</h3><div class="kv" id="observation"></div></div><div><h3>Plan</h3><div class="kv" id="plan"></div></div></div></details>
</wa-card>

<div class="grid">
<wa-card class="card planview" data-card-id="planview"><div slot="header" class="card-head"><h2>Plan view</h2><span class="card-sub" id="planviewSub">equal scale</span></div><div slot="header-actions" class="card-actions plot-scale-tools" title="Change the Plan View plot size inside this card"><wa-button id="plotScaleMinus" size="s" appearance="outlined" title="Make Plan View smaller">&minus;</wa-button><wa-button id="plotScaleReset" size="s" appearance="outlined" title="Fit Plan View to card">Fit</wa-button><wa-button id="plotScalePlus" size="s" appearance="outlined" title="Make Plan View larger">+</wa-button><span id="plotScaleReadout">100%</span></div>
<div class="legend"><span style="color:var(--c-done)"><i class="sw"></i><span style="color:var(--necst-text-quiet)">Done</span></span><span style="color:var(--c-cur)"><i class="sw"></i><span style="color:var(--necst-text-quiet)">Current</span></span><span style="color:var(--c-pend)"><i class="sw"></i><span style="color:var(--necst-text-quiet)">Pending</span></span><span style="color:var(--c-enc)"><i class="sw"></i><span style="color:var(--necst-text-quiet)">Encoder</span></span></div>
<div id="plotview" class="plotbox">-</div>
<div class="kv planinfo" id="planinfo"></div></wa-card>
<wa-card class="card positionview" data-card-id="position"><div slot="header" class="card-head"><h2>Live position</h2><span class="card-sub" id="positionSub">AltAz</span></div><wa-badge slot="header-actions" id="positionBadge" variant="neutral" appearance="filled-outlined" pill>-</wa-badge><div class="azel" id="positionBig"></div><div class="kv" id="position"></div></wa-card>
<wa-card class="card spectrometerview" data-card-id="spectrometer"><div slot="header" class="card-head"><h2>Spectrometer</h2></div><wa-badge slot="header-actions" id="spectrometerBadge" variant="neutral" appearance="filled-outlined" pill>-</wa-badge><div class="kv" id="spectrometer"></div></wa-card>
<wa-card class="card activityview" data-card-id="activity"><div slot="header" class="card-head"><h2>Activity</h2></div><wa-badge slot="header-actions" id="activityBadge" variant="neutral" appearance="filled-outlined" pill>-</wa-badge><div class="kv" id="activity"></div></wa-card>
<wa-card class="card queueview" data-card-id="queue"><div slot="header" class="card-head"><h2>Command queue</h2></div><wa-badge slot="header-actions" id="queueBadge" variant="neutral" appearance="filled-outlined" pill>-</wa-badge><div class="kv" id="queue"></div></wa-card>
<wa-card class="card traceview" data-card-id="trace"><div slot="header" class="card-head"><h2>System trace</h2></div><div class="kv" id="trace"></div></wa-card>
<wa-card class="card envview" data-card-id="environment"><div slot="header" class="card-head"><h2>Environment</h2></div><div class="kv" id="environment"></div></wa-card>
<wa-card class="card geometryview" data-card-id="geometry"><div slot="header" class="card-head"><h2>Geometry</h2></div><div class="kv" id="geometry"></div></wa-card>
<wa-card class="card eventview" data-card-id="events"><div slot="header" class="card-head"><h2>Recent events</h2><span class="card-sub">last 10</span></div><a slot="header-actions" href="/api/events?limit=200" target="_blank" rel="noopener" title="Open the full event log as JSON">Show all</a><div id="events"></div></wa-card>
<wa-card class="card filesview" data-card-id="files"><div slot="header" class="card-head"><h2>Files</h2></div><wa-button slot="header-actions" id="terminalOpen" size="s" appearance="plain" variant="brand" title="Open the rendered terminal text view">Terminal view</wa-button><div class="kv" id="paths"></div></wa-card>
</div>
</main>
<div class="footer-note">NECST observation progress &middot; auto refresh __REFRESH_MS__ ms &middot; read-only</div>
<wa-drawer id="terminalDrawer" label="Terminal view" placement="end" light-dismiss><pre id="terminal"></pre></wa-drawer>
<script>
const refreshMs = __REFRESH_MS__;
const PLOT = {w: 620, h: 600, left: 74, right: 600, top: 16, bottom: 542};  // square inner plot area (526 x 526) => 1:1 scale
const layoutStorageKey = 'necst-progress-card-layout-v55';
const oldLayoutStorageKeys = ['necst-progress-card-layout-v54', 'necst-progress-card-layout-v53', 'necst-progress-card-layout-v52', 'necst-progress-card-layout-v51', 'necst-progress-card-layout-v50', 'necst-progress-card-layout-v49', 'necst-progress-card-layout-v48', 'necst-progress-card-layout-v47', 'necst-progress-card-layout-v46', 'necst-progress-card-layout-v45', 'necst-progress-card-layout-v44', 'necst-progress-card-layout-v43', 'necst-progress-card-layout-v42'];
const defaultCardLayout = [
  // Three visual columns on the 12-column grid:
  //   left   (5 cols): Plan view, Geometry
  //   middle (4 cols): Live position, Activity, System trace
  //   right  (3 cols): Spectrometer, Command queue, Environment
  // The row spans of each column add up to the same total so that the bottom
  // row (Recent events, Files) starts below all three columns.
  {id:'planview', col:5, row:38},
  {id:'position', col:4, row:23},
  {id:'spectrometer', col:3, row:21},
  {id:'activity', col:4, row:13},
  {id:'queue', col:3, row:18},
  {id:'geometry', col:5, row:14},
  {id:'trace', col:4, row:16},
  {id:'environment', col:3, row:13},
  {id:'events', col:8, row:17},
  {id:'files', col:4, row:9}
];
const defaultLayoutCards = defaultCardLayout.map(x => x.id);
let layoutUnlocked = false;
let dragCardId = null;
let activeResize = null;
const defaultGridRowPx = 4.0;
const minGridRowPx = 2.0;
const maxGridRowPx = 16.0;
const gridRowStepPx = 0.5;
const defaultCardFontScale = 1.0;
const minCardFontScale = 0.70;
const maxCardFontScale = 1.40;
const cardFontScaleStep = 0.05;
const planPlotScaleStorageKey = 'necst-progress-plan-plot-scale-v2';
const defaultPlanPlotScale = 1.0;
const minPlanPlotScale = 0.65;
const maxPlanPlotScale = 1.35;
const planPlotScaleStep = 0.08;
const supportsCssZoom = (() => { try { return !!(window.CSS && CSS.supports && CSS.supports('zoom', '1')); } catch (_) { return false; } })();
const isSafariBrowser = (() => {
  const ua = String(navigator.userAgent || '');
  const vendor = String(navigator.vendor || '');
  return /Safari/i.test(ua) && /Apple/i.test(vendor) && !/(Chrome|Chromium|CriOS|FxiOS|Edg|OPR|Android)/i.test(ua);
})();
const safariCardFontModes = [
  {label:'Dense', scale:0.78, visual:0.86, className:'safari-density-dense', plotPx:10.5},
  {label:'Compact', scale:0.90, visual:0.94, className:'safari-density-compact', plotPx:11.2},
  {label:'Normal', scale:1.00, visual:1.00, className:'safari-density-normal', plotPx:12.0},
  {label:'Large', scale:1.16, visual:1.12, className:'safari-density-large', plotPx:13.2},
  {label:'XL', scale:1.32, visual:1.24, className:'safari-density-xlarge', plotPx:13.2}
];
const safariDensityClasses = safariCardFontModes.map(m => m.className);
const narrowLayoutThresholdPx = 1100;
function clampNumber(x, lo, hi) {
  const n = Number(x);
  if (!Number.isFinite(n)) return lo;
  return Math.max(lo, Math.min(hi, n));
}
function safariFontModeForScale(scale) {
  const value = clampNumber(scale, minCardFontScale, maxCardFontScale);
  let best = safariCardFontModes[0];
  let bestDiff = Infinity;
  for (const mode of safariCardFontModes) {
    const diff = Math.abs(value - mode.scale);
    if (diff < bestDiff) { best = mode; bestDiff = diff; }
  }
  return best;
}
function safariNextFontScale(current, direction) {
  const mode = safariFontModeForScale(current);
  const index = safariCardFontModes.findIndex(m => m.label === mode.label);
  const nextIndex = clampNumber(index + direction, 0, safariCardFontModes.length - 1);
  return safariCardFontModes[nextIndex].scale;
}
function cardFontReadout(scale) {
  return isSafariBrowser ? safariFontModeForScale(scale).label : `${Math.round(clampNumber(scale, minCardFontScale, maxCardFontScale) * 100)}%`;
}
function applyGridRowHeight(rowPx) {
  const px = clampNumber(rowPx, minGridRowPx, maxGridRowPx);
  document.documentElement.style.setProperty('--grid-row-h', `${px}px`);
  return px;
}
function viewportWidthForLayout() {
  const visual = window.visualViewport && Number.isFinite(window.visualViewport.width) ? window.visualViewport.width : Infinity;
  const inner = Number.isFinite(window.innerWidth) ? window.innerWidth : Infinity;
  const client = document.documentElement && Number.isFinite(document.documentElement.clientWidth) ? document.documentElement.clientWidth : Infinity;
  return Math.min(visual, inner, client);
}
function updateNarrowLayoutClass() {
  const width = viewportWidthForLayout();
  document.body.classList.toggle('narrow-layout', width <= narrowLayoutThresholdPx);
}
function gridColumnCount() {
  const grid = document.querySelector('.grid');
  if (!grid) return 12;
  const text = getComputedStyle(grid).gridTemplateColumns || '';
  const count = text.trim().split(/\\s+/).filter(Boolean).length;
  return Math.max(1, count || 12);
}
function validLayoutOrder(order) {
  if (!Array.isArray(order) || order.length !== defaultLayoutCards.length) return null;
  const seen = new Set(order);
  if (seen.size !== defaultLayoutCards.length) return null;
  for (const id of defaultLayoutCards) if (!seen.has(id)) return null;
  return order.slice();
}
function defaultLayoutState() {
  const sizes = {};
  const fontScales = {};
  for (const spec of defaultCardLayout) {
    sizes[spec.id] = {col: spec.col, row: spec.row};
    fontScales[spec.id] = defaultCardFontScale;
  }
  return {order: defaultLayoutCards.slice(), sizes, rowPx: defaultGridRowPx, fontScales};
}
function normalizeLayoutState(raw) {
  const def = defaultLayoutState();
  if (Array.isArray(raw)) {
    const order = validLayoutOrder(raw);
    return order ? {order, sizes: def.sizes, rowPx: def.rowPx, fontScales: def.fontScales} : def;
  }
  if (!raw || typeof raw !== 'object') return def;
  const order = validLayoutOrder(raw.order) || def.order;
  const sizes = {};
  for (const spec of defaultCardLayout) {
    const src = raw.sizes && typeof raw.sizes === 'object' ? raw.sizes[spec.id] : null;
    sizes[spec.id] = {
      col: clampNumber(src?.col ?? spec.col, 1, 12),
      row: clampNumber(src?.row ?? Math.round((src?.minHeight ?? spec.row * 22) / 22) ?? spec.row, 3, 60)
    };
  }
  const fontScales = {};
  for (const spec of defaultCardLayout) {
    const rawFonts = raw.fontScales && typeof raw.fontScales === 'object' ? raw.fontScales : {};
    fontScales[spec.id] = clampNumber(rawFonts[spec.id] ?? def.fontScales[spec.id], minCardFontScale, maxCardFontScale);
  }
  const rowPx = clampNumber(raw.rowPx ?? raw.gridRowPx ?? def.rowPx, minGridRowPx, maxGridRowPx);
  return {order, sizes, rowPx, fontScales};
}
function readLayoutState() {
  try {
    const raw = JSON.parse(localStorage.getItem(layoutStorageKey) || 'null');
    if (raw) return normalizeLayoutState(raw);
  } catch (_) {}
  return migrateOldLayoutState() || defaultLayoutState();
}
// The card set and grid row unit changed in v55, so old order/sizes cannot be
// reused as-is.  Keep what still applies (per-card A-/A+ font scale) and tell
// the operator once that the arrangement was reset.
function migrateOldLayoutState() {
  let old = null, oldKey = null;
  try {
    for (const key of oldLayoutStorageKeys) {
      const raw = JSON.parse(localStorage.getItem(key) || 'null');
      if (raw) { old = raw; oldKey = key; break; }
    }
  } catch (_) { return null; }
  if (!old) return null;
  const state = defaultLayoutState();
  const oldFonts = (old && typeof old === 'object' && old.fontScales && typeof old.fontScales === 'object') ? old.fontScales : {};
  for (const id of defaultLayoutCards) {
    if (oldFonts[id] !== undefined) state.fontScales[id] = clampNumber(oldFonts[id], minCardFontScale, maxCardFontScale);
  }
  writeLayoutState(state);
  showLayoutMigrationNotice(oldKey);
  return normalizeLayoutState(state);
}
function showLayoutMigrationNotice(oldKey) {
  const show = () => {
    const anchor = document.getElementById('message');
    if (!anchor || document.getElementById('layoutMigrationNotice')) return;
    const note = document.createElement('div');
    note.id = 'layoutMigrationNotice';
    note.className = 'notice';
    note.title = `previous layout key: ${oldKey}`;
    note.textContent = 'The card layout was reset for the new design (card order and sizes); per-card font sizes were kept. Use Layout ▾ to rearrange. ';
    const close = document.createElement('button');
    close.type = 'button';
    close.textContent = 'Dismiss';
    close.addEventListener('click', () => note.remove());
    note.appendChild(close);
    anchor.parentNode.insertBefore(note, anchor);
  };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', show);
  else show();
}
function writeLayoutState(state) {
  const valid = normalizeLayoutState(state);
  try { localStorage.setItem(layoutStorageKey, JSON.stringify(valid)); } catch (_) {}
}
function setCardDraggable(card, enabled) {
  card.draggable = !!enabled;
  card.setAttribute('aria-grabbed', enabled ? 'false' : 'false');
}
function ensureCardContentWrapper(card) {
  if (!card) return null;
  const existing = directChildByClass(card, 'card-content');
  if (existing) return existing;
  const wrapper = document.createElement('div');
  wrapper.className = 'card-content';
  const children = Array.from(card.childNodes);
  for (const child of children) {
    if (child.nodeType === 1 && child.hasAttribute && child.hasAttribute('slot')) continue;  // wa-card header / header-actions slots
    if (child.nodeType === 1 && child.classList && (child.classList.contains('card-font-tools') || child.classList.contains('resize-grip'))) continue;
    wrapper.appendChild(child);
  }
  card.insertBefore(wrapper, card.firstChild);
  return wrapper;
}
function applyCardVisualScale(card, fontScale) {
  if (!card) return;
  const requestedScale = clampNumber(fontScale, minCardFontScale, maxCardFontScale);
  const content = ensureCardContentWrapper(card);
  card.classList.remove(...safariDensityClasses);
  card.dataset.fontScale = String(requestedScale);
  card.style.setProperty('--card-font-scale', String(requestedScale));
  card.style.setProperty('--card-font-size', '14px');
  card.style.setProperty('--card-plot-font-size', '12px');
  card.style.fontSize = '14px';
  if (!content) return;
  content.style.transformOrigin = 'top left';
  if (isSafariBrowser) {
    // Safari showed non-linear behavior with continuous font-size/zoom scaling
    // (for example, 70% becoming much smaller while nearby values barely changed).
    // Keep Chrome/Firefox unchanged, but use discrete density modes and transform
    // scaling only for Safari so the effect is visible and stable.
    const mode = safariFontModeForScale(requestedScale);
    card.classList.add(mode.className);
    card.dataset.fontMode = mode.label;
    card.style.setProperty('--card-plot-font-size', `${mode.plotPx}px`);
    content.style.setProperty('--card-visual-scale', String(mode.visual));
    content.style.zoom = '';
    content.style.transform = mode.visual === 1 ? '' : `scale(${mode.visual})`;
    content.style.width = mode.visual === 1 ? '' : `${(100 / Math.max(0.01, mode.visual)).toFixed(3)}%`;
    return;
  }
  delete card.dataset.fontMode;
  content.style.setProperty('--card-visual-scale', String(requestedScale));
  if (supportsCssZoom) {
    content.style.zoom = String(requestedScale);
    content.style.transform = '';
    content.style.width = '';
  } else {
    content.style.zoom = '';
    content.style.transform = `scale(${requestedScale})`;
    content.style.width = `${(100 / Math.max(0.01, requestedScale)).toFixed(3)}%`;
  }
}
function applyLayoutState(state) {
  const valid = normalizeLayoutState(state);
  applyGridRowHeight(valid.rowPx);
  updateNarrowLayoutClass();
  const maxCols = gridColumnCount();
  valid.order.forEach((cardId, index) => {
    const el = document.querySelector(`[data-card-id="${cardId}"]`);
    if (!el) return;
    ensureCardContentWrapper(el);
    const size = valid.sizes[cardId] || {col: 3, row: 8};
    const storedCol = clampNumber(size.col, 1, 12);
    const col = clampNumber(storedCol, 1, Math.max(1, maxCols));
    const row = clampNumber(size.row ?? 8, 3, 60);
    el.style.order = String(index);
    el.style.gridColumn = `span ${col}`;
    el.style.gridRow = `span ${row}`;
    el.dataset.layoutCol = String(storedCol);
    el.dataset.layoutRow = String(row);
    const fontScale = clampNumber(valid.fontScales?.[cardId] ?? defaultCardFontScale, minCardFontScale, maxCardFontScale);
    applyCardVisualScale(el, fontScale);
    const fontReadout = directChildByClass(el, 'card-font-tools')?.querySelector('.card-font-reset');
    if (fontReadout) fontReadout.textContent = cardFontReadout(fontScale);
    el.style.minHeight = '';
    delete el.dataset.layoutMinHeight;
  });
  schedulePlanPlotResize();
}
function currentLayoutState() {
  const def = defaultLayoutState();
  const cards = Array.from(document.querySelectorAll('.card[data-card-id]'));
  cards.sort((a, b) => Number(a.style.order || 0) - Number(b.style.order || 0));
  const order = validLayoutOrder(cards.map(c => c.dataset.cardId)) || readLayoutState().order || def.order;
  const sizes = {};
  const fontScales = {};
  for (const spec of defaultCardLayout) {
    const card = document.querySelector(`[data-card-id="${spec.id}"]`);
    sizes[spec.id] = {
      col: clampNumber(card?.dataset.layoutCol ?? spec.col, 1, 12),
      row: clampNumber(card?.dataset.layoutRow ?? spec.row ?? 8, 3, 60)
    };
    fontScales[spec.id] = clampNumber(card?.dataset.fontScale ?? def.fontScales[spec.id], minCardFontScale, maxCardFontScale);
  }
  const cssRow = parseFloat(getComputedStyle(document.documentElement).getPropertyValue('--grid-row-h'));
  const rowPx = clampNumber(cssRow || def.rowPx, minGridRowPx, maxGridRowPx);
  return {order, sizes, rowPx, fontScales};
}
function moveCardInOrder(order, fromId, toId) {
  const next = order.slice();
  const from = next.indexOf(fromId);
  const to = next.indexOf(toId);
  if (from < 0 || to < 0 || from === to) return next;
  const [item] = next.splice(from, 1);
  next.splice(to, 0, item);
  return next;
}
function saveAndApplyLayout(state) {
  const next = normalizeLayoutState(state);
  applyLayoutState(next);
  writeLayoutState(next);
}
function setLayoutUnlocked(enabled) {
  layoutUnlocked = !!enabled;
  document.body.classList.toggle('layout-unlocked', layoutUnlocked);
  for (const card of document.querySelectorAll('.card[data-card-id]')) setCardDraggable(card, layoutUnlocked);
  const btn = document.getElementById('layoutToggle');
  if (btn) btn.textContent = layoutUnlocked ? 'Layout: unlocked' : 'Layout: locked';
}
function directChildByClass(parent, className) {
  if (!parent || !parent.children) return null;
  for (const child of parent.children) {
    if (child.classList && child.classList.contains(className)) return child;
  }
  return null;
}
function ensureResizeGrip(card) {
  if (directChildByClass(card, 'resize-grip')) return;
  const grip = document.createElement('div');
  grip.className = 'resize-grip';
  grip.title = 'Drag to resize this card in grid columns/rows; Reset layout restores defaults';
  grip.addEventListener('pointerdown', (event) => {
    if (!layoutUnlocked) return;
    event.preventDefault();
    event.stopPropagation();
    const id = card.dataset.cardId;
    const state = currentLayoutState();
    const size = state.sizes[id] || {col: 3, row: 8};
    const grid = document.querySelector('.grid');
    const gridRect = grid ? grid.getBoundingClientRect() : {width: 1200};
    const style = grid ? getComputedStyle(grid) : null;
    const colWidth = Math.max(24, gridRect.width / Math.max(1, gridColumnCount()));
    const rowHeight = style ? parseFloat(style.gridAutoRows) || 18 : 18;
    const rowGap = style ? parseFloat(style.rowGap) || 0 : 0;
    const rowPitch = Math.max(8, rowHeight + rowGap);
    activeResize = {
      id,
      startX: event.clientX,
      startY: event.clientY,
      startCol: clampNumber(size.col, 1, 12),
      startRow: clampNumber(size.row ?? 8, 3, 60),
      colWidth,
      rowPitch,
      state
    };
    card.classList.add('resizing');
    try { card.setPointerCapture(event.pointerId); } catch (_) {}
  });
  card.addEventListener('pointermove', (event) => {
    if (!activeResize || activeResize.id !== card.dataset.cardId) return;
    event.preventDefault();
    const maxCols = gridColumnCount();
    const dx = event.clientX - activeResize.startX;
    const dy = event.clientY - activeResize.startY;
    const nextCol = clampNumber(activeResize.startCol + Math.round(dx / activeResize.colWidth), 1, Math.max(1, maxCols));
    const nextRow = clampNumber(activeResize.startRow + Math.round(dy / activeResize.rowPitch), 3, 60);
    const st = activeResize.state;
    st.sizes[activeResize.id] = {col: nextCol, row: nextRow};
    applyLayoutState(st);
  });
  const finish = () => {
    if (!activeResize || activeResize.id !== card.dataset.cardId) return;
    card.classList.remove('resizing');
    writeLayoutState(currentLayoutState());
    activeResize = null;
  };
  card.addEventListener('pointerup', finish);
  card.addEventListener('pointercancel', finish);
  grip.addEventListener('dragstart', (event) => event.preventDefault());
  card.appendChild(grip);
}
function setCardFontScale(card, scale) {
  if (!card || !card.dataset.cardId) return;
  const state = currentLayoutState();
  const id = card.dataset.cardId;
  state.fontScales[id] = clampNumber(scale, minCardFontScale, maxCardFontScale);
  saveAndApplyLayout(state);
}
function ensureCardFontControls(card) {
  if (directChildByClass(card, 'card-font-tools')) return;
  const tools = document.createElement('div');
  tools.className = 'card-font-tools';
  tools.title = 'Per-card visual text scale. Values are saved in this browser; Reset layout restores defaults.';
  const dec = document.createElement('button');
  dec.type = 'button';
  dec.className = 'card-font-btn';
  dec.textContent = 'A−';
  dec.title = 'Make this card font smaller';
  const reset = document.createElement('button');
  reset.type = 'button';
  reset.className = 'card-font-reset';
  reset.textContent = '100%';
  reset.title = 'Reset this card font size';
  const inc = document.createElement('button');
  inc.type = 'button';
  inc.className = 'card-font-btn';
  inc.textContent = 'A+';
  inc.title = 'Make this card font larger';
  const stopBubble = (event) => { event.stopPropagation(); };
  const stopDrag = (event) => { event.preventDefault(); event.stopPropagation(); };
  const handleClick = (event) => { event.preventDefault(); event.stopPropagation(); };
  for (const el of [dec, reset, inc, tools]) {
    el.draggable = false;
    el.addEventListener('pointerdown', stopBubble);
    el.addEventListener('mousedown', stopBubble);
    el.addEventListener('touchstart', stopBubble, {passive:true});
    el.addEventListener('dragstart', stopDrag);
  }
  dec.addEventListener('click', (event) => { handleClick(event); const cur = clampNumber(card.dataset.fontScale ?? defaultCardFontScale, minCardFontScale, maxCardFontScale); setCardFontScale(card, isSafariBrowser ? safariNextFontScale(cur, -1) : cur - cardFontScaleStep); });
  reset.addEventListener('click', (event) => { handleClick(event); setCardFontScale(card, defaultCardFontScale); });
  inc.addEventListener('click', (event) => { handleClick(event); const cur = clampNumber(card.dataset.fontScale ?? defaultCardFontScale, minCardFontScale, maxCardFontScale); setCardFontScale(card, isSafariBrowser ? safariNextFontScale(cur, +1) : cur + cardFontScaleStep); });
  tools.append(dec, reset, inc);
  card.appendChild(tools);
}
function readPlanPlotScale() {
  try {
    const text = localStorage.getItem(planPlotScaleStorageKey);
    // localStorage.getItem() returns null when the key is absent.
    // Number(null) is 0 in JavaScript, which was accidentally clamped to
    // minPlanPlotScale (=65%) and made first-time Plan View too small.
    if (text !== null && String(text).trim() !== '') {
      const raw = Number(text);
      if (Number.isFinite(raw)) return clampNumber(raw, minPlanPlotScale, maxPlanPlotScale);
    }
  } catch (_) {}
  return defaultPlanPlotScale;
}
function resizePlanPlotToCard() {
  const plot = document.getElementById('plotview');
  const svg = plot ? plot.querySelector('svg') : null;
  if (!plot || !svg) return;
  const width = Math.max(1, plot.clientWidth || plot.getBoundingClientRect().width || 1);
  const height = Math.max(1, plot.clientHeight || plot.getBoundingClientRect().height || 1);
  const fit = Math.min(width / PLOT.w, height / PLOT.h);
  if (!Number.isFinite(fit) || fit <= 0) return;
  const scale = readPlanPlotScale();
  const renderW = Math.max(1, PLOT.w * fit * scale);
  const renderH = Math.max(1, PLOT.h * fit * scale);
  plot.style.setProperty('--plan-plot-render-w', `${renderW.toFixed(1)}px`);
  plot.style.setProperty('--plan-plot-render-h', `${renderH.toFixed(1)}px`);
}
function schedulePlanPlotResize() {
  if (typeof window === 'undefined') return;
  window.requestAnimationFrame(() => resizePlanPlotToCard());
}
function applyPlanPlotScale(scale) {
  const value = clampNumber(scale, minPlanPlotScale, maxPlanPlotScale);
  const readout = document.getElementById('plotScaleReadout');
  if (readout) readout.textContent = `${Math.round(value * 100)}%`;
  schedulePlanPlotResize();
  return value;
}
function setPlanPlotScale(scale, persist=true) {
  const value = applyPlanPlotScale(scale);
  if (persist) {
    try { localStorage.setItem(planPlotScaleStorageKey, String(value)); } catch (_) {}
  }
}
function initPlanPlotControls() {
  applyPlanPlotScale(readPlanPlotScale());
  const minus = document.getElementById('plotScaleMinus');
  const plus = document.getElementById('plotScalePlus');
  const reset = document.getElementById('plotScaleReset');
  const stopBubble = (event) => { event.stopPropagation(); };
  const stopDrag = (event) => { event.preventDefault(); event.stopPropagation(); };
  const handleClick = (event) => { event.preventDefault(); event.stopPropagation(); };
  for (const el of [minus, plus, reset]) {
    if (!el) continue;
    el.draggable = false;
    el.addEventListener('pointerdown', stopBubble);
    el.addEventListener('mousedown', stopBubble);
    el.addEventListener('touchstart', stopBubble, {passive:true});
    el.addEventListener('dragstart', stopDrag);
  }
  if (minus) minus.addEventListener('click', (event) => { handleClick(event); setPlanPlotScale(readPlanPlotScale() - planPlotScaleStep); });
  if (plus) plus.addEventListener('click', (event) => { handleClick(event); setPlanPlotScale(readPlanPlotScale() + planPlotScaleStep); });
  if (reset) reset.addEventListener('click', (event) => { handleClick(event); setPlanPlotScale(defaultPlanPlotScale); });
  const plot = document.getElementById('plotview');
  if (plot && typeof ResizeObserver !== 'undefined') {
    const observer = new ResizeObserver(() => schedulePlanPlotResize());
    observer.observe(plot);
    const card = document.querySelector('[data-card-id="planview"]');
    if (card) observer.observe(card);
  }
}
function initLayoutEditor() {
  document.body.classList.toggle('safari-browser', isSafariBrowser);
  applyLayoutState(readLayoutState());
  const toggle = document.getElementById('layoutToggle');
  const reset = document.getElementById('layoutReset');
  const rowMinus = document.getElementById('layoutRowMinus');
  const rowPlus = document.getElementById('layoutRowPlus');
  if (toggle) toggle.addEventListener('click', () => setLayoutUnlocked(!layoutUnlocked));
  if (rowMinus) rowMinus.addEventListener('click', () => {
    const st = currentLayoutState();
    st.rowPx = clampNumber(st.rowPx - gridRowStepPx, minGridRowPx, maxGridRowPx);
    saveAndApplyLayout(st);
  });
  if (rowPlus) rowPlus.addEventListener('click', () => {
    const st = currentLayoutState();
    st.rowPx = clampNumber(st.rowPx + gridRowStepPx, minGridRowPx, maxGridRowPx);
    saveAndApplyLayout(st);
  });
  if (reset) reset.addEventListener('click', () => {
    try { localStorage.removeItem(layoutStorageKey); for (const key of oldLayoutStorageKeys) localStorage.removeItem(key); localStorage.removeItem(planPlotScaleStorageKey); localStorage.removeItem('necst-progress-plan-plot-scale-v1'); } catch (_) {}
    applyLayoutState(defaultLayoutState());
    setPlanPlotScale(defaultPlanPlotScale);
    setLayoutUnlocked(false);
  });
  for (const card of document.querySelectorAll('.card[data-card-id]')) {
    ensureCardContentWrapper(card);
    ensureCardFontControls(card);
    ensureResizeGrip(card);
    setCardDraggable(card, false);
    card.addEventListener('dragstart', (event) => {
      if (!layoutUnlocked || activeResize) { event.preventDefault(); return; }
      dragCardId = card.dataset.cardId;
      card.classList.add('dragging');
      try { event.dataTransfer.setData('text/plain', dragCardId); event.dataTransfer.effectAllowed = 'move'; } catch (_) {}
    });
    card.addEventListener('dragend', () => {
      card.classList.remove('dragging');
      for (const c of document.querySelectorAll('.card.drag-over')) c.classList.remove('drag-over');
      dragCardId = null;
    });
    card.addEventListener('dragover', (event) => {
      if (!layoutUnlocked || !dragCardId || dragCardId === card.dataset.cardId) return;
      event.preventDefault();
      try { event.dataTransfer.dropEffect = 'move'; } catch (_) {}
      card.classList.add('drag-over');
    });
    card.addEventListener('dragleave', () => card.classList.remove('drag-over'));
    card.addEventListener('drop', (event) => {
      if (!layoutUnlocked || !dragCardId) return;
      event.preventDefault();
      card.classList.remove('drag-over');
      const fromId = dragCardId;
      const toId = card.dataset.cardId;
      if (!fromId || !toId || fromId === toId) return;
      const state = currentLayoutState();
      state.order = moveCardInOrder(state.order, fromId, toId);
      saveAndApplyLayout(state);
    });
  }
  const onViewportResize = () => { applyLayoutState(readLayoutState()); schedulePlanPlotResize(); };
  window.addEventListener('resize', onViewportResize);
  if (window.visualViewport) window.visualViewport.addEventListener('resize', onViewportResize);
}
initLayoutEditor();
initPlanPlotControls();

function esc(v) { return String(v ?? '-').replace(/[&<>\"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','\"':'&quot;',"'":'&#39;'}[c])); }
function isTimeLike(label, key) {
  const s = `${label || ''} ${key || ''}`.toLowerCase();
  return s.includes('[s]') || s.includes('_sec') || s.includes('elapsed') || s.includes('remaining') || s.includes('age');
}
function val(v, label='', key='') {
  if (v === null || v === undefined || v === '') return '-';
  if (typeof v === 'number') {
    if (!Number.isFinite(v)) return '-';
    if (Number.isInteger(v)) return String(v);
    return isTimeLike(label, key) ? v.toFixed(1) : v.toFixed(3);
  }
  if (Array.isArray(v)) return '(' + v.map(x => typeof x === 'number' && Number.isFinite(x) ? x.toFixed(3) : String(x)).join(', ') + ')';
  if (typeof v === 'object') return JSON.stringify(v);
  return String(v);
}
function shortRecordName(v, maxLen=26) {
  let s = String(v ?? '-');
  for (const p of ['necst_otf_', 'necst_rsky_', 'necst_skydip_', 'necst_allan_', 'necst_']) {
    if (s.startsWith(p) && s.length > maxLen) { s = s.slice(p.length); break; }
  }
  if (s.length <= maxLen) return s;
  const head = Math.max(5, Math.floor((maxLen-1)/2));
  const tail = Math.max(5, maxLen-head-1);
  return s.slice(0, head) + '…' + s.slice(-tail);
}
function compactMethod(v, maxLen=28) {
  let s = String(v ?? '-');
  if (!s || s === '-') return '-';
  const map = {
    elapsed_plan_fraction_sanity: 'sanity',
    event_history_inter_item_gap: 'gap',
    event_history_item_key: 'item',
    event_history: 'hist',
    planned_duration: 'planned time',
    scan_block: 'block'
  };
  s = s.split('+').map(p => map[p.trim()] || p.trim()).join('+');
  if (s.length <= maxLen) return s;
  return s.slice(0, Math.max(8, maxLen - 1)) + '…';
}

function degToArcsec(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n * 3600.0 : null;
}
function arcsecText(v, digits=1) {
  const n = Number(v);
  return Number.isFinite(n) ? `${n.toFixed(digits)} arcsec` : '-';
}
function utcText(unixSec) {
  const n = Number(unixSec);
  return Number.isFinite(n) ? new Date(n*1000).toISOString().replace('T',' ').replace(/\\.\\d+Z$/,' UTC') : '-';
}
function timeSyncUtcRow(snapshot, utcUnix, serverTimeUnix=null) {
  const base = utcText(utcUnix);
  const ts = snapshot?.time_sync;
  if (!ts || ts.enabled !== true) return ['UTC', base, ''];
  const status = String(ts.status || '').toLowerCase();
  const label = status === 'ok' ? 'sync' : (status === 'bad' || status === 'warn' ? 'nosync' : 'unknown');
  const role = label === 'sync' ? 'ok' : (label === 'nosync' ? 'critical' : 'warning');
  const checkedAge = ageSinceUnix(ts.checked_at_unix, serverTimeUnix);
  const ageTextValue = Number.isFinite(checkedAge) ? ` / checked ${secText(checkedAge)} ago` : '';
  const summary = String(ts.summary || `time sync: ${label}`) + ageTextValue;
  return ['UTC', `${base}  ${label}`, role, summary];
}
function lstDisplayText(snapshot) {
  const text = snapshot?.display?.lst_hms;
  return isBlank(text) ? '-' : String(text);
}
function nestedGet(obj, paths) {
  for (const path of paths) {
    let cur = obj;
    let ok = true;
    for (const key of path) {
      if (!cur || typeof cur !== 'object' || !(key in cur)) { ok = false; break; }
      cur = cur[key];
    }
    if (ok && cur !== undefined && cur !== null && cur !== '') return cur;
  }
  return undefined;
}
function pad2(n) { return String(Math.trunc(Math.abs(n))).padStart(2, '0'); }
function raHmsText(raDeg) {
  let ra = Number(raDeg);
  if (!Number.isFinite(ra)) return '-';
  ra = ((ra % 360) + 360) % 360;
  const total = ra / 15.0 * 3600.0;
  let h = Math.floor(total / 3600.0);
  let m = Math.floor((total - h*3600.0) / 60.0);
  let sec = total - h*3600.0 - m*60.0;
  sec = Math.round(sec * 10) / 10;
  if (sec >= 60.0) { sec -= 60.0; m += 1; }
  if (m >= 60) { m -= 60; h = (h + 1) % 24; }
  return `${String(h).padStart(2,'0')}:${String(m).padStart(2,'0')}:${sec.toFixed(1).padStart(4,'0')}`;
}
function decDmsText(decDeg) {
  const dec = Number(decDeg);
  if (!Number.isFinite(dec)) return '-';
  const sign = dec < 0 ? '-' : '+';
  const a = Math.abs(dec);
  let d = Math.floor(a);
  let m = Math.floor((a - d) * 60.0);
  let sec = Math.round((a - d - m/60.0) * 3600.0);
  if (sec >= 60) { sec -= 60; m += 1; }
  if (m >= 60) { m -= 60; d += 1; }
  return `${sign}${String(d).padStart(2,'0')}:${String(m).padStart(2,'0')}:${String(sec).padStart(2,'0')}`;
}
function frameLooksRadec(frame) {
  const f = String(frame || '').toLowerCase();
  return f.includes('j2000') || f.includes('radec') || f.includes('ra/dec') || f.includes('icrs') || f.includes('fk5');
}
function frameLooksGalactic(frame) {
  const f = String(frame || '').toLowerCase();
  return f.includes('gal') || f === 'lb' || f.includes('l,b');
}
function radecText(pair, frame='J2000') {
  if (!Array.isArray(pair) || pair.length < 2) return '-';
  const a = Number(pair[0]), b = Number(pair[1]);
  if (!Number.isFinite(a) || !Number.isFinite(b)) return '-';
  return `${raHmsText(a)}, ${decDmsText(b)}`;
}
function galText(pair, frame='galactic') {
  if (!Array.isArray(pair) || pair.length < 2) return '-';
  const a = Number(pair[0]), b = Number(pair[1]);
  if (!Number.isFinite(a) || !Number.isFinite(b)) return '-';
  return `${a.toFixed(4)}°, ${b.toFixed(4)}°`;
}
function displayCoordPair(snapshot, key) {
  const value = snapshot?.display?.[key];
  return pair(value);
}
function targetSkyPair(snapshot) {
  const g = snapshot?.geometry || {};
  return pair(g.target) ? {coord:g.target, frame:coordFrame(g.target, g.frame || '')}
    : pair(g.reference) ? {coord:g.reference, frame:coordFrame(g.reference, g.frame || '')}
    : null;
}
function targetRaDecPair(snapshot) {
  const derived = displayCoordPair(snapshot, 'target_radec_j2000');
  if (derived) return derived;
  const t = targetSkyPair(snapshot); if (!t) return null;
  if (frameLooksRadec(t.frame)) return pair(t.coord);
  return null;
}
function targetGalPair(snapshot) {
  const derived = displayCoordPair(snapshot, 'target_galactic_lb');
  if (derived) return derived;
  const t = targetSkyPair(snapshot); if (!t) return null;
  if (frameLooksGalactic(t.frame)) return pair(t.coord);
  return null;
}
function coordPairText(pair, frame='', unit='deg') {
  if (!Array.isArray(pair) || pair.length < 2) return '-';
  const a = Number(pair[0]), b = Number(pair[1]);
  if (!Number.isFinite(a) || !Number.isFinite(b)) return '-';
  const suffix = frame ? ` ${frame}` : '';
  if (String(unit || '').toLowerCase().includes('arcsec')) return `(${a.toFixed(1)}, ${b.toFixed(1)}) arcsec${suffix}`;
  if (frameLooksRadec(frame)) return radecText([a, b], frame || 'J2000');
  if (frameLooksGalactic(frame)) return galText([a, b], frame || 'galactic');
  return `(${a.toFixed(5)}, ${b.toFixed(5)}) deg${suffix}`;
}
function kv(id, obj, keys) {
  const el = document.getElementById(id); el.innerHTML = '';
  for (const [label, key] of keys) {
    const raw = typeof key === 'function' ? key(obj) : obj?.[key];
    const keyName = typeof key === 'string' ? key : '';
    el.insertAdjacentHTML('beforeend', `<div class=\"k\">${esc(label)}</div><div class=\"v\" title=\"${esc(raw ?? '-')}\">${esc(val(raw, label, keyName))}</div>`);
  }
}
function stateClass(s) { return ['running','finished','error','aborted','cleanup'].includes(String(s||'').toLowerCase()) ? String(s).toLowerCase() : ''; }
function pct(plan) {
  // Observations with known duration provide the percentage of time.
  if (Number.isFinite(plan?.percent)) return Math.max(0, Math.min(100, plan.percent));
  if (Number.isInteger(plan?.index0) && Number.isInteger(plan?.total) && plan.total > 0) {
    const end = Number.isInteger(plan?.index0_end) && plan.index0_end >= plan.index0 ? plan.index0_end : plan.index0;
    return Math.max(0, Math.min(100, 100*(end+1)/plan.total));
  }
  return 0;
}
function pair(v) { if (!Array.isArray(v) || v.length < 2) return null; const x=Number(v[0]), y=Number(v[1]); return Number.isFinite(x)&&Number.isFinite(y) ? [x,y] : null; }
function coordFrame(v, fallback='') { return Array.isArray(v) && v.length >= 3 && v[2] !== undefined && v[2] !== null ? String(v[2]) : fallback; }
function coordText(v, unit='deg', digits=3) {
  const p = pair(v); if (!p) return usableText(v) || '-';
  const frame = coordFrame(v);
  const u = unit || 'deg';
  if (u !== 'arcsec' && frameLooksRadec(frame)) return radecText(p, frame || 'J2000');
  if (u !== 'arcsec' && frameLooksGalactic(frame)) return galText(p, frame || 'galactic');
  const scale = u === 'arcsec' ? 3600 : 1;
  const suffix = u === 'arcsec' ? 'arcsec' : 'deg';
  const d = u === 'arcsec' ? 1 : digits;
  return `(${(p[0]*scale).toFixed(d)}, ${(p[1]*scale).toFixed(d)}) ${suffix}${frame ? ' ' + frame : ''}`;
}
function offsetArcsecText(v, label='') {
  const p = pair(v); if (!p) return '-';
  const frame = coordFrame(v);
  const prefix = label ? label + ' ' : '';
  return `${prefix}(${(p[0]*3600).toFixed(1)}, ${(p[1]*3600).toFixed(1)}) arcsec${frame ? ' ' + frame : ''}`;
}
function azElText(lon, lat, frame='altaz') {
  const x=Number(lon), y=Number(lat); if (!Number.isFinite(x) || !Number.isFinite(y)) return '-';
  const f=String(frame || '').toLowerCase();
  if (f === 'altaz' || f === 'alt-az' || f === 'azel') return `Az ${x.toFixed(4)}°, El ${y.toFixed(4)}°`;
  return `${String(frame || 'coord')} lon ${x.toFixed(4)}°, lat ${y.toFixed(4)}°`;
}
function azUnwrapBadgeHtml(a) {
  if (!a || !a.az_unwrap_enabled) return '';
  const b = Number(a.az_unwrap_branch);
  const raw = Number(a.az_unwrap_raw_az_deg);
  const state = String(a.az_unwrap_state || '');
  const role = !a.az_unwrap_valid ? 'warning' : (b !== 0 ? 'important' : 'muted');
  const main = Number.isFinite(b) ? `unwrap ${b > 0 ? '+' : ''}${b}` : 'unwrap ?';
  const variant = role === 'warning' ? 'warning' : (role === 'important' ? 'brand' : 'neutral');
  const rawBadge = Number.isFinite(raw) && b !== 0 ? `<wa-badge class="nowrap" variant="neutral" appearance="filled-outlined">raw ${raw.toFixed(3)}°</wa-badge>` : '';
  const stateBadge = state && state !== 'ok' ? `<wa-badge class="nowrap" variant="warning" appearance="filled-outlined">${esc(state)}</wa-badge>` : '';
  return `<div class="unwrap-badges"><wa-badge class="nowrap" variant="${variant}" appearance="filled-outlined">${esc(main)}</wa-badge>${rawBadge}${stateBadge}</div>`;
}
function usableText(v) { const t = val(v); return (!t || t === '-' || t === 'None' || t === 'null' || t === 'unknown') ? '' : t; }
function inferTargetFromName(text) {
  const raw = usableText(text);
  if (!raw) return '';
  const toks = raw.split(/[_-]+/).filter(Boolean);
  const skip = new Set(['necst','otf','grid','psw','sky','skydip','rsky','hot','off','on']);
  const kept = toks.filter(t => !skip.has(t.toLowerCase()) && !/^20\\d{6}$/.test(t) && !/^\\d{4,6}$/.test(t));
  return kept.length ? kept.slice(-3).join('_') : '';
}
function displayTarget(snapshot) {
  const g = snapshot?.geometry || {}; const obs = snapshot?.observation || {};
  return usableText(g.target_name) || usableText(obs.target) || inferTargetFromName(obs.record_name) || inferTargetFromName(obs.obs_file) || '-';
}

function isBlank(v) {
  if (v === null || v === undefined || v === '') return true;
  const s = val(v);
  return !s || s === '-' || s === 'None' || s === 'null' || s === 'unknown';
}
function kvSmart(id, rows) {
  const el = document.getElementById(id); el.innerHTML = '';
  for (const row of rows || []) {
    const label = Array.isArray(row) ? row[0] : '-';
    const raw = Array.isArray(row) ? row[1] : row;
    const role = Array.isArray(row) ? (row[2] || '') : '';
    const title = Array.isArray(row) && row.length >= 4 ? row[3] : raw;
    if (role === 'html') {
      el.insertAdjacentHTML('beforeend', `<div class="k">${esc(label)}</div><div class="v" title="${esc(title ?? raw ?? '-')}">${raw ?? '-'}</div>`);
      continue;
    }
    const cls = role ? ` ${role}-pos` : '';
    el.insertAdjacentHTML('beforeend', `<div class="k">${esc(label)}</div><div class="v${cls}" title="${esc(title ?? raw ?? '-')}">${esc(raw ?? '-')}</div>`);
  }
}
function geometryRows(snapshot) {
  const g = snapshot?.geometry || {};
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const mode = String(snapshot?.plan?.mode || g.mode || '').toUpperCase();
  const rows = [];
  rows.push(['kind', g.kind], ['frame', g.frame], ['target name', g.target_name || displayTarget(snapshot)]);
  const off = actualOffsetArcsecFromGeometry(g);
  const offFrame = g.offset_frame || g.frame || '';
  if (off) {
    rows.push([g.cos_correction ? 'map offset actual' : 'map offset', coordPairText(off, offFrame, 'arcsec')]);
    if (g.cos_correction) rows.push(['offset note', 'x is dLon*cos(lat); raw command dLon is not shown here']);
  }
  const geomFrame = g.frame || '';
  const geomUnit = g.unit || 'deg';
  if (g.target !== undefined) {
    const frame = coordFrame(g.target, g.target_frame || geomFrame);
    const unit = g.target_unit || geomUnit;
    const baseLabel = mode === 'OFF' || mode === 'SKY' ? 'OFF/SKY target' : (obsType.includes('grid') ? 'absolute target' : 'target/ON');
    rows.push([baseLabel, coordPairText(pair(g.target), frame, unit)]);
  }
  if (g.reference !== undefined) {
    const frame = coordFrame(g.reference, g.reference_frame || geomFrame);
    const unit = g.reference_unit || geomUnit;
    const baseLabel = mode === 'ON' ? 'ON/ref.' : 'reference';
    rows.push([baseLabel, coordPairText(pair(g.reference), frame, unit)]);
  }
  if (g.start !== undefined || g.stop !== undefined) {
    const sf = coordFrame(g.start, g.start_frame || geomFrame);
    const stf = coordFrame(g.stop, g.stop_frame || geomFrame);
    rows.push(['scan start', coordPairText(pair(g.start), sf, g.start_unit || geomUnit)], ['scan stop', coordPairText(pair(g.stop), stf, g.stop_unit || geomUnit)]);
  }
  if (g.cos_correction !== undefined) rows.push(['cos correction', g.cos_correction]);
  return rows.filter(r => r[1] !== undefined && r[1] !== null && r[1] !== '');
}
function liveCoordPair(snapshot, frameName) {
  const a = snapshot?.antenna || {};
  const f = String(frameName || '').toLowerCase();
  const candidates = [
    [`encoder_${f}_lon_deg`, `encoder_${f}_lat_deg`],
    [`command_${f}_lon_deg`, `command_${f}_lat_deg`],
    [`${f}_lon_deg`, `${f}_lat_deg`],
    [`${f}_l_deg`, `${f}_b_deg`],
    [`encoder_${f}_l_deg`, `encoder_${f}_b_deg`],
    [`command_${f}_l_deg`, `command_${f}_b_deg`]
  ];
  for (const [kx, ky] of candidates) {
    const x = Number(a[kx]); const y = Number(a[ky]);
    if (Number.isFinite(x) && Number.isFinite(y)) return [x, y];
  }
  return null;
}
function offsetReferenceLatitudeDeg(g, mapCtx=null) {
  const candidates = [g?.reference, g?.target, mapCtx?.center];
  for (const c of candidates) {
    const p = pair(c);
    if (p && Number.isFinite(p[1])) return p[1];
  }
  return null;
}
function actualOffsetArcsecFromGeometry(g, mapCtx=null) {
  const off = pair(g?.offset);
  if (!off) return null;
  const unit = String(g?.offset_unit || g?.unit || 'deg').toLowerCase();
  const scale = unit.includes('arcsec') ? 1.0 : 3600.0;
  let x = off[0] * scale;
  let y = off[1] * scale;
  // In NECST grid/pointing specs with cos_correction=true, offset[0] is the
  // longitude-like command delta.  Display the observer-facing tangent-plane X
  // offset, dLon*cos(lat), so a requested -600 arcsec appears as -600 arcsec.
  if (g?.cos_correction) {
    const lat = offsetReferenceLatitudeDeg(g, mapCtx);
    if (Number.isFinite(lat)) x *= Math.cos(lat * Math.PI / 180.0);
  }
  return [x, y];
}
function plannedOffsetFromGeometry(snapshot) {
  const g = snapshot?.geometry || {};
  return actualOffsetArcsecFromGeometry(g);
}
function angularDeltaDegJS(a, b) {
  let d = Number(a) - Number(b);
  if (!Number.isFinite(d)) return NaN;
  d = ((d + 180.0) % 360.0 + 360.0) % 360.0 - 180.0;
  return d;
}
function skyOffsetArcsecFromCenter(target, center) {
  const t = pair(target), c = pair(center);
  if (!t || !c) return null;
  const dx = angularDeltaDegJS(t[0], c[0]) * Math.cos(c[1] * Math.PI / 180.0) * 3600.0;
  const dy = (t[1] - c[1]) * 3600.0;
  return [dx, dy];
}
function sameSkyFrame(a, b) {
  const fa = String(coordFrame(a) || '').toLowerCase();
  const fb = String(coordFrame(b) || '').toLowerCase();
  return !fa || !fb || fa === fb || (frameLooksRadec(fa) && frameLooksRadec(fb)) || (frameLooksGalactic(fa) && frameLooksGalactic(fb));
}
function firstNumeric(obj, paths) {
  const v = nestedGet(obj, paths);
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}
function temperatureCFromAny(value, options={}) {
  if (value === null || value === undefined || value === '') return null;
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  const keyHint = String(options.keyHint || '').toLowerCase();
  const kelvin = options.unit === 'K' || /_k$|temperature_k|in_temperature_k/.test(keyHint);
  // A WeatherMsg field that was never filled often arrives as 0.0.
  // For Kelvin fields, <=100 K is not a plausible ambient value and is
  // treated as missing rather than displayed as -273.1 C or 0.0 C.
  if (kelvin) return n > 100 ? n - 273.15 : null;
  if (options.missingZero && Math.abs(n) < 1e-12) return null;
  // Backward-compatible heuristic for legacy snapshots without explicit units.
  if (n > 170) return n - 273.15;
  return n;
}
function firstPresent(obj, keys) {
  if (!obj || typeof obj !== 'object') return {value: null, key: ''};
  for (const key of keys) {
    if (obj[key] !== undefined && obj[key] !== null && obj[key] !== '') return {value: obj[key], key};
  }
  return {value: null, key: ''};
}
function temperatureCFromKeys(obj, keys, options={}) {
  const got = firstPresent(obj, keys);
  return temperatureCFromAny(got.value, {...options, keyHint: got.key});
}
function humidityPercentFromAny(value) {
  if (value === null || value === undefined || value === '') return null;
  const n = Number(value);
  if (!Number.isFinite(n)) return null;
  // NECST WeatherMsg humidity is defined as a 0--1 fraction.  Some older
  // snapshots used *_percent names while still carrying the same fraction.
  if (n >= 0 && n <= 1.000001) return n * 100.0;
  return n;
}
function weatherRowsForKey(snapshot, key, label) {
  const w = snapshot?.weather || {};
  const base = w[key] || {};
  const rows = [];
  const prefix = label === 'out' ? 'out' : label;
  const temp = temperatureCFromKeys(base, ['temperature_c','temperature_degC','temperature_k','temperature']);
  const hum = humidityPercentFromAny(base.humidity ?? base.relative_humidity ?? base.humidity_percent ?? base.relative_humidity_percent);
  const pres = Number(base.pressure_hpa ?? base.pressure_mbar ?? base.pressure);
  const wind = Number(base.wind_speed_mps ?? base.wind_speed);
  const wdir = Number(base.wind_direction_deg ?? base.wind_direction);
  if (temp !== null) rows.push([`${prefix} temp.`, `${temp.toFixed(1)} °C`, '']);
  if (hum !== null) rows.push([`${prefix} humid.`, `${hum.toFixed(0)} %`, '']);
  if (Number.isFinite(pres)) rows.push([`${prefix} press.`, `${pres.toFixed(1)} hPa`, '']);
  // If a site has no wind sensor, WeatherMsg defaults commonly appear as 0/0.
  // Show that as missing rather than as a real direction.  Real non-zero wind
  // still displays normally.
  if (Number.isFinite(wind) && Math.abs(wind) > 1e-12) {
    rows.push([`${prefix} wind`, Number.isFinite(wdir) ? `${wind.toFixed(1)} m/s @ ${wdir.toFixed(0)}°` : `${wind.toFixed(1)} m/s`, '']);
  } else if (Number.isFinite(wind) || Number.isFinite(wdir)) {
    rows.push([`${prefix} wind`, '-', 'muted']);
  }
  return rows;
}
function optionalWeatherRows(snapshot) {
  const rows = [];
  rows.push(...weatherRowsForKey(snapshot, 'out', 'out'));
  rows.push(...weatherRowsForKey(snapshot, 'in', 'in'));
  if (rows.length) return rows;
  const env = snapshot || {};
  const tempRaw = firstNumeric(env, [['weather','temperature_c'], ['weather','temperature_degC'], ['weather','temperature_k'], ['weather','temperature'], ['environment','temperature_c'], ['environment','temperature_degC'], ['site','temperature_c']]);
  const temp = temperatureCFromAny(tempRaw);
  const inTempRaw = firstNumeric(env, [['weather','in_temperature_c'], ['weather','in_temperature_degC'], ['weather','in_temperature_k'], ['weather','in_temperature'], ['environment','in_temperature_c'], ['environment','in_temperature_degC'], ['site','in_temperature_c']]);
  const inTemp = temperatureCFromAny(inTempRaw, {missingZero: true});
  const hum = humidityPercentFromAny(firstNumeric(env, [['weather','humidity'], ['weather','relative_humidity'], ['weather','humidity_percent'], ['weather','relative_humidity_percent'], ['environment','humidity'], ['environment','relative_humidity'], ['environment','humidity_percent'], ['environment','relative_humidity_percent'], ['site','humidity'], ['site','humidity_percent']]));
  const pres = firstNumeric(env, [['weather','pressure_hpa'], ['weather','pressure_mbar'], ['environment','pressure_hpa'], ['environment','pressure_mbar'], ['site','pressure_hpa']]);
  if (temp !== null) rows.push(['out temp.', `${temp.toFixed(1)} °C`, '']);
  if (inTemp !== null) rows.push(['in temp.', `${inTemp.toFixed(1)} °C`, 'important']);
  if (hum !== null) rows.push(['out humid.', `${hum.toFixed(0)} %`, '']);
  if (pres !== null) rows.push(['out press.', `${pres.toFixed(1)} hPa`, '']);
  return rows;
}
function isOtfScanBlock(snapshot) {
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const act = snapshot?.activity || {};
  const plan = snapshot?.plan || {};
  const geom = snapshot?.geometry || {};
  const drive = String(act.drive_kind || plan.drive_kind || '').toLowerCase();
  const kind = String(geom.kind || '').toLowerCase();
  return obsType === 'otf' && (drive === 'scan_block' || kind === 'scan_block');
}
function trackingExpected(snapshot) {
  const act = snapshot?.activity || {};
  if (act.live_motion_active === false) return false;
  const stage = String(act.motion_stage || act.control_section_kind || '').toLowerCase();
  const phase = String(act.phase || snapshot?.plan?.mode || '').toUpperCase();
  if (phase !== 'ON') return false;
  // In scan_block OTF, progress.integration() intentionally spans the whole
  // block so that data/metadata bookkeeping stays active from initial standby
  // through final sections.  Therefore data_state=integrating is not a promise
  // that the antenna is already on a science line.  The official tracking check
  // is meaningful for the observer warning only during the actual line section.
  if (isOtfScanBlock(snapshot)) return stage === 'line';
  const dataState = String(act.data_state || '').toLowerCase();
  return stage === 'tracking' || stage === 'line' || stage === 'scanning' || dataState === 'integrating';
}
function trackingProblem(snapshot) {
  const a = snapshot?.antenna || {};
  if (!trackingExpected(snapshot)) return null;
  if (!a.tracking_status_available) return 'Tracking status is unavailable while ON line/tracking is expected.';
  if (!a.tracking_ok) {
    const err = degToArcsec(a.tracking_error_deg);
    const age = Number(a.tracking_status_age_sec);
    const errText = Number.isFinite(err) ? `${err.toFixed(1)} arcsec` : 'unknown error';
    const ageText = Number.isFinite(age) ? `, age ${age.toFixed(1)} s` : '';
    return `Tracking is NOT OK during ON ${String(snapshot?.activity?.motion_stage || 'tracking')}: ${errText}${ageText}.`;
  }
  return null;
}
function officialTrackingRows(a, snapshot=null) {
  const expected = trackingExpected(snapshot);
  if (!a || !a.tracking_status_available) {
    return [
      ['Tracking status', expected ? 'unavailable while required' : 'unavailable', expected ? 'warning' : 'muted'],
      ['Tracking error', '-', expected ? 'warning' : 'muted']
    ];
  }
  const err = degToArcsec(a.tracking_error_deg);
  const age = Number(a.tracking_status_age_sec);
  const ok = !!a.tracking_ok;
  const ageText = Number.isFinite(age) ? `, age ${age.toFixed(1)} s` : '';
  const warn = trackingProblem(snapshot);
  if (ok) {
    return [
      ['Tracking status', `OK${ageText}`, 'ok'],
      ['Tracking error', arcsecText(err), 'ok']
    ];
  }
  if (!expected) {
    return [
      ['Tracking status', `not OK${ageText} (not required now)`, 'muted'],
      ['Tracking error', arcsecText(err), 'muted']
    ];
  }
  const rows = [
    ['Tracking status', `not OK${ageText}`, 'warning'],
    ['Tracking error', arcsecText(err), 'warning']
  ];
  if (warn) rows.push(['Tracking warning', warn, 'warning']);
  return rows;
}
function secText(v) {
  const n = Number(v);
  return Number.isFinite(n) ? `${n.toFixed(1)} s` : '-';
}
function ageSinceUnix(unix, serverTimeUnix=null) {
  const t = Number(unix);
  const now = Number(serverTimeUnix);
  if (!Number.isFinite(t) || !Number.isFinite(now)) return null;
  return Math.max(0, now - t);
}
function ageRole(age, warn=2.5, critical=8.0) {
  const n = Number(age);
  if (!Number.isFinite(n)) return 'muted';
  if (n >= critical) return 'critical';
  if (n >= warn) return 'warning';
  return 'ok';
}
function boolText(v, yes='yes', no='no') { return v ? yes : no; }
function shortUidText(v) {
  const s = usableText(v);
  if (!s) return '-';
  return s.length > 30 ? `${s.slice(0, 13)}…${s.slice(-12)}` : s;
}
function fractionPercentText(v) {
  const n = Number(v);
  return Number.isFinite(n) ? `${(100.0 * Math.max(0, Math.min(1, n))).toFixed(1)} %` : '-';
}
function signedArcsecText(deg) {
  const n = Number(deg);
  if (!Number.isFinite(n)) return '-';
  const a = n * 3600.0;
  return `${a >= 0 ? '+' : ''}${a.toFixed(1)} arcsec`;
}
function roleFromBoolOk(ok, available=true) {
  if (!available) return 'muted';
  return ok ? 'ok' : 'warning';
}
function commandQueueRows(snapshot, serverTimeUnix=null) {
  const q = snapshot?.antenna_command_queue || {};
  if (!q || !Object.keys(q).length) return [['status', 'not reported', 'muted'], ['source', 'AntennaCommandQueueStatus unavailable', 'muted']];
  const active = !!q.active;
  const gap = Number(q.publish_gap_sec);
  const tail = Number(q.tail_lead_sec);
  const head = Number(q.head_lead_sec);
  const qlen = Number(q.queue_length);
  const statusRole = q.guard_latched ? 'warning' : (active ? 'ok' : 'muted');
  const gapRole = Number.isFinite(gap) ? ageRole(gap, 1.5, 5.0) : 'muted';
  const leadText = `${secText(head)} / ${secText(tail)}`;
  const leadRole = active && Number.isFinite(tail) && tail < 0.2 ? 'warning' : (active ? 'ok' : 'muted');
  const age = ageSinceUnix(q.publish_time_unix, serverTimeUnix);
  const rows = [
    ['status', active ? 'active' : 'inactive', statusRole],
    ['queue length', Number.isFinite(qlen) ? String(qlen) : '-', active && qlen <= 0 ? 'warning' : ''],
    ['head/tail lead', leadText, leadRole],
    ['publish gap', secText(gap), gapRole],
    ['buffer config', `offset ${secText(q.command_offset_sec)}, max ${secText(q.max_buffer_sec)}`, ''],
    ['generator', q.generator_exhausted ? 'exhausted' : 'running/available', q.generator_exhausted ? 'muted' : 'ok'],
    ['guard', q.guard_latched ? 'latched' : 'clear', q.guard_latched ? 'warning' : 'ok'],
    ['status age', secText(age), ageRole(age, 3.0, 10.0)]
  ];
  if (!isBlank(q.mode)) rows.splice(1, 0, ['mode', q.mode, '']);
  if (!isBlank(q.reason)) rows.push(['reason', q.reason, q.guard_latched ? 'warning' : 'muted']);
  return rows;
}

function shortPathText(v, maxLen=38) {
  const s = String(v ?? '');
  if (!s) return '-';
  if (s.length <= maxLen) return s;
  const parts = s.split('/').filter(Boolean);
  if (parts.length >= 2) {
    const tail = parts.slice(-2).join('/');
    if (tail.length <= maxLen - 2) return '…/' + tail;
  }
  const head = Math.max(6, Math.floor((maxLen - 1) / 3));
  const tail = Math.max(10, maxLen - head - 1);
  return s.slice(0, head) + '…' + s.slice(-tail);
}
function compactSpectrometerTime(v) {
  const s = String(v ?? '');
  if (!s) return '-';
  const m = s.match(/T(\\d\\d:\\d\\d:\\d\\d)(.*)$/);
  if (m) return `${m[1]}${m[2] || ''}`;
  return s.length > 20 ? shortPathText(s, 24) : s;
}

function spectrometerIrigbRow(sp) {
  const raw = String(sp?.latest_time_spectrometer ?? '').trim();
  if (!raw) return ['IRIG-B', 'NO TIMESTAMP', 'critical'];
  return raw.endsWith('GPS') ? ['IRIG-B', 'GPS OK', 'ok'] : ['IRIG-B', 'NO GPS', 'critical'];
}
function chopperRow(snapshot, serverTimeUnix=null) {
  const ch = snapshot?.chopper || {};
  if (!ch || !Object.keys(ch).length) return ['chopper', 'not reported', 'muted'];
  const stateRaw = String(ch.state ?? '').trim().toLowerCase();
  const state = stateRaw || (ch.insert === true ? 'in' : (ch.insert === false ? 'out' : 'unknown'));
  const pos = Number(ch.position);
  const age = ageSinceUnix(ch.time_unix, serverTimeUnix);
  const text = `${state.toUpperCase()}${Number.isFinite(pos) ? ` / pos ${pos}` : ''}${Number.isFinite(age) ? ` / ${secText(age)}` : ''}`;
  return ['chopper', text, state === 'unknown' ? 'warning' : 'important'];
}

function spectrometerRows(snapshot, serverTimeUnix=null) {
  const sp = snapshot?.spectrometer || {};
  if (!sp || !Object.keys(sp).length) {
    return [['status', 'not reported', 'muted'], ['source', 'SpectrometerStatus unavailable', 'muted']];
  }
  const valid = !!sp.valid;
  const acquiring = !!sp.acquiring;
  const recording = !!sp.recorder_active;
  const saving = !!sp.saving_enabled;
  const dumpAge = Number(sp.last_dump_age_sec);
  const pubAge = ageSinceUnix(sp.publish_time_unix, serverTimeUnix);
  const missing = Number(sp.missing_board_count);
  const dumpRole = Number.isFinite(dumpAge) ? ageRole(dumpAge, 1.5, 5.0) : 'muted';
  const rows = [
    ['dump', acquiring ? `recent (${secText(dumpAge)})` : `idle/stale (${secText(dumpAge)})`, valid && acquiring ? dumpRole : (valid ? 'warning' : 'muted')],
    ['rec/save', `${recording ? 'active' : 'off'} / ${saving ? 'allowed' : 'blocked'}`, recording && saving ? 'ok' : (valid ? 'warning' : 'muted')],
    ['streams', `${val(sp.n_streams)} str / ${val(sp.n_boards)} boards`, ''],
    ['missing', Number.isFinite(missing) ? String(missing) : '-', Number.isFinite(missing) && missing > 0 ? 'warning' : 'ok'],
    ['meta', [sp.metadata_position, sp.metadata_id].filter(x => !isBlank(x)).join(' / ') || '-', 'important'],
    ['line', isBlank(sp.line_index) || Number(sp.line_index) < 0 ? '-' : String(sp.line_index), ''],
    ['ch', `TP ${val(sp.tp_range_start)}:${val(sp.tp_range_stop)}; q ${val(sp.qlook_ch_start)}:${val(sp.qlook_ch_stop)}`, ''],
    ['age', secText(pubAge), ageRole(pubAge, 3.0, 10.0)]
  ];
  rows.splice(2, 0, spectrometerIrigbRow(sp));
  if (!isBlank(sp.latest_time_spectrometer)) rows.splice(3, 0, ['clock', compactSpectrometerTime(sp.latest_time_spectrometer), 'muted']);
  if (!isBlank(sp.warning)) rows.push(['warning', sp.warning, 'warning']);
  return rows;
}
function systemTraceRows(snapshot, serverTimeUnix=null) {
  const a = snapshot?.activity || {};
  const ant = snapshot?.antenna || {};
  const q = snapshot?.antenna_command_queue || {};
  const sp = snapshot?.spectrometer || {};
  const sectionAge = ageSinceUnix(a.control_section_publish_time_unix, serverTimeUnix);
  const pointingAge = ageSinceUnix(ant.tracking_status_time_unix, serverTimeUnix);
  const queueAge = ageSinceUnix(q.publish_time_unix, serverTimeUnix);
  const specAge = ageSinceUnix(sp.publish_time_unix, serverTimeUnix);
  const frac = a.control_section_fraction;
  const liveMode = snapshot?.live?.spin_mode || 'file-only/no-ros';
  const liveRole = snapshot?.live?.spin_mode === 'background-executor' ? 'ok' : 'warn';
  const sectionBasis = a.control_status_basis || 'fallback/unknown';
  const sectionFresh = a.control_section_fresh === false ? 'stale' : 'fresh/unknown';
  const sectionFreshRole = a.control_section_fresh === false ? 'warn' : 'ok';
  const sectionId = shortUidText(a.control_section_uid);
  const planSeq = `plan ${val(a.control_section_plan_index)} / seq ${val(a.control_section_sequence_index)}`;
  const durationText = a.control_section_duration_sec !== undefined ? secText(a.control_section_duration_sec) : '-';
  const progressText = fractionPercentText(frac);
  const pointingSource = ant.pointing_basis || (ant.tracking_status_available ? 'legacy tracking' : 'none');
  const ageText = `sec ${secText(sectionAge)} / point ${secText(pointingAge)} / queue ${secText(queueAge)} / spec ${secText(specAge)}`;
  const ages = [sectionAge, pointingAge, queueAge, specAge].filter(x => Number.isFinite(Number(x))).map(Number);
  const maxAge = ages.length ? Math.max(...ages) : null;
  return [
    ['ROS/cache', liveMode, liveRole],
    ['section', `${sectionBasis}; ${sectionFresh}`, sectionFreshRole],
    ['sec id', sectionId, 'muted'],
    ['sec index', planSeq, 'muted'],
    ['dur/prog', `${durationText} / ${progressText}`, Number.isFinite(Number(frac)) ? 'important' : 'muted'],
    ['ages', ageText, ageRole(maxAge, 2.0, 5.0)],
    ['pointing', pointingSource, ant.tracking_status_available ? 'ok' : 'muted']
  ];
}
function positionRows(snapshot, psummary=null, serverTimeUnix=null) {
  const a = snapshot?.antenna || {}; const g = snapshot?.geometry || {};
  const frame = g.offset_frame || g.frame || '';
  const off = plannedOffsetFromGeometry(snapshot);
  const phase = String(snapshot?.activity?.phase || snapshot?.plan?.mode || '').toUpperCase();
  const isCal = phase && phase !== 'ON';
  const utcUnix = Number(snapshot?.time?.updated_at_unix ?? serverTimeUnix);
  const radec = targetRaDecPair(snapshot);
  const gal = targetGalPair(snapshot);
  const rows = [
    ['Encoder Az/El', azElText(a.encoder_lon_deg, a.encoder_lat_deg, a.encoder_frame), 'important'],
    ...(a.az_unwrap_enabled ? [['Az unwrap', azUnwrapBadgeHtml(a), 'html']] : []),
    ['Command Az/El', a.command_valid === true ? azElText(a.command_lon_deg, a.command_lat_deg, a.command_frame) : '-', a.command_valid === true ? '' : 'muted'],
    ...officialTrackingRows(a, snapshot),
    [isCal ? 'calibration now' : (g.cos_correction ? 'map offset actual' : 'map offset'), isCal ? phase : (off ? coordPairText(off, frame, 'arcsec') : '-'), 'important'],
    ['progress item', psummary?.progress || '-', 'important'],
    timeSyncUtcRow(snapshot, utcUnix, serverTimeUnix),
    ['LST', lstDisplayText(snapshot), ''],
    ['Target RA, Dec', radec ? radecText(radec, 'J2000') : '-', ''],
    ['Target L, B', gal ? galText(gal, 'galactic') : '-', '']
  ];
  return rows;
}
function activityRows(snapshot, serverTimeUnix=null) {
  const a = snapshot?.activity || {};
  const d = snapshot?.data || {};
  const g = snapshot?.geometry || {};
  const liveIdle = a.live_motion_active === false;
  const rows = [
    ['phase', liveIdle ? 'IDLE' : a.phase],
    ['drive', liveIdle ? 'idle' : a.drive_kind],
    ['motion', liveIdle ? 'idle' : (a.motion_stage || a.control_section_kind)],
    ['data', a.data_state]
  ];
  if (snapshot?.chopper && Object.keys(snapshot.chopper).length) rows.push(chopperRow(snapshot, serverTimeUnix));
  if (!isBlank(a.control_id)) rows.push(['control id', a.control_id]);
  if (!isBlank(g.current_line_index0) && !isBlank(g.line_total)) rows.push(['control line', `${Number(g.current_line_index0)+1}/${g.line_total}`]);
  if (!isBlank(a.location_context)) rows.push(['location', a.location_context]);
  if (!isBlank(a.description)) rows.push(['description', a.description]);
  const hasExpected = !isBlank(d.expected_metadata_position) || !isBlank(d.expected_metadata_id) || !isBlank(d.expected_metadata_line_index);
  if (hasExpected) {
    if (!isBlank(d.expected_metadata_position)) rows.push(['expected metadata', d.expected_metadata_position, 'important']);
    if (!isBlank(d.expected_metadata_id)) rows.push(['expected id', d.expected_metadata_id]);
    if (!isBlank(d.expected_metadata_line_index)) rows.push(['expected line', d.expected_metadata_line_index]);
  }
  return rows.filter(r => !isBlank(r[1]));
}
function weatherTemperatureRow(base, label) {
  const temp = temperatureCFromKeys(base || {}, ['temperature_c','temperature_degC','temperature_k','temperature'], {missingZero: label === 'in'});
  return temp !== null ? [[`${label} temp.`, `${temp.toFixed(1)} °C`, label === 'in' ? 'important' : '']] : [];
}
function environmentRows(snapshot) {
  const rows = [];
  const w = snapshot?.weather || {};
  rows.push(...weatherRowsForKey(snapshot, 'out', 'out'));
  let inRows = weatherTemperatureRow(w.in || {}, 'in');
  if (!inRows.length) {
    inRows = weatherTemperatureRow({
      temperature_c: w.out?.in_temperature_c ?? w.out?.in_temperature_degC,
      temperature_k: w.out?.in_temperature_k ?? w.out?.in_temperature,
    }, 'in');
  }
  if (inRows.length) rows.push(...inRows);
  else if (rows.length || w.out || w.in) rows.push(['in temp.', '-', 'muted']);
  if (!rows.length) {
    rows.push(...optionalWeatherRows(snapshot));
  }
  if (!rows.length) rows.push(['status', 'weather not reported']);
  return rows;
}
function geomOf(item) { return item && typeof item.geometry === 'object' && item.geometry ? item.geometry : {}; }
function geomContext(g) {
  const out = {};
  for (const key of ['target_name','target','reference','offset','offset_unit','offset_frame','mode','frame','unit','cos_correction']) if (g && g[key] !== undefined) out[key] = g[key];
  return out;
}
function flattenItems(plan) {
  const raw = Array.isArray(plan?.items) ? plan.items : [];
  const out = [];
  for (const item of raw) {
    if (!item || typeof item !== 'object') continue;
    out.push(item);
    const g = geomOf(item);
    if ((g.kind === 'scan_block' || g.kind === 'scan_block_line') && Array.isArray(g.lines)) {
      for (const line of g.lines) {
        if (!line || typeof line !== 'object') continue;
        const child = {...item, geometry: {...geomContext(g), ...line, kind: line.kind || 'scan_block_line', frame: line.frame || g.frame, unit: line.unit || g.unit}, _parent_item_uid: item.item_uid};
        child.item_uid = `${item.item_uid || 'scan_block'}:line:${line.line_index0 ?? out.length}`;
        if (child.index0 === undefined && item.index0 !== undefined) child.index0 = item.index0;
        out.push(child);
      }
    }
  }
  return out;
}
function idxRange(obj) {
  const p = obj || {};
  const s = Number(p.index0); if (!Number.isFinite(s)) return null;
  const e0 = p.index0_end === undefined || p.index0_end === null ? s : Number(p.index0_end);
  const e = Number.isFinite(e0) ? e0 : s;
  return [Math.min(s,e), Math.max(s,e)];
}
function inRange(item, r) { const ir = idxRange(item); return ir && r && ir[0] <= r[1] && ir[1] >= r[0]; }
function doneRanges(events) { return (events||[]).filter(e=>e.event==='plan_item_finished').map(idxRange).filter(Boolean); }
function intOrNull(v) {
  if (v === undefined || v === null || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) ? Math.trunc(n) : null;
}
function liveScanLineState(snapshot) {
  const a = snapshot?.activity || {};
  const g = snapshot?.geometry || {};
  const basis = String(a.control_status_basis || '').toLowerCase();
  const active = a.control_section_active === true;
  const fresh = a.control_section_fresh !== false;
  const authoritative = active && fresh && !['', 'idle', 'future-buffered', 'no-current-section'].includes(basis);
  let sectionLine = intOrNull(a.control_section_line_index);
  if (sectionLine === null && authoritative) sectionLine = intOrNull(g.current_line_index0);
  let progressLine = intOrNull(g.progress_line_index0);
  if (progressLine === null && !authoritative) progressLine = intOrNull(g.current_line_index0);
  const kind = String(a.control_section_kind || a.motion_stage || '').toLowerCase();
  const science = a.control_section_science_line === true;
  const lineActive = science || kind === 'line' || kind === 'scanning';
  return {authoritative, basis, kind, hasLine: sectionLine !== null && sectionLine >= 0, lineIndex: sectionLine, progressLineIndex: progressLine, lineActive};
}

function statusFor(item, snapshot, events) {
  const cur = snapshot?.plan?.item_uid; const parent = item._parent_item_uid; const uid = item.item_uid; const cr = idxRange(snapshot?.plan);
  const lifecycle = String(snapshot?.lifecycle?.state || '').toLowerCase();
  const finalState = ['finished','error','aborted'].includes(lifecycle);
  const liveLine = Number(snapshot?.geometry?.current_line_index0);
  const itemLine = Number(item?.geometry?.line_index0 ?? item?.line_index0);
  for (const ev of events || []) if (ev.event === 'plan_item_finished' && (ev.item_uid === uid || ev.item_uid === parent)) return 'done';
  for (const r of doneRanges(events)) if (inRange(item, r)) return 'done';
  const inActiveBlock = !finalState && cur && parent === cur && Number.isFinite(liveLine) && Number.isFinite(itemLine);
  if (inActiveBlock) {
    const state = liveScanLineState(snapshot);
    if (state.authoritative) {
      if (state.hasLine) {
        if (itemLine < state.lineIndex) return 'done';
        if (itemLine === state.lineIndex) return 'current';
        return 'pending';
      }
      if (state.progressLineIndex !== null) {
        if (itemLine < state.progressLineIndex) return 'done';
        return 'pending';
      }
      return 'pending';
    }
    if (itemLine < liveLine) return 'done';
    if (itemLine === liveLine) return 'current';
    return 'pending';
  }
  if (!finalState && ((cur && (uid === cur || parent === cur)) || inRange(item, cr))) return 'current';
  return 'pending';
}
function sx(x, bounds) { return PLOT.left + (x-bounds.xmin) * (PLOT.right-PLOT.left) / Math.max(1e-9, bounds.xmax-bounds.xmin); }
function sy(y, bounds) { return PLOT.bottom - (y-bounds.ymin) * (PLOT.bottom-PLOT.top) / Math.max(1e-9, bounds.ymax-bounds.ymin); }
const PLOT_COLORS = {done:'#5fd48a', current:'#f5b83d', pending:'#6b7380', encoder:'#6db3ff'};
function colorFor(status) { return status === 'done' ? PLOT_COLORS.done : status === 'current' ? PLOT_COLORS.current : PLOT_COLORS.pending; }
// Side information about the last rendered Plan View (sub-title and the rows under the plot).
let planViewMeta = {sub: '', rows: []};
// Recent encoder positions on the current scan line (data coordinates of the map frame).
const encoderTrail = {key: null, pts: []};
function renderPlanView(snapshot, plan, events, serverTimeUnix=null) {
  const items = flattenItems(plan);
  const kinds = new Set(items.map(it=>geomOf(it).kind));
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const plot = document.getElementById('plotview');
  if (!plot) return;
  planViewMeta = {sub: '', rows: []};
  if (obsType === 'allan') {
    plot.innerHTML = renderTimelineSvg(snapshot, items, events);
    schedulePlanPlotResize();
    return;
  }
  if (kinds.has('skydip_elevation') || obsType.includes('sky')) {
    plot.innerHTML = renderSkydipSvg(snapshot, items, events);
    schedulePlanPlotResize();
    return;
  }
  if ([...kinds].some(k => ['scan_line','scan_block_line','point','grid_point'].includes(k))) {
    plot.innerHTML = renderMapSvg(snapshot, items, events, serverTimeUnix);
    schedulePlanPlotResize();
    return;
  }
  planViewMeta = {sub: 'no plottable geometry', rows: []};
  plot.innerHTML = '<div>No plottable geometry yet.</div>';
  plot.style.removeProperty('--plan-plot-render-w');
  plot.style.removeProperty('--plan-plot-render-h');
}
function itemMode(item) { return String(item?.mode || geomOf(item).mode || '').toUpperCase(); }
function pointKind(item) {
  const mode = itemMode(item);
  const role = String(item?.role || '').toLowerCase();
  if (mode && mode !== 'ON') return mode;
  if (role === 'calibration') return 'CAL';
  return mode || 'POINT';
}
function clipPoint(p, b) {
  const x = Math.max(b.xmin, Math.min(b.xmax, p[0]));
  const y = Math.max(b.ymin, Math.min(b.ymax, p[1]));
  return {p:[x,y], clipped: Math.abs(x-p[0])>1e-9 || Math.abs(y-p[1])>1e-9};
}
function equalAspectBounds(xmin, xmax, ymin, ymax) {
  const innerAspect = (PLOT.right - PLOT.left) / Math.max(1e-9, (PLOT.bottom - PLOT.top));
  let cx = (xmin + xmax) / 2, cy = (ymin + ymax) / 2;
  let w = Math.max(1e-6, xmax - xmin), h = Math.max(1e-6, ymax - ymin);
  const dataAspect = w / h;
  if (dataAspect > innerAspect) h = w / innerAspect;
  else w = h * innerAspect;
  return {xmin: cx - w/2, xmax: cx + w/2, ymin: cy - h/2, ymax: cy + h/2};
}
function paddedBounds(scalePts, fallbackPts) {
  const pts = scalePts.length ? scalePts : fallbackPts;
  let xmin=Math.min(...pts.map(p=>p[0])), xmax=Math.max(...pts.map(p=>p[0])), ymin=Math.min(...pts.map(p=>p[1])), ymax=Math.max(...pts.map(p=>p[1]));
  const data = {dataXmin:xmin, dataXmax:xmax, dataYmin:ymin, dataYmax:ymax};
  const unitSpan = Math.max(Math.abs(xmax-xmin), Math.abs(ymax-ymin));
  const minPad = unitSpan <= 1e-9 ? 0.05 : 0.0;
  const dx=Math.max(minPad, 1e-6, (xmax-xmin)*0.08), dy=Math.max(minPad, 1e-6, (ymax-ymin)*0.08);
  return {...equalAspectBounds(xmin-dx, xmax+dx, ymin-dy, ymax+dy), ...data};
}
function projectFraction(a, b, p) {
  if (!a || !b || !p) return null;
  const vx = b[0] - a[0], vy = b[1] - a[1];
  const den = vx*vx + vy*vy;
  if (den <= 1e-18) return null;
  const t = ((p[0] - a[0]) * vx + (p[1] - a[1]) * vy) / den;
  return Math.max(0, Math.min(1, t));
}
function antennaPoint(snapshot, prefix, requiredFrame) {
  const a = snapshot?.antenna || {};
  if (prefix === 'command' && a.command_valid !== true) return null;
  const x = Number(a[`${prefix}_lon_deg`]);
  const y = Number(a[`${prefix}_lat_deg`]);
  const frame = String(a[`${prefix}_frame`] || '').toLowerCase();
  if (!Number.isFinite(x) || !Number.isFinite(y)) return null;
  if (requiredFrame && frame && frame !== String(requiredFrame).toLowerCase()) return null;
  return [x, y];
}
function pointDisplayLabel(row) {
  const raw = String(row.pointLabel || row.mode || '').toUpperCase();
  const repeat = Number(row.visitTotal || 1) > 1 ? `×${row.visitTotal}` : '';
  if (raw === 'ON' || raw === 'POINT') {
    if (row.status === 'current') return repeat ? `ON now ${repeat}` : 'ON now';
    return '';  // Avoid clutter: grid maps can have many ON points.
  }
  if (!raw || raw === '-') return '';
  if (raw === 'HOT') return '';
  if (row.status === 'current') return `${raw} now${repeat}`;
  return `${raw}${repeat}`;
}
function renderPoint(row, b) {
  const clipped = clipPoint(row.a, b);
  const x = sx(clipped.p[0], b), y = sy(clipped.p[1], b);
  const r = row.status === 'current' ? 6 : 4;
  const label = pointDisplayLabel(row);
  const shape = row.mode === 'ON' || row.mode === 'POINT'
    ? `<circle cx="${x}" cy="${y}" r="${r}" fill="${colorFor(row.status)}" stroke="${row.status==='current'?'var(--bg)':'none'}" stroke-width="2"/>`
    : `<path d="M ${x} ${y-r-2} L ${x+r+2} ${y} L ${x} ${y+r+2} L ${x-r-2} ${y} Z" fill="${colorFor(row.status)}" stroke="var(--bg)" stroke-width="1.5"/>`;
  const suffix = clipped.clipped ? ' (outside)' : '';
  const text = label ? `<text x="${Math.min(PLOT.w-135, x+7)}" y="${Math.max(16, y-6)}" font-size="13" font-weight="700">${esc(label + suffix)}</text>` : '';
  return shape + text;
}

function mapCenterContext(items, obsType) {
  if (!(obsType.includes('grid') || obsType.includes('psw'))) return null;
  for (const item of items || []) {
    const g = geomOf(item); const mode = itemMode(item);
    if (String(mode || '').toUpperCase() === 'ON') {
      const center = pair(g.reference) ? g.reference : (pair(g.target) ? g.target : null);
      if (center) return {center, frame:coordFrame(center, g.frame || '')};
    }
  }
  return null;
}
function pointPlotCoordinate(g, mode, obsType, kind, mapCtx=null) {
  const upper = String(mode || '').toUpperCase();
  const offsetMap = obsType.includes('grid') || obsType.includes('psw');
  if (offsetMap && upper === 'HOT') {
    // HOT is taken at the calibration load / OFF-position sequence, but it is
    // not a sky map position needed by observers.  Do not draw it in Plan View.
    return {xy: null, source: 'hidden_hot'};
  }
  if (offsetMap && (upper === 'ON' || kind === 'grid_point')) {
    const off = actualOffsetArcsecFromGeometry(g, mapCtx);
    if (off) return {xy: off, source: 'offset_arcsec'};
  }
  if (offsetMap && upper !== 'ON' && upper !== '') {
    // Absolute OFF/SKY positions are not reference bases.  Convert target minus
    // ON center into the same map-offset plane when both coordinates are in the
    // same sky frame.  This makes a far OFF appear at the proper clipped edge
    // instead of incorrectly at (0,0).
    if (mapCtx?.center && pair(g.target) && sameSkyFrame(g.target, mapCtx.center)) {
      const offAbs = skyOffsetArcsecFromCenter(g.target, mapCtx.center);
      if (offAbs) return {xy: offAbs, source: 'absolute_target_offset_arcsec'};
    }
    if (pair(g.offset)) {
      const off = actualOffsetArcsecFromGeometry(g, mapCtx);
      if (off) return {xy: off, source: 'offset_arcsec'};
    }
    return {xy: [1.0e9, 0.0], source: 'external_reference'};
  }
  const target = pair(g.target);
  if (target) return {xy: target, source: 'target'};
  const ref = pair(g.reference);
  if (ref) return {xy: ref, source: 'reference'};
  const off = pair(g.offset);
  if (off) return {xy: off, source: 'offset'};
  return {xy: null, source: ''};
}
function collectMapRows(snapshot, items, events) {
  const rows=[]; const allPts=[]; const boundsPts=[];
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const mapCtx = mapCenterContext(items, obsType);
  for (const item of items) {
    const g = geomOf(item); const k=g.kind; const mode = itemMode(item);
    const status = statusFor(item,snapshot,events);
    if (k === 'scan_line' || k === 'scan_block_line') {
      const a=pair(g.start), b=pair(g.stop);
      if (a&&b) {
        rows.push({item,a,b,status,mode:mode || 'ON',kind:k,lineIndex:g.line_index0,frame:g.frame,unit:g.unit,coordSource:'line'});
        allPts.push(a,b);
        if ((mode || 'ON') === 'ON') boundsPts.push(a,b);
      }
    }
    if (k === 'point' || k === 'grid_point') {
      const plotted = pointPlotCoordinate(g, mode, obsType, k, mapCtx);
      const xy = plotted.xy;
      if (xy) {
        const pointLabel = pointKind(item);
        rows.push({item,a:xy,b:null,status,mode:mode || pointLabel,kind:k,pointLabel,frame:g.frame,unit:g.unit,coordSource:plotted.source});
        allPts.push(xy);
        if ((mode || '').toUpperCase() === 'ON' || k === 'grid_point') boundsPts.push(xy);
      }
    }
  }
  return {rows, allPts, boundsPts};
}
function lineRowsFrom(rows) {
  let lineRows = rows.filter(r => r.b && (r.mode === 'ON' || r.mode === ''));
  if (!lineRows.length) lineRows = rows.filter(r => r.b);
  lineRows.sort((a,b)=>(Number(a.lineIndex ?? 0)-Number(b.lineIndex ?? 0)));
  return lineRows;
}
function lineSummary(rows) {
  const lineRows = lineRowsFrom(rows);
  const currentRow = lineRows.find(r => r.status === 'current') || null;
  const currentNo = currentRow ? lineRows.indexOf(currentRow) + 1 : null;
  return {lineRows, currentRow, currentNo, done: lineRows.filter(r=>r.status==='done').length, current: lineRows.filter(r=>r.status==='current').length, remaining: lineRows.filter(r=>r.status==='pending').length, total: lineRows.length};
}
function pointCounts(rows) {
  return {done: rows.filter(r=>r.status==='done').length, current: rows.filter(r=>r.status==='current').length, remaining: rows.filter(r=>r.status==='pending').length, total: rows.length, currentNo: rows.findIndex(r=>r.status==='current') + 1};
}
function pointKey(row) {
  const x = Number(row.a?.[0]), y = Number(row.a?.[1]);
  const mode = String(row.mode || row.pointLabel || '').toUpperCase();
  const src = row.coordSource || '';
  return `${mode}|${src}|${Number.isFinite(x)?x.toFixed(8):'x'}|${Number.isFinite(y)?y.toFixed(8):'y'}`;
}
function aggregatePointRows(pointRows) {
  const groups = new Map();
  for (const row of pointRows) {
    const key = pointKey(row);
    if (!groups.has(key)) groups.set(key, {...row, visitTotal:0, visitDone:0, visitCurrent:0, visitPending:0});
    const g = groups.get(key);
    g.visitTotal += 1;
    if (row.status === 'current') g.visitCurrent += 1;
    else if (row.status === 'done') g.visitDone += 1;
    else g.visitPending += 1;
    // Aggregate color policy for repeated visits at one physical position:
    // orange=current now; green=visited at least once; gray=not yet visited.
    if (g.visitCurrent > 0) g.status = 'current';
    else if (g.visitDone > 0) g.status = 'done';
    else g.status = 'pending';
  }
  return Array.from(groups.values());
}
function uniquePointCount(pointRows) { return aggregatePointRows(pointRows).length; }
function visitPassText(counts, uniqueCount) {
  if (!uniqueCount || uniqueCount <= 0 || counts.total <= uniqueCount) return '';
  const passes = counts.total / uniqueCount;
  const currentOrdinal = Math.max(1, counts.done + Math.max(1, counts.current));
  const currentPass = Math.min(Math.ceil(currentOrdinal / uniqueCount), Math.ceil(passes));
  const passText = Number.isInteger(passes) ? String(passes) : passes.toFixed(1);
  return `; map points=${uniqueCount}; pass≈${currentPass}/${passText}`;
}
function rowsForDrawing(rows) {
  const lineRows = rows.filter(r => r.b);
  const pointRows = rows.filter(r => !r.b);
  return lineRows.concat(aggregatePointRows(pointRows));
}
function gridSequencePath(pointRows, b) {
  const on = pointRows.filter(r => String(r.mode || r.pointLabel || '').toUpperCase()==='ON' || r.kind === 'grid_point');
  if (on.length < 2) return '';
  const pts = on.map(r => `${sx(r.a[0],b)},${sy(r.a[1],b)}`).join(' ');
  return `<polyline points="${pts}" fill="none" stroke="var(--muted)" stroke-width="1.3" opacity="0.45" stroke-dasharray="4 3"/>`;
}
function pointSequencePath(pointRows, b) {
  // Visiting order for plain point-by-point plans (e.g. optical pointing).
  // Kept subtle: the traveled (done) part is a muted green tying it to the
  // "done" dot color; the remaining part is faint neutral. Both are solid
  // (no dash), so neither is mistaken for axisDecorations' dashed "3 3"
  // zero-reference line even where the color is similar.
  if (pointRows.length < 2) return '';
  let out = '';
  for (let i = 0; i < pointRows.length - 1; i++) {
    const p1 = pointRows[i], p2 = pointRows[i + 1];
    const x1 = sx(p1.a[0], b), y1 = sy(p1.a[1], b);
    const x2 = sx(p2.a[0], b), y2 = sy(p2.a[1], b);
    const traveled = p1.status === 'done' && p2.status !== 'pending';
    const stroke = traveled ? PLOT_COLORS.done : 'var(--muted)';
    const opacity = traveled ? 0.45 : 0.25;
    out += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${stroke}" stroke-width="1.2" opacity="${opacity}"/>`;
  }
  return out;
}
function scheduleStep(plan) {
  if (Number.isInteger(plan?.index0) && Number.isInteger(plan?.total) && plan.total > 0) {
    const end = Number.isInteger(plan?.index0_end) && plan.index0_end >= plan.index0 ? plan.index0_end : plan.index0;
    return end > plan.index0 ? `${plan.index0+1}-${end+1}/${plan.total}` : `${plan.index0+1}/${plan.total}`;
  }
  return '-';
}
function observerPlanSummary(snapshot, plan, events) {
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  const rows = collectMapRows(snapshot, flattenItems(plan), events).rows;
  const ls = lineSummary(rows);
  const p = snapshot?.plan || {};
  const geom = snapshot?.geometry || {};
  const pointRows = rows.filter(r => !r.b);
  const onPointRows = pointRows.filter(r => String(r.mode || r.pointLabel || '').toUpperCase() === 'ON' || r.kind === 'grid_point');
  const currentMode = p.mode ?? snapshot?.activity?.phase ?? '-';
  let progress = `step ${scheduleStep(p)}`;
  let basis = 'schedule item';
  let current = currentMode;
  let completed = '-';
  let remaining = '-';
  let total = '-';
  if (ls.total) {
    progress = `OTF line ${ls.currentNo ?? '-'}/${ls.total}`;
    basis = 'ON scan line'; completed = ls.done; remaining = ls.remaining; total = ls.total; current = 'scan line';
  } else if (obsType === 'allan') {
    const c = pointCounts(flattenItems(plan).map(item => ({status: statusFor(item, snapshot, events)})));
    const text = integrationText(snapshot);
    progress = `Allan ${scheduleStep(p)}${text ? ` ${text}` : ''}`;
    completed = c.done; remaining = c.remaining; total = c.total;
  } else if (obsType.includes('sky')) {
    const sky = skydipRowsFrom(snapshot, flattenItems(plan), events);
    const c = pointCounts(sky);
    let skyNo = c.currentNo;
    if (!skyNo && Number.isInteger(p.index0)) skyNo = p.index0 + 1;
    progress = `Skydip step ${skyNo || '-'}/${c.total || '-'}`;
    basis = 'elevation step'; completed = c.done; remaining = c.remaining; total = c.total; current = 'elevation';
  } else if (obsType.includes('grid')) {
    const c = pointCounts(onPointRows.length ? onPointRows : pointRows);
    progress = `Grid ON ${c.currentNo || c.done}/${c.total || '-'}`;
    basis = 'ON grid point'; completed = c.done; remaining = c.remaining; total = c.total; current = currentMode;
  } else if (obsType.includes('psw')) {
    const c = pointCounts(onPointRows.length ? onPointRows : pointRows);
    progress = `PSW ON ${c.currentNo || c.done}/${c.total || '-'}`;
    basis = 'ON target visit'; completed = c.done; remaining = c.remaining; total = c.total; current = currentMode;
  }
  return {progress, basis, current, completed, remaining, total, schedule_step: scheduleStep(p), mode: p.mode ?? '-', role: p.role ?? '-', target: displayTarget(snapshot), label: p.label ?? '-'};
}
function projectionOnLine(a, b, p, bounds) {
  if (!a || !b || !p) return null;
  const vx = b[0] - a[0], vy = b[1] - a[1];
  const den = vx*vx + vy*vy;
  if (den <= 1e-18) return null;
  const t = ((p[0] - a[0]) * vx + (p[1] - a[1]) * vy) / den;
  const cx = a[0] + t*vx, cy = a[1] + t*vy;
  const dist = Math.hypot(p[0]-cx, p[1]-cy);
  const lineLen = Math.sqrt(den);
  const mapScale = Math.max(Math.abs(bounds.xmax-bounds.xmin), Math.abs(bounds.ymax-bounds.ymin), 1e-9);
  const reliable = t >= -0.08 && t <= 1.08 && dist <= Math.max(0.18*lineLen, 0.025*mapScale);
  return {t: Math.max(0, Math.min(1, t)), rawT: t, dist, reliable};
}
function pointInsideBounds(p, bounds, margin=0.02) {
  if (!p) return false;
  const dx = (bounds.xmax-bounds.xmin)*margin, dy = (bounds.ymax-bounds.ymin)*margin;
  return p[0] >= bounds.xmin-dx && p[0] <= bounds.xmax+dx && p[1] >= bounds.ymin-dy && p[1] <= bounds.ymax+dy;
}
function median(xs) {
  const a = xs.filter(x=>Number.isFinite(x) && x > 0).sort((a,b)=>a-b);
  if (!a.length) return null;
  const m = Math.floor(a.length/2);
  return a.length % 2 ? a[m] : 0.5*(a[m-1]+a[m]);
}
const lineMotionClock = {key:null, start:null, source:null};
function lineMotionKey(snapshot, row) {
  const rec = snapshot?.observation?.record_name || '';
  const uid = snapshot?.plan?.item_uid || row?.item?.item_uid || '';
  const line = snapshot?.geometry?.current_line_index0 ?? row?.lineIndex ?? '';
  const id = snapshot?.data?.expected_metadata_id ?? snapshot?.plan?.obs_id ?? '';
  const sectionUid = snapshot?.activity?.control_section_uid || '';
  const ctrl = snapshot?.live?.control || {};
  const ctrlId = ctrl.id || snapshot?.activity?.control_id || '';
  return `${rec}|${uid}|${line}|${id}|${ctrlId}|${sectionUid}`;
}
function isActualLineMotion(snapshot) {
  if (snapshot?.activity?.live_motion_active !== true) return false;
  // Test/debug invariant: motion_stage=line means the line/scanning section is active.
  const drive = String(snapshot?.activity?.drive_kind || snapshot?.plan?.drive_kind || '').toLowerCase();
  const stage = String(snapshot?.activity?.motion_stage || '').toLowerCase();
  if (!(drive.includes('scan') || drive.includes('block'))) return false;
  // In scan_block mode the dashboard used to start line progress during
  // standby/accelerate/decelerate because integration can already be active.
  // Only the explicit line section should advance the marker on the map.
  return stage === 'line' || stage === 'scanning';
}
function currentLineIndex(snapshot, row) {
  const line = Number(snapshot?.geometry?.current_line_index0 ?? row?.lineIndex);
  return Number.isFinite(line) ? line : null;
}
function lineExpectedDurationSec(row) {
  if (!row?.a || !row?.b) return null;
  const speed = Number(row?.item?.geometry?.speed_deg_per_sec ?? row?.speed_deg_per_sec);
  if (!Number.isFinite(speed) || speed <= 0) return null;
  const length = Math.hypot(row.b[0]-row.a[0], row.b[1]-row.a[1]);
  if (!Number.isFinite(length) || length <= 0) return null;
  return length / speed;
}
function controlLineStartedAt(snapshot, row) {
  const ctrl = snapshot?.live?.control || {};
  const ctrlStage = String(ctrl.section_kind || snapshot?.activity?.control_section_kind || snapshot?.activity?.motion_stage || '').toLowerCase();
  if (!(ctrlStage === 'line' || ctrlStage === 'scanning')) return null;
  const wantedLine = currentLineIndex(snapshot, row);
  const ctrlLine = Number(ctrl.line_index ?? snapshot?.geometry?.current_line_index0);
  if (wantedLine !== null && Number.isFinite(ctrlLine) && ctrlLine !== wantedLine) return null;
  const t = Number(ctrl.time_unix);
  return Number.isFinite(t) ? t : null;
}
function lastMatchedLineDriveStartedAt(events, snapshot, row) {
  let t = null;
  const wantedLine = currentLineIndex(snapshot, row);
  const scanBlock = isOtfScanBlock(snapshot);
  for (const ev of events || []) {
    if (!ev || ev.event !== 'drive_started') continue;
    const drive = String(ev.drive_kind || '').toLowerCase();
    const stage = String(ev.motion_stage || '').toLowerCase();
    if (!(drive.includes('scan') || drive.includes('block'))) continue;
    if (!(stage === 'line' || stage === 'scanning')) continue;
    const evLine = Number(ev.line_index ?? ev.line_index0 ?? ev.current_line_index0);
    // A scan_block line event without a line index is ambiguous.  Reusing it
    // for a later line makes the browser timer jump to 98% at line start.
    if (scanBlock && wantedLine !== null) {
      if (!Number.isFinite(evLine) || evLine !== wantedLine) continue;
    }
    const et = Number(ev.time_unix);
    if (Number.isFinite(et)) t = et;
  }
  return t;
}
function currentLineMotionProgress(snapshot, row, serverTimeUnix, events=null) {
  if (!row) return null;
  const stage = String(snapshot?.activity?.motion_stage || '-');
  const now = Number.isFinite(serverTimeUnix) ? serverTimeUnix : Date.now()/1000;
  const key = lineMotionKey(snapshot, row);
  if (!isActualLineMotion(snapshot)) {
    if (lineMotionClock.key !== key) { lineMotionClock.key = key; lineMotionClock.start = null; lineMotionClock.source = null; }
    return {fraction:null, waiting:true, stage, label:`line not started (${stage})`};
  }
  const statusFraction = Number(snapshot?.activity?.control_section_fraction);
  const statusSource = snapshot?.activity?.control_status_basis || 'section-status';
  if (Number.isFinite(statusFraction)) {
    const fraction = Math.max(0, Math.min(1, statusFraction));
    return {fraction, rawFraction:statusFraction, waiting:false, stage, source:statusSource, label:`Command ${(100*fraction).toFixed(0)}%`};
  }
  const controlStart = controlLineStartedAt(snapshot, row);
  const eventStart = controlStart ?? lastMatchedLineDriveStartedAt(events, snapshot, row);
  const startSource = controlStart !== null ? 'control-status-fallback' : (eventStart !== null ? 'matched-event-fallback' : 'browser-observed-fallback');
  if (lineMotionClock.key !== key || lineMotionClock.start === null) {
    lineMotionClock.key = key;
    lineMotionClock.start = eventStart ?? now;
    lineMotionClock.source = startSource;
  } else if (eventStart !== null && Math.abs(lineMotionClock.start - eventStart) > 0.2) {
    lineMotionClock.start = eventStart;
    lineMotionClock.source = startSource;
  }
  const duration = lineExpectedDurationSec(row);
  if (!duration) return {fraction:null, waiting:false, stage, label:'line section active; duration unknown'};
  const raw = (now - lineMotionClock.start) / duration;
  const fraction = Math.max(0, Math.min(0.98, raw));
  return {fraction, rawFraction:raw, waiting:false, stage, duration, source:lineMotionClock.source, label:`Line ${(100*fraction).toFixed(0)}% (fallback)`};
}
function pointAtFraction(a, b, t) { return [a[0] + (b[0]-a[0])*t, a[1] + (b[1]-a[1])*t]; }
function renderNowMarker(row, p, b, label) {
  if (!row || !p) return '';
  const x=sx(p[0],b), y=sy(p[1],b);
  const lx = Math.min(PLOT.right-110, x+9);
  return `<g><circle cx="${x}" cy="${y}" r="6" fill="${PLOT_COLORS.current}" stroke="var(--bg)" stroke-width="2"/><circle cx="${x}" cy="${y}" r="2" fill="var(--bg)"/><text x="${lx}" y="${Math.max(PLOT.top+14, y-10)}" font-size="13" font-weight="700" style="fill:${PLOT_COLORS.current}">${esc(label)}</text></g>`;
}
function mapAxisLabels(rows) {
  const offsetBasis = rows.some(r => r.coordSource === 'offset_arcsec' || (r.coordSource === 'offset' && (String(r.mode || '').toUpperCase() === 'ON' || r.kind === 'grid_point')));
  if (offsetBasis) {
    const r = rows.find(x=>x.coordSource === 'offset_arcsec' || x.coordSource === 'offset') || rows[0] || {};
    const frame = r.frame || 'map';
    if (frameLooksRadec(frame)) return {x:'\u0394RA cos \u03b4 [arcsec]', y:'\u0394Dec [arcsec]', unit:'arcsec', frame, offsets:true};
    if (frameLooksGalactic(frame)) return {x:'\u0394l cos b [arcsec]', y:'\u0394b [arcsec]', unit:'arcsec', frame, offsets:true};
    return {x:`map offset x [arcsec] (${frame})`, y:`map offset y [arcsec] (${frame})`, unit:'arcsec', frame, offsets:true};
  }
  const r = rows.find(x=>x.frame) || rows[0] || {};
  const frame = r.frame || 'map'; const unit = r.unit || 'deg';
  if (frameLooksRadec(frame)) return {x:`RA [${unit}]`, y:`Dec [${unit}]`, unit, frame};
  if (frameLooksGalactic(frame)) return {x:`Galactic l [${unit}]`, y:`Galactic b [${unit}]`, unit, frame};
  return {x:`${frame} x [${unit}]`, y:`${frame} y [${unit}]`, unit, frame};
}
function fmtAxisNumber(v, axes, digits=null) {
  if (!Number.isFinite(v)) return '-';
  if (axes?.unit === 'arcsec') {
    const t = v.toFixed(0);
    return v > 0.5 ? '+' + t : (Math.abs(v) < 0.5 ? '0' : t.replace('-', '\u2212'));
  }
  return v.toFixed(digits === null ? 3 : digits).replace('-', '\u2212');
}
function niceTicks(lo, hi, target=6) {
  const span = hi - lo;
  if (!(span > 0) || !Number.isFinite(span)) return {ticks: [], step: 1};
  const raw = span / target;
  const pow = Math.pow(10, Math.floor(Math.log10(raw)));
  const m = raw / pow;
  const step = (m < 1.5 ? 1 : m < 3.5 ? 2 : m < 7.5 ? 5 : 10) * pow;
  const ticks = [];
  for (let v = Math.ceil(lo / step - 1e-9) * step; v <= hi + step * 1e-9; v += step) ticks.push(Math.abs(v) < step * 1e-9 ? 0 : v);
  return {ticks, step};
}
function tickDigits(step) { return Math.max(0, Math.min(6, -Math.floor(Math.log10(step) + 1e-9))); }
function axisDecorations(b, axes) {
  let out = '';
  const xt = niceTicks(b.xmin, b.xmax), yt = niceTicks(b.ymin, b.ymax);
  const xd = tickDigits(xt.step), yd = tickDigits(yt.step);
  for (const v of xt.ticks) {
    const x = sx(v, b);
    out += `<line x1="${x}" y1="${PLOT.top}" x2="${x}" y2="${PLOT.bottom}" stroke="var(--muted)" opacity="${v === 0 ? 0.30 : 0.14}"${v === 0 ? ' stroke-dasharray="3 3"' : ''}/>`;
    out += `<text class="plot-note" text-anchor="middle" x="${x}" y="${PLOT.bottom+18}">${esc(fmtAxisNumber(v, axes, xd))}</text>`;
  }
  for (const v of yt.ticks) {
    const y = sy(v, b);
    out += `<line x1="${PLOT.left}" y1="${y}" x2="${PLOT.right}" y2="${y}" stroke="var(--muted)" opacity="${v === 0 ? 0.30 : 0.14}"${v === 0 ? ' stroke-dasharray="3 3"' : ''}/>`;
    out += `<text class="plot-note" text-anchor="end" x="${PLOT.left-8}" y="${y+4}">${esc(fmtAxisNumber(v, axes, yd))}</text>`;
  }
  return out;
}
function arrowHead(x1, y1, x2, y2, color, size=7, opacity=0.95) {
  const dx = x2 - x1, dy = y2 - y1, len = Math.hypot(dx, dy);
  if (!(len > 1e-6)) return '';
  const ux = dx / len, uy = dy / len;
  const bx = x2 - ux * size, by = y2 - uy * size;
  return `<polygon points="${x2},${y2} ${bx - uy * size * 0.55},${by + ux * size * 0.55} ${bx + uy * size * 0.55},${by - ux * size * 0.55}" fill="${color}" opacity="${opacity}"/>`;
}
function medianOf(xs) {
  const a = xs.filter(Number.isFinite).sort((p, q) => p - q);
  if (!a.length) return null;
  const m = Math.floor(a.length / 2);
  return a.length % 2 ? a[m] : 0.5 * (a[m - 1] + a[m]);
}
function scanSummaryRows(ls, axes) {
  const rows = [];
  const lr = ls.lineRows || [];
  if (!lr.length) return rows;
  const ref = ls.currentRow || lr[0];
  const digits = axes?.unit === 'arcsec' ? 0 : 3;
  const f = (p) => `(${fmtAxisNumber(p[0], axes, digits)}, ${fmtAxisNumber(p[1], axes, digits)})`;
  let zig = '';
  if (lr.length >= 3) {
    const d = lr.slice(0, 4).map(r => Math.sign(r.b[0] - r.a[0]) || Math.sign(r.b[1] - r.a[1]));
    let alt = true;
    for (let i = 1; i < d.length; i++) if (!(d[i] !== 0 && d[i] === -d[i - 1])) alt = false;
    zig = alt ? ' \u00b7 boustrophedon' : ' \u00b7 one-way';
  }
  rows.push(['Scan', `${f(ref.a)} \u2192 ${f(ref.b)} ${axes?.unit || ''}${zig}`.trim()]);
  let spacing = null;
  if (lr.length >= 2) {
    const horizontal = Math.abs(ref.b[0] - ref.a[0]) >= Math.abs(ref.b[1] - ref.a[1]);
    const k = horizontal ? 1 : 0;
    spacing = medianOf(lr.slice(1).map((r, i) => Math.abs(r.a[k] - lr[i].a[k])).filter(x => x > 1e-12));
  }
  rows.push(['Lines', `${lr.length} planned${spacing ? ` \u00b7 ${axes?.unit === 'arcsec' ? spacing.toFixed(1) : spacing.toPrecision(3)} ${axes?.unit || ''} spacing` : ''}`]);
  return rows;
}
function renderMapSvg(snapshot, items, events, serverTimeUnix=null) {
  const collected = collectMapRows(snapshot, items, events);
  const rows = collected.rows; const allPts = collected.allPts; const boundsPts = collected.boundsPts;
  if (!allPts.length) return '<div>No numeric geometry. This is normal for target-name-only observations.</div>';
  const obsType = String(snapshot?.observation?.type || '').toLowerCase();
  let b=paddedBounds(boundsPts, allPts);
  const ls = lineSummary(rows);
  const currentRow = ls.currentRow;
  const rowFrame = currentRow?.frame || rows.find(r=>r.frame)?.frame || '';
  const cmd = antennaPoint(snapshot, 'command', rowFrame);
  const enc = antennaPoint(snapshot, 'encoder', rowFrame);
  const tel = enc || cmd;
  const proj = currentRow && tel ? projectionOnLine(currentRow.a, currentRow.b, tel, b) : null;
  const telescopeCanOverlay = Boolean(proj?.reliable && pointInsideBounds(tel, b, 0.03));
  const lineProgress = currentRow ? currentLineMotionProgress(snapshot, currentRow, serverTimeUnix, events) : null;
  let nowPoint = null, nowLabel = '';
  if (currentRow && telescopeCanOverlay) {
    nowPoint = tel; nowLabel = `Telescope ${(100*proj.t).toFixed(0)}%`;
  } else if (currentRow && lineProgress && Number.isFinite(lineProgress.fraction)) {
    nowPoint = pointAtFraction(currentRow.a, currentRow.b, lineProgress.fraction);
    nowLabel = lineProgress.label;
  }
  const axes = mapAxisLabels(rows);
  const pointRows = rows.filter(r=>!r.b);
  const onRows = pointRows.filter(r=>String(r.mode || r.pointLabel || '').toUpperCase()==='ON' || r.kind === 'grid_point');
  const drawRows = rowsForDrawing(rows).sort((a,b)=>({pending:0,done:1,current:2}[a.status]-{pending:0,done:1,current:2}[b.status]));
  const sequencePath = obsType.includes('grid')
    ? gridSequencePath(onRows, b)
    : (obsType.includes('opticalpointing') && !ls.total && pointRows.length >= 2
      ? pointSequencePath(pointRows, b)
      : '');
  // Direction arrow heads: every line when there are few, otherwise a thinned subset (+ the current line).
  const lineCount = drawRows.filter(r => r.b).length;
  const arrowEvery = Math.max(1, Math.ceil(lineCount / 30));
  const lineOrder = new Map(lineRowsFrom(rows).map((r, i) => [r, i]));
  const lineEls = drawRows.map(r => {
    if (!r.b) return renderPoint(r,b);
    const x1=sx(r.a[0],b), y1=sy(r.a[1],b), x2=sx(r.b[0],b), y2=sy(r.b[1],b);
    const color = colorFor(r.status);
    const showArrow = r.status === 'current' || ((lineOrder.get(r) ?? 0) % arrowEvery === 0);
    const head = showArrow ? arrowHead(x1, y1, x2, y2, color, r.status === 'current' ? 10 : 7, r.status==='pending'?0.7:0.95) : '';
    return `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="${color}" stroke-width="${r.status==='current'?3.5:2}" opacity="${r.status==='pending'?0.7:0.95}"/>${head}`;
  }).join('');
  // Encoder trace: recent encoder positions on the current line (only when the
  // encoder frame matches the map frame, i.e. when the telescope marker is drawn).
  let trailEls = '';
  if (currentRow && telescopeCanOverlay && enc) {
    const trailKey = lineMotionKey(snapshot, currentRow);
    if (encoderTrail.key !== trailKey) { encoderTrail.key = trailKey; encoderTrail.pts = []; }
    const last = encoderTrail.pts[encoderTrail.pts.length - 1];
    if (!last || Math.hypot(last[0]-enc[0], last[1]-enc[1]) > 1e-9) encoderTrail.pts.push([enc[0], enc[1]]);
    if (encoderTrail.pts.length > 400) encoderTrail.pts.splice(0, encoderTrail.pts.length - 400);
  } else if (!currentRow) {
    encoderTrail.key = null; encoderTrail.pts = [];
  }
  if (currentRow && encoderTrail.pts.length >= 2 && encoderTrail.key === lineMotionKey(snapshot, currentRow)) {
    trailEls = `<polyline points="${encoderTrail.pts.map(p => `${sx(p[0],b).toFixed(1)},${sy(p[1],b).toFixed(1)}`).join(' ')}" fill="none" stroke="${PLOT_COLORS.encoder}" stroke-width="1.6" stroke-linejoin="round" opacity="0.95"/>`;
  }
  const liveEls = nowPoint ? renderNowMarker(currentRow, nowPoint, b, nowLabel) : '';
  let countText = '', note = '';
  if (ls.total) {
    countText = `OTF ${ls.done}/${ls.total} done, cur ${ls.current}, rem ${ls.remaining}`;
    if (nowPoint && telescopeCanOverlay) note = 'marker: live antenna on current line';
    else if (nowPoint) {
      // Backward-compatible test/debug marker: Line marker uses ${lineProgress?.source || 'browser'} line timer.
      const src = String(lineProgress?.source || 'browser');
      if (src === 'current-time' || src === 'section-status') note = `marker: section status (${src})`;
      else note = `marker: ${src} timer`;
    }
    else if (lineProgress?.waiting) note = `marker waits: ${lineProgress.stage}`;
    else {
      const state = liveScanLineState(snapshot);
      if (state.authoritative && !state.lineActive) note = `no marker: ${state.kind || state.basis}`;
      else note = 'no reliable line marker';
    }
  } else if (obsType.includes('grid')) {
    const basisRows = onRows.length ? onRows : pointRows;
    const c = pointCounts(basisRows); const u = uniquePointCount(basisRows);
    countText = `Grid ON ${c.done}/${c.total} done, cur ${c.current}, rem ${c.remaining}${visitPassText(c,u)}`;
    note = 'ON-basis; dashed line = planned ON order';
  } else if (obsType.includes('psw')) {
    const basisRows = onRows.length ? onRows : pointRows;
    const c = pointCounts(basisRows); const u = uniquePointCount(basisRows);
    countText = `PSW ON ${c.done}/${c.total} done, cur ${c.current}, rem ${c.remaining}${visitPassText(c,u)}`;
    note = 'ON-basis; OFF/HOT/SKY are labels';
  } else {
    const c = pointCounts(pointRows);
    countText = `Point ${c.done}/${c.total} done, cur ${c.current}, rem ${c.remaining}`;
    note = 'orange=current; HOT hidden';
  }
  const metaRows = [];
  metaRows.push(...scanSummaryRows(ls, axes));
  metaRows.push(['Progress', countText]);
  if (note) metaRows.push(['Marker', note]);
  // Equal pixel scale is a true 1:1 on the sky only for offsets (\u0394RA cos \u03b4).
  // Absolute RA/l degrees are not scaled by cos \u03b4 / cos b, so say so.
  const absoluteLon = !axes.offsets && (frameLooksRadec(axes.frame || '') || frameLooksGalactic(axes.frame || ''));
  const scaleNote = axes.offsets ? '1:1' : (absoluteLon ? `equal deg scale (no cos ${frameLooksGalactic(axes.frame || '') ? 'b' : '\u03b4'})` : 'equal scale');
  planViewMeta = {sub: `${axes.offsets ? (axes.frame + ' offsets') : (axes.frame || 'map')} \u00b7 ${scaleNote}`, rows: metaRows};
  return `<svg width="${PLOT.w}" height="${PLOT.h}" viewBox="0 0 ${PLOT.w} ${PLOT.h}" role="img" aria-label="Plan view" preserveAspectRatio="xMidYMid meet"><rect x="${PLOT.left}" y="${PLOT.top}" width="${PLOT.right-PLOT.left}" height="${PLOT.bottom-PLOT.top}" fill="none" stroke="var(--necst-border)"/>${axisDecorations(b, axes)}<text class="axis-label" text-anchor="middle" x="${(PLOT.left+PLOT.right)/2}" y="${PLOT.bottom+42}">${esc(axes.x)}</text><text class="axis-label" text-anchor="middle" transform="translate(16 ${(PLOT.top+PLOT.bottom)/2}) rotate(-90)">${esc(axes.y)}</text>${sequencePath}${lineEls}${trailEls}${liveEls}</svg>`;
}
function skydipRowsFrom(snapshot, items, events) {
  const rows=[];
  for (let i=0; i<items.length; i++) {
    const g=geomOf(items[i]);
    let el = Number(g.el_deg ?? g.target_el_deg ?? g.elevation_deg);
    const t=pair(g.target);
    if (!Number.isFinite(el) && t) el=t[1];
    if (Number.isFinite(el)) rows.push({x:i+1,y:el,status:statusFor(items[i],snapshot,events), label:itemMode(items[i]) || String(items[i]?.mode || '')});
  }
  return rows;
}
function mmss(sec) {
  const n = Math.max(0, Math.round(Number(sec) || 0));
  return `${Math.floor(n / 60)}:${String(n % 60).padStart(2, '0')}`;
}
function integrationText(snapshot) {
  const a = snapshot?.activity || {};
  const done = a.integration_elapsed_sec, total = a.integ_time_sec;
  if (a.data_state !== 'integrating' || !Number.isFinite(done) || !Number.isFinite(total)) return '';
  return `${mmss(done)} / ${mmss(total)}`;
}
function renderTimelineSvg(snapshot, items, events) {
  // One row per plan item; the bar shows how much of its integration is done.
  if (!items.length) return '<div>No plan yet.</div>';
  const act = snapshot?.activity || {};
  const x0 = 24, width = PLOT.w - 48, rowH = 86;
  const rows = items.map((item, i) => {
    const status = statusFor(item, snapshot, events);
    const total = Number(item.integration_sec) || 0;
    const integrating = status === 'current' && act.data_state === 'integrating';
    const doneSec = status === 'done' ? total : (integrating ? Math.min(total, Number(act.integration_elapsed_sec) || 0) : 0);
    const frac = total > 0 ? doneSec / total : 0;
    const y = 30 + i * rowH;
    const state = status === 'done' ? 'done' : (integrating ? `${mmss(doneSec)} / ${mmss(total)}` : (status === 'current' ? 'preparing' : mmss(total)));
    const role = item.role === 'main' ? 'continuous' : 'calibration';
    return `<text x="${x0}" y="${y}" font-size="17" font-weight="700">${esc(itemMode(item))} <tspan font-size="13" font-weight="400" fill="var(--muted)">${esc(role)}</tspan></text>`
      + `<text x="${x0 + width}" y="${y}" font-size="15" text-anchor="end" style="fill:${status === 'pending' ? 'var(--muted)' : colorFor(status)}">${esc(state)}</text>`
      + `<rect x="${x0}" y="${y + 12}" width="${width}" height="16" rx="4" fill="var(--necst-border)"/>`
      + `<rect x="${x0}" y="${y + 12}" width="${width * frac}" height="16" rx="4" fill="${colorFor(status)}"/>`;
  }).join('');
  const g = geomOf(items[0]);
  const height = 30 + items.length * rowH;
  planViewMeta = {sub: 'measurement steps', rows: [
    ['Direction', `Az ${Number(g.az_deg).toFixed(3)}\u00b0, El ${Number(g.el_deg).toFixed(3)}\u00b0 (fixed)`],
  ]};
  return `<svg width="${PLOT.w}" height="${height}" viewBox="0 0 ${PLOT.w} ${height}" role="img" aria-label="Measurement steps" preserveAspectRatio="xMidYMin meet">${rows}</svg>`;
}
function renderSkydipSvg(snapshot, items, events) {
  const rows=skydipRowsFrom(snapshot, items, events);
  if (!rows.length) return '<div>No skydip elevation geometry. Skydip plot needs elevation values in plan geometry.</div>';
  const ymin0=Math.min(...rows.map(r=>r.y)), ymax0=Math.max(...rows.map(r=>r.y));
  const xmin=1, xmax=Math.max(1, rows.length);
  const span=Math.max(1e-6, Math.abs(ymax0-ymin0));
  const ymin=ymin0 - Math.max(2, 0.08*span), ymax=ymax0 + Math.max(2, 0.08*span);
  const b={xmin:xmin-0.5, xmax:xmax+0.5, ymin, ymax};
  const poly = rows.map(r=>`${sx(r.x,b)},${sy(r.y,b)}`).join(' ');
  let grid = '';
  const ticks = 5;
  for (let i=0; i<ticks; i++) {
    const yv = ymin0 + (ymax0-ymin0) * (ticks===1 ? 0 : i/(ticks-1));
    const yy = sy(yv,b);
    grid += `<line x1="${PLOT.left}" y1="${yy}" x2="${PLOT.right}" y2="${yy}" stroke="var(--muted)" opacity="0.22" stroke-dasharray="3 4"/>`;
    grid += `<text class="plot-note" text-anchor="end" x="${PLOT.left-9}" y="${yy+4}">${esc(yv.toFixed(1))}</text>`;
  }
  const pts = rows.map(r=>{
    const x=sx(r.x,b), y=sy(r.y,b);
    const mode=String(r.label || '').toUpperCase();
    const label = mode === 'HOT' ? 'HOT/load' : (r.status==='current' ? `${mode || 'SKY'} now` : '');
    const text = label ? `<text x="${Math.min(PLOT.w-125, x+8)}" y="${Math.max(18, y-10)}" font-size="13" font-weight="700">${esc(label)}</text>` : '';
    return `<circle cx="${x}" cy="${y}" r="${r.status==='current'?6:4}" fill="${colorFor(r.status)}" stroke="${r.status==='current'?'var(--bg)':'none'}" stroke-width="2"/>${text}`;
  }).join('');
  const c = pointCounts(rows);
  const cur = rows.find(r=>r.status==='current');
  const curText = cur ? `Current elevation ${cur.y.toFixed(1)} deg at step ${cur.x}/${rows.length}` : `Elevation sequence ${rows.length} steps`;
  planViewMeta = {sub: 'elevation vs sequence step', rows: [['Progress', `Skydip ${c.done}/${c.total} done, cur ${c.current}, rem ${c.remaining}: ${curText}`], ['Note', 'HOT/load labelled when present']]};
  return `<svg width="${PLOT.w}" height="${PLOT.h}" viewBox="0 0 ${PLOT.w} ${PLOT.h}" role="img" aria-label="Skydip plan view" preserveAspectRatio="xMidYMid meet"><rect x="${PLOT.left}" y="${PLOT.top}" width="${PLOT.right-PLOT.left}" height="${PLOT.bottom-PLOT.top}" fill="none" stroke="var(--necst-border)"/>${grid}<polyline points="${poly}" fill="none" stroke="#9467bd" stroke-width="2"/>${pts}<text class="axis-label" text-anchor="middle" x="${(PLOT.left+PLOT.right)/2}" y="${PLOT.bottom+42}">sequence step [#]</text><text class="axis-label" text-anchor="middle" transform="translate(16 ${(PLOT.top+PLOT.bottom)/2}) rotate(-90)">elevation [deg]</text></svg>`;
}
// ---------------------------------------------------------------------------
// Page chrome: header clocks, data freshness, alerts, per-card status badges.
// All of this is derived from the data /api/state already returns.
// ---------------------------------------------------------------------------
const STALE_AFTER_SEC = 2.0;
const ALERT_WATCH_TEXT = 'Watching: snapshot age > 2 s · tracking while required · phase/chopper mismatch · missing spectrometer streams · queue guard · time sync';
const serverClock = {baseUnix: null, fetchedAtMs: 0};
const sustainedSince = {};
function sustained(key, cond, sec) {
  const now = Date.now();
  if (!cond) { delete sustainedSince[key]; return false; }
  if (!(key in sustainedSince)) sustainedSince[key] = now;
  return (now - sustainedSince[key]) / 1000 >= sec;
}
function finiteUnix(v) {
  if (v === null || v === undefined || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) && n > 0 ? n : null;
}
function hmsText(sec) {
  const n = Number(sec);
  if (!Number.isFinite(n) || n < 0) return '-';
  const t = Math.round(n);
  const h = Math.floor(t / 3600), m = Math.floor((t % 3600) / 60), s = t % 60;
  return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}
function localTimeText(unix) {
  const t = finiteUnix(unix);
  return t === null ? '-' : new Date(t * 1000).toLocaleTimeString([], {hour12: false});
}
function setBadge(id, variant, text) {
  const el = document.getElementById(id);
  if (!el) return;
  if (el.getAttribute('variant') !== variant) el.setAttribute('variant', variant);
  if (el.textContent !== text) el.textContent = text;
  el.hidden = !text;
}
function setCardAlert(cardId, level) {
  const card = document.querySelector(`[data-card-id="${cardId}"]`);
  if (!card) return;
  card.classList.toggle('necst-card--danger', level === 'danger');
  card.classList.toggle('necst-card--warning', level === 'warning');
}
function dataFreshness(snap, serverTimeUnix, finalState, lifeState) {
  // Age of the newest live feed in the snapshot.  The encoder is included
  // because it publishes continuously while ROS is alive; section, queue and
  // tracking topics can be quiet between scan lines, so on their own they
  // would raise false "stale" alarms.
  const a = snap?.activity || {}, ant = snap?.antenna || {}, q = snap?.antenna_command_queue || {}, sp = snap?.spectrometer || {};
  const now = finiteUnix(serverTimeUnix);
  const pool = [a.control_section_publish_time_unix, ant.tracking_status_time_unix, q.publish_time_unix, sp.publish_time_unix, ant.encoder_time_unix, ant.command_time_unix].map(finiteUnix).filter(x => x !== null);
  const updated = finiteUnix(snap?.time?.updated_at_unix);
  if (now === null) return {mode: 'unknown', age: null, stale: false};
  if (finalState) return {mode: 'final', age: updated === null ? null : Math.max(0, now - updated), stale: false};
  if (pool.length) {
    const age = Math.max(0, now - Math.max(...pool));
    // Only a running observation needs a continuous feed; when idle or
    // starting, an old value is shown as old but is not raised as an alarm.
    const running = String(lifeState || '').toLowerCase() === 'running';
    return {mode: 'live', age, stale: running && age > STALE_AFTER_SEC, old: age > STALE_AFTER_SEC, updated};
  }
  // File-only snapshot (no live ROS feeds): it is written on events, not on a
  // heartbeat, so a long age is normal and is not treated as an alert.
  return {mode: 'file', age: updated === null ? null : Math.max(0, now - updated), stale: false, updated};
}
function chopperState(snap) {
  const ch = snap?.chopper || {};
  if (!ch || !Object.keys(ch).length) return '';
  const raw = String(ch.state ?? '').trim().toLowerCase();
  if (raw === 'in' || raw === 'out') return raw;
  if (ch.insert === true) return 'in';
  if (ch.insert === false) return 'out';
  return '';
}
function chopperMismatch(snap) {
  // HOT needs the load inserted (IN); ON / OFF / SKY need it removed (OUT).
  // Judge only while integrating in a running observation: activity.phase keeps
  // its last value after the integration (and after the observation) ends.
  const a = snap?.activity || {};
  if (String(snap?.lifecycle?.state || '').toLowerCase() !== 'running') return null;
  if (String(a.data_state || '').toLowerCase() !== 'integrating') return null;
  if (a.live_motion_active === false) return null;
  const phase = String(a.phase || '').toUpperCase();
  const state = chopperState(snap);
  if (!state) return null;
  const expected = phase === 'HOT' ? 'in' : (['ON', 'OFF', 'SKY'].includes(phase) ? 'out' : '');
  if (!expected || state === expected) return null;
  return {phase, state: state.toUpperCase(), expected: expected.toUpperCase()};
}
function metadataMismatch(snap) {
  const a = snap?.activity || {}, d = snap?.data || {}, sp = snap?.spectrometer || {};
  if (a.live_motion_active === false) return null;
  if (String(a.data_state || '').toLowerCase() !== 'integrating') return null;
  if (isBlank(d.expected_metadata_position) || isBlank(sp.metadata_position)) return null;
  const want = String(d.expected_metadata_position).toUpperCase(), got = String(sp.metadata_position).toUpperCase();
  return want === got ? null : {expected: want, actual: got};
}
function trackingAlertText(snap) {
  const a = snap?.antenna || {};
  if (!a.tracking_status_available) return 'Tracking status unavailable while required';
  const err = degToArcsec(a.tracking_error_deg), thr = degToArcsec(a.tracking_threshold_deg);
  const errText = Number.isFinite(err) ? `${err.toFixed(1)}″` : 'unknown error';
  return `Tracking not OK while required (${errText}${Number.isFinite(thr) ? ` > ${thr.toFixed(0)}″` : ''})`;
}
function computeAlerts(snap, fresh, finalState) {
  const alerts = [];
  const a = snap?.antenna || {}, q = snap?.antenna_command_queue || {}, sp = snap?.spectrometer || {}, ts = snap?.time_sync || {};
  if (fresh.stale) alerts.push({id: 'stale', level: 'danger', text: `Snapshot stale ${fresh.age.toFixed(1)} s — values may be old`, cards: []});
  if (!finalState && trackingProblem(snap)) alerts.push({id: 'tracking', level: 'danger', text: trackingAlertText(snap), cards: ['position']});
  const cm = chopperMismatch(snap);
  if (sustained('chopper', !!cm, 3.0) && cm) alerts.push({id: 'chopper', level: 'danger', text: `Chopper ${cm.state} during ${cm.phase} (expected ${cm.expected})`, cards: ['spectrometer', 'activity']});
  const mm = metadataMismatch(snap);
  if (sustained('metadata', !!mm, 3.0) && mm) alerts.push({id: 'metadata', level: 'danger', text: `Spectrometer metadata ${mm.actual} ≠ expected ${mm.expected}`, cards: ['spectrometer']});
  const missing = Number(sp.missing_board_count);
  if (Number.isFinite(missing) && missing > 0) alerts.push({id: 'missing', level: 'warning', text: `Spectrometer: ${missing} board${missing === 1 ? '' : 's'} missing`, cards: ['spectrometer']});
  if (q.guard_latched) alerts.push({id: 'guard', level: 'warning', text: `Queue guard latched${isBlank(q.reason) ? '' : ` (${q.reason})`}`, cards: ['queue']});
  if (ts.enabled === true && ['bad', 'warn'].includes(String(ts.status || '').toLowerCase())) alerts.push({id: 'timesync', level: 'warning', text: `Time sync ${String(ts.status).toLowerCase() === 'bad' ? 'NG' : 'warning'}: ${ts.summary || 'check NTP'}`, cards: ['environment']});
  return alerts;
}
function renderAlerts(alerts) {
  const box = document.getElementById('alerts');
  const title = document.getElementById('alertTitle');
  const list = document.getElementById('alertList');
  const level = alerts.some(x => x.level === 'danger') ? 'danger' : (alerts.length ? 'warning' : 'success');
  if (box.getAttribute('variant') !== level) box.setAttribute('variant', level);
  const header = document.getElementById('progressHeader');
  if (header) header.dataset.accent = level === 'success' ? 'neutral' : level;
  title.textContent = alerts.length ? `${alerts.length} alert${alerts.length === 1 ? '' : 's'}` : 'No alerts';
  list.innerHTML = alerts.length ? alerts.map(x => `<span class="lv-${x.level}">${esc(x.text)}</span>`).join('') : esc(ALERT_WATCH_TEXT);
  const byCard = {};
  for (const al of alerts) for (const id of al.cards || []) byCard[id] = (byCard[id] === 'danger' || al.level === 'danger') ? 'danger' : 'warning';
  for (const id of ['position', 'spectrometer', 'activity', 'queue', 'trace', 'environment', 'planview', 'geometry']) setCardAlert(id, byCard[id] || '');
}
function renderFreshness(fresh, finalState, lifeState) {
  if (fresh.mode === 'live') {
    setBadge('freshBadge', fresh.stale ? 'danger' : (fresh.old ? 'neutral' : 'success'), `${fresh.stale ? 'Stale' : (fresh.old ? 'Last data' : 'Live')} · ${fresh.age.toFixed(1)} s`);
  } else if (fresh.mode === 'final') {
    setBadge('freshBadge', 'neutral', String(lifeState || 'finished'));
  } else if (fresh.mode === 'file') {
    setBadge('freshBadge', 'neutral', fresh.age === null ? 'Snapshot' : `Snapshot · ${fresh.age.toFixed(0)} s ago`);
  } else {
    setBadge('freshBadge', 'neutral', 'No data');
  }
}
function renderTimeSource(snap) {
  const el = document.getElementById('timeSrc');
  if (!el) return;
  const sp = snap?.spectrometer || {};
  const ts = snap?.time_sync || {};
  let text = 'GPS · IRIG-B', cls = '';
  if (!sp || !Object.keys(sp).length) { text = 'GPS · IRIG-B n/a'; }
  else {
    const row = spectrometerIrigbRow(sp);
    if (row[2] === 'critical') { text = `${row[1]} · IRIG-B`; cls = 'critical'; }
  }
  let title = 'Time source reported by the spectrometer (IRIG-B)';
  if (ts.enabled === true) {
    const st = String(ts.status || '').toLowerCase();
    if (st !== 'ok') { text += ` · NTP ${st === 'bad' ? 'NG' : (st || '?')}`; if (!cls) cls = 'warning'; }
    if (ts.summary) title += ` / ${ts.summary}`;
  }
  el.textContent = text;
  el.title = title;
  el.className = 'timesrc' + (cls ? ' ' + cls : '');
}
function tickClock() {
  const el = document.getElementById('clockUtc');
  if (!el || serverClock.baseUnix === null) return;
  const now = serverClock.baseUnix + (Date.now() - serverClock.fetchedAtMs) / 1000;
  el.textContent = new Date(now * 1000).toISOString().substring(11, 19);
}
function ntpRow(snap) {
  const ts = snap?.time_sync || {};
  if (ts.enabled !== true) return null;
  const st = String(ts.status || '').toLowerCase();
  const maxMs = (ts.max_offset_ms === null || ts.max_offset_ms === undefined || ts.max_offset_ms === '') ? NaN : Number(ts.max_offset_ms);
  const maxText = Number.isFinite(maxMs) ? ` · max ${Math.round(Math.abs(maxMs) * 1000)} µs` : '';
  const counts = Number.isFinite(Number(ts.ok_count)) && Number.isFinite(Number(ts.host_count)) ? `${ts.ok_count} / ${ts.host_count} OK` : (st || 'unknown');
  return ['NTP', counts + maxText, st === 'ok' ? '' : (st === 'bad' ? 'warning' : (st === 'warn' ? 'warning' : 'muted')), ts.summary || ''];
}
function renderPositionBig(snap) {
  const a = snap?.antenna || {};
  const frame = String(a.encoder_frame || 'altaz').toLowerCase();
  const isAzEl = ['altaz', 'alt-az', 'azel'].includes(frame);
  const lon = Number(a.encoder_lon_deg), lat = Number(a.encoder_lat_deg);
  const cmdOk = a.command_valid === true && Number.isFinite(Number(a.command_lon_deg)) && Number.isFinite(Number(a.command_lat_deg));
  const num = (v, d=3) => Number.isFinite(v) ? `${v.toFixed(d)}°` : '-';
  const el = document.getElementById('positionBig');
  const sub = document.getElementById('positionSub');
  if (sub) sub.textContent = isAzEl ? 'AltAz' : String(a.encoder_frame || '');
  el.innerHTML = `<div><div class="a-label">${isAzEl ? 'Azimuth' : 'Longitude'}</div><div class="a-big" title="${esc(Number.isFinite(lon) ? lon.toFixed(5) : '-')}">${esc(num(lon))}</div><div class="a-cmd">cmd ${cmdOk ? esc(num(Number(a.command_lon_deg))) : '-'}</div></div><div><div class="a-label">${isAzEl ? 'Elevation' : 'Latitude'}</div><div class="a-big" title="${esc(Number.isFinite(lat) ? lat.toFixed(5) : '-')}">${esc(num(lat))}</div><div class="a-cmd">cmd ${cmdOk ? esc(num(Number(a.command_lat_deg))) : '-'}</div></div>`;
}
function renderPositionBadge(snap) {
  const a = snap?.antenna || {};
  const expected = trackingExpected(snap);
  if (!a.tracking_status_available) setBadge('positionBadge', expected ? 'danger' : 'neutral', expected ? 'No tracking status' : 'Tracking n/a');
  else if (a.tracking_ok) setBadge('positionBadge', 'success', '● Tracking');
  else if (expected) setBadge('positionBadge', 'danger', '● Tracking NG');
  else setBadge('positionBadge', 'neutral', 'Not tracking');
}
function renderHero(snap, psummary, s, fresh, lifeState, finalState) {
  const obs = snap?.observation || {}, timing = snap?.time || {}, act = snap?.activity || {}, plan = snap?.plan || {};
  document.getElementById('heroTarget').textContent = displayTarget(snap);
  setBadge('heroType', 'brand', usableText(obs.type) || '');
  const st = String(lifeState || '').toLowerCase();
  setBadge('heroState', st === 'running' ? 'success' : (st === 'finished' ? 'brand' : (st === 'error' || st === 'aborted' ? 'danger' : (st === 'cleanup' ? 'warning' : 'neutral'))), st ? `● ${st.charAt(0).toUpperCase()}${st.slice(1)}` : '');
  const roleLabel = [usableText(psummary.role), usableText(psummary.label) || usableText(psummary.progress)].filter(Boolean).join(' · ');
  kvSmart('heroKv', [['Obs file', usableText(obs.obs_file) || '-'], ['Record', shortRecordName(obs.record_name, 40)], ['Role · label', roleLabel || '-']]);
  // tiles
  const basis = String(psummary.basis || '');
  const linesLabel = basis.includes('scan line') ? 'Scan lines' : (basis.includes('elevation') ? 'Elevation steps' : (basis.includes('grid') ? 'Grid ON points' : (basis.includes('target visit') ? 'ON visits' : 'Schedule steps')));
  const doneN = Number(psummary.completed), totN = Number(psummary.total), remN = Number(psummary.remaining);
  document.getElementById('tileLinesLabel').textContent = linesLabel;
  document.getElementById('tileLinesValue').textContent = (Number.isFinite(doneN) && Number.isFinite(totN) && totN > 0) ? `${doneN} / ${totN}` : (psummary.schedule_step || '-');
  document.getElementById('tileLinesSub').textContent = Number.isFinite(remN) ? `${remN} remaining` : (basis || '-');
  const integrated = String(obs.type || '').toLowerCase() === 'allan' ? integrationText(snap) : '';
  if (integrated) {
    document.getElementById('tileLinesLabel').textContent = 'Integrated';
    document.getElementById('tileLinesValue').textContent = mmss(act.integration_elapsed_sec);
    document.getElementById('tileLinesSub').textContent = `of ${mmss(act.integ_time_sec)} \u00b7 step ${psummary.schedule_step}`;
  }
  document.getElementById('tileElapsedValue').textContent = hmsText(timing.elapsed_sec);
  const elapsedSub = document.getElementById('tileElapsedSub');
  const frozen = fresh.stale && !finalState;
  elapsedSub.textContent = frozen ? `frozen at ${localTimeText(fresh.updated ?? timing.updated_at_unix)}` : 'since start';
  elapsedSub.className = 't-sub' + (frozen ? ' warning' : '');
  document.getElementById('tileElapsed').className = 'tile' + (frozen ? ' warning' : '');
  const rem = Number(timing.estimated_remaining_sec);
  document.getElementById('tileRemainingValue').textContent = Number.isFinite(rem) ? `≈ ${hmsText(rem)}` : '-';
  const etaBits = [compactMethod(timing.remaining_method), usableText(timing.remaining_confidence) ? `conf. ${timing.remaining_confidence}` : '', Number(timing.remaining_sample_count) > 0 ? `${timing.remaining_sample_count} samples` : ''].filter(x => x && x !== '-');
  document.getElementById('tileRemainingSub').textContent = etaBits.join(' · ') || '-';
  const liveIdle = act.live_motion_active === false;
  // The antenna is meant to stand still during Allan variance measurement.
  const phase = String(integrated ? plan.mode : liveIdle ? 'IDLE' : (act.phase || plan.mode || '-')).toUpperCase();
  const phaseEl = document.getElementById('tilePhaseValue');
  phaseEl.textContent = phase;
  phaseEl.className = 't-value ' + (phase === 'ON' ? 'ok' : (phase === 'IDLE' || phase === '-' ? '' : 'brand'));
  const bad = chopperMismatch(snap) || metadataMismatch(snap);
  const invalid = bad && (sustainedSince.chopper !== undefined || sustainedSince.metadata !== undefined) && ((Date.now() - Math.min(sustainedSince.chopper ?? Infinity, sustainedSince.metadata ?? Infinity)) / 1000 >= 3.0);
  const stage = integrated ? '' : usableText(act.control_section_label) || usableText(act.motion_stage) || '';
  const phaseSub = document.getElementById('tilePhaseSub');
  phaseSub.textContent = invalid ? `${stage ? stage + ' · ' : ''}data may be invalid` : ([stage, usableText(act.data_state).replace(/_/g, ' ')].filter(Boolean).join(' · ') || '-');
  phaseSub.className = 't-sub' + (invalid ? ' danger' : '');
  document.getElementById('tilePhase').className = 'tile' + (invalid ? ' danger' : '');
  const p = pct(plan);
  document.getElementById('heroPct').textContent = `${p.toFixed(0)} %`;
  const bar = document.getElementById('bar');
  bar.value = Number(p.toFixed(1));
}
function eventRoleClass(name) {
  const n = String(name || '').toLowerCase();
  if (/error|abort|fail|emergency|stop/.test(n)) return 'ev-danger';
  if (/guard|warn|stale|timeout|mismatch/.test(n)) return 'ev-warning';
  return '';
}
function initChrome() {
  const consoleLink = document.getElementById('navConsole');
  if (consoleLink) {
    let url = '';
    try {
      const q = new URLSearchParams(window.location.search).get('console');
      if (q) { url = q; localStorage.setItem('necst-progress-console-url', q); }
      else url = localStorage.getItem('necst-progress-console-url') || '';
    } catch (_) {}
    consoleLink.href = url || `${window.location.protocol}//${window.location.hostname}:8092/`;
    consoleLink.title = 'Operator console (set with ?console=URL; default port 8092)';
  }
  const quicklookLink = document.getElementById('navQuicklook');
  if (quicklookLink) {
    let url = '';
    try {
      const q = new URLSearchParams(window.location.search).get('quicklook');
      if (q) { url = q; localStorage.setItem('necst-quicklook-url', q); }
      else url = localStorage.getItem('necst-quicklook-url') || '';
    } catch (_) {}
    quicklookLink.href = url || `${window.location.protocol}//${window.location.hostname}:8094/`;
    quicklookLink.title = 'Spectral quicklook viewer (set with ?quicklook=URL; default port 8094)';
  }
  const menu = document.getElementById('layoutMenu');
  if (menu) menu.addEventListener('wa-select', (event) => {
    const id = event.detail?.item?.id;
    if (id === 'layoutRowMinus' || id === 'layoutRowPlus') event.preventDefault();  // keep the menu open while tuning rows
  });
  const drawer = document.getElementById('terminalDrawer');
  const open = document.getElementById('terminalOpen');
  if (open && drawer) {
    const stopBubble = (event) => { event.stopPropagation(); };
    open.addEventListener('pointerdown', stopBubble);
    open.addEventListener('mousedown', stopBubble);
    open.addEventListener('click', () => { drawer.open = true; });
  }
  setInterval(tickClock, 500);
}
initChrome();

function waVariantForRole(role) { return role === 'warning' || role === 'critical' ? (role === 'critical' ? 'danger' : 'warning') : (role === 'important' ? 'brand' : 'neutral'); }
let lastFetchFailedAt = null;
async function update() {
  try {
    const fetchedAtMs = Date.now();
    const res = await fetch('/api/state?events=12', {cache:'no-store'});
    const s = await res.json();
    lastFetchFailedAt = null;
    const site = s.site || {};
    const siteText = [`site: ${site.observatory || site.telescope || 'unknown'}`, site.observatory && site.telescope && site.observatory !== site.telescope ? `telescope: ${site.telescope}` : ''].filter(Boolean).join('  \u00b7  ');
    const siteEl = document.getElementById('siteLabel');
    if (siteEl && siteEl.textContent !== siteText) siteEl.textContent = siteText;
    const snap = s.snapshot || {};
    const obs = snap.observation || {};
    const life = snap.lifecycle || {};
    const plan = snap.plan || {};
    const activity = snap.activity || {};
    const timing = snap.time || {};
    const finalState = ['finished','error','aborted'].includes(String(life.state || '').toLowerCase());
    if (Number.isFinite(Number(s.server_time_unix))) { serverClock.baseUnix = Number(s.server_time_unix); serverClock.fetchedAtMs = fetchedAtMs; tickClock(); }
    let msg = s.ok ? '' : '<span class="err">Progress snapshot has errors or is missing.</span>';
    if (snap?.display?.idle_live_telemetry) {
      msg += '<div class="notice"><span class="muted">No active observation.</span> Showing live antenna telemetry from ROS.</div>';
    } else if (finalState) {
      const updated = typeof timing.updated_at_unix === 'number' ? new Date(timing.updated_at_unix*1000).toLocaleTimeString() : '-';
      msg += `<div class="notice"><span class="important">This observation is ${esc(life.state)}.</span> Last update: ${esc(updated)}. Waiting for the next observation snapshot.</div>`;
    }
    // Do not show tracking as a full-width banner.  Tracking is an observing
    // position detail; it is shown in the Live Position card and the alert bar.
    document.getElementById('message').innerHTML = msg;
    const fresh = dataFreshness(snap, s.server_time_unix, finalState, life.state);
    kv('observation', {...obs, state: life.state, record_label: shortRecordName(obs.record_name), target_label: displayTarget(snap), elapsed_sec: timing.elapsed_sec, remaining_sec: timing.estimated_remaining_sec, remaining_method_label: compactMethod(timing.remaining_method), remaining_confidence: timing.remaining_confidence, remaining_samples: timing.remaining_sample_count}, [['state','state'], ['type','type'], ['record','record_label'], ['obsfile','obs_file'], ['target','target_label'], ['elapsed','elapsed_sec'], ['remaining≈','remaining_sec'], ['ETA source','remaining_method_label'], ['ETA conf.','remaining_confidence'], ['ETA samples','remaining_samples']]);
    document.querySelector('#observation div:nth-child(2)').innerHTML = `<span class="status ${stateClass(life.state)}">${esc(life.state ?? '-')}</span>`;
    const statusEvents = s.status_events || s.events || [];
    const psummary = observerPlanSummary(snap, s.plan || {}, statusEvents);
    kv('plan', psummary, [['progress','progress'], ['basis','basis'], ['current','current'], ['completed','completed'], ['remaining','remaining'], ['total','total'], ['mode','mode'], ['role (plan)','role'], ['target','target'], ['label','label']]);
    renderPlanView(snap, s.plan || {}, statusEvents, s.server_time_unix);
    const planSub = document.getElementById('planviewSub');
    if (planSub) planSub.textContent = planViewMeta.sub || 'equal scale';
    kvSmart('planinfo', planViewMeta.rows);

    // Live position: big Az/El, then the remaining rows.  Tracking problems are red.
    renderPositionBig(snap);
    const posRows = positionRows(snap, psummary, s.server_time_unix)
      .filter(r => r[0] !== 'Encoder Az/El' && r[0] !== 'Command Az/El')
      .map(r => (String(r[0]).startsWith('Tracking') && r[2] === 'warning') ? [r[0], r[1], 'critical', ...(r.length >= 4 ? [r[3]] : [])] : r);
    const liveMode = snap?.live?.spin_mode || 'file-only/no-ros';
    const encAge = Number(snap?.antenna?.encoder_age_sec);
    const srcText = `${liveMode === 'background-executor' ? 'ROS live' : liveMode}${Number.isFinite(encAge) ? ` · ${encAge.toFixed(2)} s` : ''}${fresh.stale ? ` · last ${fresh.age.toFixed(1)} s ago` : ''}`;
    posRows.push(['Source', srcText, fresh.stale ? 'warning' : (liveMode === 'background-executor' ? '' : 'muted')]);
    kvSmart('position', posRows);
    renderPositionBadge(snap);

    // Activity (chopper is shown with the spectrometer).
    const actRows = activityRows(snap, s.server_time_unix);
    kvSmart('activity', actRows.filter(r => r[0] !== 'chopper'));
    const phaseText = String(activity.live_motion_active === false ? 'IDLE' : (activity.phase || plan.mode || '-')).toUpperCase();
    setBadge('activityBadge', phaseText === 'IDLE' || phaseText === '-' ? 'neutral' : 'brand', phaseText === '-' ? '' : `● ${phaseText}`);

    kvSmart('geometry', geometryRows(snap));

    const qRows = commandQueueRows(snap, s.server_time_unix);
    kvSmart('queue', qRows);
    const q = snap?.antenna_command_queue || {};
    if (!q || !Object.keys(q).length) setBadge('queueBadge', 'neutral', 'Not reported');
    else if (q.guard_latched) setBadge('queueBadge', 'warning', '● Guard latched');
    else if (q.active) setBadge('queueBadge', 'success', '● OK');
    else setBadge('queueBadge', 'neutral', 'Inactive');

    const spRows = spectrometerRows(snap, s.server_time_unix);
    const cm = chopperMismatch(snap);
    if (snap?.chopper && Object.keys(snap.chopper).length) {
      const cr = chopperRow(snap, s.server_time_unix);
      if (cm && sustained('chopper', true, 3.0)) { cr[1] = `${cr[1]} · expected ${cm.expected} during ${cm.phase}`; cr[2] = 'critical'; }
      const warnAt = spRows.findIndex(r => r[0] === 'warning');
      spRows.splice(warnAt >= 0 ? warnAt : spRows.length, 0, cr);
    }
    kvSmart('spectrometer', spRows);
    const sp = snap?.spectrometer || {};
    const missingBoards = Number(sp.missing_board_count);
    if (!sp || !Object.keys(sp).length) setBadge('spectrometerBadge', 'neutral', 'Not reported');
    else if (cm && sustained('chopper', true, 3.0)) setBadge('spectrometerBadge', 'danger', '● Chopper mismatch');
    else if (metadataMismatch(snap) && sustained('metadata', true, 3.0)) setBadge('spectrometerBadge', 'danger', '● Phase mismatch');
    else if (Number.isFinite(missingBoards) && missingBoards > 0) setBadge('spectrometerBadge', 'warning', `● ${missingBoards} missing`);
    else if (sp.recorder_active && sp.saving_enabled) setBadge('spectrometerBadge', 'success', '● Recording');
    else setBadge('spectrometerBadge', 'neutral', sp.acquiring ? 'Acquiring' : 'Idle');

    kvSmart('trace', systemTraceRows(snap, s.server_time_unix));
    const envRows = environmentRows(snap).filter(r => !(/wind$/.test(String(r[0])) && String(r[1]) === '-'));
    const ntp = ntpRow(snap);
    if (ntp) envRows.push(ntp);
    kvSmart('environment', envRows);
    kv('paths', {snapshot: shortPathText(s.paths?.snapshot, 46), events: shortPathText(s.paths?.events, 46), plan: shortPathText(s.paths?.plan, 46)}, [['snapshot','snapshot'], ['events','events'], ['plan','plan']]);
    for (const el of document.querySelectorAll('#paths .v')) { const k = el.previousElementSibling?.textContent; el.title = s.paths?.[k] ?? el.title; }

    const rows = (s.events || []).slice(-10).reverse().map(ev => {
      const t = typeof ev.time_unix === 'number' ? new Date(ev.time_unix*1000).toLocaleTimeString([], {hour12: false}) : String(ev.seq ?? '');
      const name = String(ev.event ?? '').replace('integration_', 'int_').replace('plan_item_', 'item_');
      const detail = [ev.phase, ev.id ?? ev.obs_id, ev.line_index ?? ev.line_index0].filter(x => x !== undefined && x !== null && x !== '').join('/');
      return `<tr><td title="${esc(ev.seq ?? '')}">${esc(t)}</td><td class="${eventRoleClass(ev.event)}" title="${esc(ev.event ?? '')}">${esc(name)}</td><td>${esc(detail)}</td></tr>`;
    }).join('');
    document.getElementById('events').innerHTML = `<table><thead><tr><th>time</th><th>event</th><th>detail</th></tr></thead><tbody>${rows || '<tr><td colspan="3">-</td></tr>'}</tbody></table>`;
    document.getElementById('terminal').textContent = s.rendered || '';

    renderHero(snap, psummary, s, fresh, life.state, finalState);
    const lst = lstDisplayText(snap);
    document.getElementById('clockLst').textContent = lst === '-' ? '--:--:--' : lst;
    renderTimeSource(snap);
    renderFreshness(fresh, finalState, life.state);
    renderAlerts(computeAlerts(snap, fresh, finalState));
  } catch (err) {
    document.getElementById('message').innerHTML = `<span class="err">${esc(err)}</span>`;
    setBadge('freshBadge', 'danger', 'Offline');
    const box = document.getElementById('alerts');
    box.setAttribute('variant', 'danger');
    document.getElementById('alertTitle').textContent = '1 alert';
    document.getElementById('alertList').innerHTML = `<span class="lv-danger">Cannot read /api/state — values on this page are old (${esc(err)})</span>`;
  }
}
update(); setInterval(update, refreshMs);
</script>
</body>
</html>"""


def html_page(refresh_ms: int) -> str:
    return _HTML_TEMPLATE.replace("__REFRESH_MS__", str(int(refresh_ms)))


def cmd_serve(args: argparse.Namespace) -> int:
    root = progress_root(args.root)
    refresh_ms = max(250, int(args.refresh_ms))
    live = LiveRosCache(enabled=not args.no_ros)
    time_sync = TimeSyncPoller.from_site_config()

    class ProgressHandler(BaseHTTPRequestHandler):
        server_version = "NECSTProgressHTTP/1.0"

        def log_message(self, fmt: str, *values: Any) -> None:
            if not args.quiet:
                super().log_message(fmt, *values)

        def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
            parsed = urlparse(self.path)
            query = parse_qs(parsed.query)
            if static_files.send_static(self, parsed.path):
                return
            if parsed.path in {"/", "/index.html"}:
                _text_response(self, html_page(refresh_ms))
                return
            if parsed.path == "/api/state":
                limit = _int_query(query, "events", args.events, minimum=0, maximum=200)
                _json_response(
                    self,
                    build_state(
                        root, events_limit=limit, live=live, time_sync=time_sync
                    ),
                )
                return
            if parsed.path == "/api/progress":
                _json_response(self, read_json(current_snapshot_path(root)) or {})
                return
            if parsed.path == "/api/events":
                snapshot = read_json(current_snapshot_path(root))
                path = latest_events_path(
                    root, snapshot if isinstance(snapshot, dict) else None
                )
                limit = _int_query(query, "limit", args.events, minimum=0, maximum=1000)
                _json_response(self, read_recent_events(path, limit))
                return
            if parsed.path == "/api/plan":
                snapshot = read_json(current_snapshot_path(root))
                path = latest_plan_path(
                    root, snapshot if isinstance(snapshot, dict) else None
                )
                _json_response(self, (read_json(path) if path else None) or {})
                return
            if parsed.path == "/api/health":
                _json_response(
                    self,
                    {
                        "ok": True,
                        "root": str(root),
                        "server_time_unix": time.time(),
                        "time_sync": (
                            time_sync.snapshot()
                            if time_sync is not None
                            else {"enabled": False}
                        ),
                    },
                )
                return
            _json_response(
                self,
                {"ok": False, "error": "not found", "path": parsed.path},
                status=404,
            )

    try:
        server = ThreadingHTTPServer((args.host, args.port), ProgressHandler)
    except OSError as exc:
        print(
            f"Could not start progress server on {args.host}:{args.port}: {exc}",
            file=sys.stderr,
        )
        live.close()
        if time_sync is not None:
            time_sync.close()
        return 1
    host, port = server.server_address[:2]
    print(f"Serving NECST progress dashboard at http://{host}:{port}/")
    print(f"Progress root: {root}")
    if time_sync is not None:
        print("Time sync monitor: enabled from [progress.time_sync]")
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        print("\nStopping progress dashboard.")
        return 0
    finally:
        server.server_close()
        live.close()
        if time_sync is not None:
            time_sync.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Show NECST observation progress")
    parser.add_argument(
        "--root",
        default=None,
        help="Progress root directory (default: NECST_PROGRESS_ROOT or /tmp/necst_progress)",
    )
    parser.add_argument(
        "--interval", type=float, default=1.0, help="Watch/follow refresh interval [s]"
    )
    parser.add_argument(
        "--events", type=int, default=8, help="Number of recent events to show"
    )
    parser.add_argument(
        "--compact", action="store_true", help="Print compact one-line view"
    )
    parser.add_argument(
        "--json", action="store_true", help="Print raw JSON snapshot or JSONL events"
    )
    parser.add_argument(
        "--watch", action="store_true", help="Continuously redraw a fixed dashboard"
    )
    parser.add_argument(
        "--once", action="store_true", help="Print once and exit (default)"
    )
    parser.add_argument(
        "--follow",
        action="store_true",
        help="Follow observation_events.jsonl as a scrolling log",
    )
    parser.add_argument(
        "--serve", action="store_true", help="Serve a lightweight web dashboard"
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="With --serve, bind address (default: 127.0.0.1)",
    )
    parser.add_argument(
        "--port", type=int, default=8080, help="With --serve, bind port (default: 8080)"
    )
    parser.add_argument(
        "--refresh-ms",
        type=int,
        default=500,
        help="With --serve, browser refresh interval [ms]",
    )
    parser.add_argument(
        "--quiet", action="store_true", help="With --serve, suppress HTTP request logs"
    )
    parser.add_argument(
        "--no-ros",
        action="store_true",
        help="Disable optional live ROS telemetry augmentation",
    )
    parser.add_argument(
        "--from-end",
        action="store_true",
        help="With --follow, start at end of current event log",
    )
    parser.add_argument(
        "--no-clear",
        action="store_true",
        help="With --watch, do not clear/redraw the terminal",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    selected = sum(bool(x) for x in (args.watch, args.once, args.follow, args.serve))
    if selected > 1:
        print("Choose only one of --watch, --once, --follow, --serve.", file=sys.stderr)
        return 2
    if args.serve:
        return cmd_serve(args)
    if args.follow:
        return cmd_follow(args)
    if args.watch:
        return cmd_watch(args)
    return cmd_once(args)


if __name__ == "__main__":
    raise SystemExit(main())
