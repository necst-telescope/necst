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
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

try:
    from necst.web import progress_health, static_files, status_model
except ImportError:
    # Source-tree demos and CLI checks must not require ROS or neclib.
    import importlib.util

    def _load_web_helper(name: str):
        path = Path(__file__).resolve().parents[1] / "necst" / "web" / f"{name}.py"
        spec = importlib.util.spec_from_file_location(f"necst_progress_{name}", path)
        if spec is None or spec.loader is None:
            raise ImportError(name)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    static_files = _load_web_helper("static_files")
    progress_health = _load_web_helper("progress_health")
    status_model = _load_web_helper("status_model")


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


def _int_query(
    query: Dict[str, List[bytes]],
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


def completion_percent(snapshot: Mapping[str, Any]) -> float:
    plan = snapshot.get("plan") or {}
    value = plan.get("percent")
    if not isinstance(value, (int, float)) or not math.isfinite(value):
        index, total = plan.get("index0"), plan.get("total")
        if not isinstance(index, int) or not isinstance(total, int) or total <= 0:
            return 0.0
        end = plan.get("index0_end")
        if isinstance(end, int):
            index = max(index, end)
        value = 100 * (index + 1) / total
    return min(100.0, max(0.0, value))


def cmd_serve(args: argparse.Namespace) -> int:
    """Run a Panel session per browser, sharing one read-only telemetry source."""
    import asyncio
    import logging
    import signal
    import socket

    try:
        import panel as pn
        import param
        from panel.custom import JSComponent
        from tornado.web import RedirectHandler, RequestHandler
    except ModuleNotFoundError as exc:
        print(
            f"{exc}. Install the progress extra: python -m pip install 'panel>=1.8,<2'",
            file=sys.stderr,
        )
        return 1

    assets = static_files.STATIC_ROOT / "progress"
    template = (assets / "template.html").read_text(encoding="utf-8")
    root = progress_root(args.root)
    refresh_ms = max(250, int(args.refresh_ms))
    live = LiveRosCache(enabled=not args.no_ros)
    time_sync = TimeSyncPoller.from_site_config()
    if args.quiet:
        logging.getLogger("tornado.access").setLevel(logging.WARNING)

    def health() -> Dict[str, Any]:
        return {
            "ok": True,
            "root": str(root),
            "server_time_unix": time.time(),
            "time_sync": (
                time_sync.snapshot() if time_sync is not None else {"enabled": False}
            ),
        }

    class ProgressDashboard(JSComponent):
        snapshot = param.Dict(default={})
        refresh_ms = param.Integer(default=500, constant=True)
        _esm = assets / "dashboard.js"

    # Serialize ROS spin fallback and file reads. Closely spaced dashboard
    # callbacks share a sample, but explicit JSON exports honor their limit.
    lock = asyncio.Lock()
    cached = None
    sampled_at = 0.0
    reuse_seconds = refresh_ms / 1000 / 2

    async def sample(limit: int = 12) -> Dict[str, Any]:
        nonlocal cached, sampled_at
        async with lock:
            if (
                limit == 12
                and cached is not None
                and time.monotonic() - sampled_at < reuse_seconds
            ):
                return cached
            state = await asyncio.to_thread(
                build_state, root, events_limit=limit, live=live, time_sync=time_sync
            )
            if limit == 12:
                cached, sampled_at = state, time.monotonic()
            return state

    def dashboard():
        view = ProgressDashboard(
            refresh_ms=refresh_ms, margin=0, sizing_mode="stretch_width"
        )

        completion = pn.indicators.Progress(
            name="Observation progress",
            value=0,
            max=1000,
            height=10,
            margin=0,
            sizing_mode="stretch_width",
            bar_color="primary",
            stylesheets=[
                "progress.primary[value] {display:block!important; margin:0; height:10px; --primary-bg-color:#0071ec} progress[value]::-webkit-progress-bar {background:#22262c!important} progress.primary[value]::-webkit-progress-value {background:#0071ec!important}"
            ],
        )

        async def refresh():
            try:
                state = await sample()
                percent = completion_percent(state["snapshot"])
                completion.value = round(percent * 10)
                view.snapshot = dict(state, completion=percent)
            except Exception as exc:
                logging.exception("Cannot update progress")
                view.snapshot = {
                    "dashboard_error": str(exc),
                    "server_time_unix": time.time(),
                }

        pn.state.onload(refresh)
        pn.state.add_periodic_callback(refresh, period=refresh_ms)
        return pn.Template(
            template, items={"dashboard": view, "completion": completion}
        )

    class ExportHandler(RequestHandler):
        """Read-only compatibility URLs for bookmarks, JSON and Show all."""

        async def get(self, name: str) -> None:
            self.set_header("Cache-Control", "no-store")
            self.set_header("Content-Type", "application/json; charset=utf-8")
            if name == "health":
                data = health()
            elif name == "state":
                data = await sample(
                    _int_query(
                        self.request.query_arguments, "events", args.events, maximum=200
                    )
                )
            else:
                snap = read_json(current_snapshot_path(root)) or {}
                if name == "progress":
                    data = snap
                elif name == "events":
                    path = latest_events_path(
                        root, snap if isinstance(snap, dict) else None
                    )
                    data = read_recent_events(
                        path,
                        _int_query(self.request.query_arguments, "limit", args.events),
                    )
                else:
                    path = latest_plan_path(
                        root, snap if isinstance(snap, dict) else None
                    )
                    data = (read_json(path) if path else None) or {}
            self.finish(json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True))

    hosts = {"localhost", "127.0.0.1", args.host}
    if args.host in ("0.0.0.0", "::", ""):
        hosts.add(socket.gethostname())
        try:
            hosts.update(socket.gethostbyname_ex(socket.gethostname())[2])
        except OSError:
            pass
    origins = [f"{host}:{args.port}" for host in hosts] if args.port else None
    server = None
    ipc = None
    try:
        pn.config.reconnect = True
        server = pn.serve(
            dashboard,
            title="NECST Observation Progress",
            port=args.port,
            address=args.host,
            websocket_origin=origins,
            show=False,
            start=False,
            verbose=False,
            location=False,
            static_dirs={"/necst-assets": str(static_files.STATIC_ROOT)},
            extra_patterns=[
                (r"/api/(state|events|progress|plan|health)", ExportHandler),
                (r"/index\.html", RedirectHandler, {"url": "/", "permanent": False}),
            ],
        )
        loop = server.io_loop
        server.start()
        ipc = loop.run_sync(lambda: progress_health.serve_health(server.port, health))
        print(
            f"Serving NECST progress dashboard at http://{args.host}:{server.port}/",
            flush=True,
        )
        print(f"Progress root: {root}", flush=True)
        signal.signal(
            signal.SIGTERM, lambda *_: loop.add_callback_from_signal(loop.stop)
        )
        loop.start()
    except OSError as exc:
        print(
            f"Could not start progress server on {args.host}:{args.port}: {exc}",
            file=sys.stderr,
        )
        return 1
    except KeyboardInterrupt:
        print("Stopping progress dashboard.")
    finally:
        if ipc is not None:
            ipc.close()
            progress_health.socket_path(server.port).unlink(missing_ok=True)
        if server is not None:
            server.stop()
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
        "--serve", action="store_true", help="Serve the Panel web dashboard"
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
