"""On-disk data contract shared by producer, mirror and viewer.

Layout (``docs/quicklook/ui_and_data_contract_ja.md``)::

    <quicklook_root>/
      current_session.json
      source_status.json
      sessions/<session_id>/
        manifest.json                    immutable
        product_catalog.json             immutable (rewritten only if tables appear)
        quicklook_config_resolved.json   immutable (same)
        producer_status.json             mutable
        latest/product_status.json       mutable
        latest/spectra_preview.npz       mutable
        latest/tp_tail.npz               mutable, TP not yet in a closed chunk
        timeseries/tp_chunk_000001.npz   immutable once closed
        flags/done.flag | abort.flag | error.flag

    <mirror_root>/mirror_status.json     analysis-PC local, never synced

Every file is written to ``<name>.tmp`` and renamed, so readers and rsync never
see a half-written file.
"""

from __future__ import annotations

import io
import json
import math
import os
import re
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

import numpy as np

CHUNK_PATTERN = re.compile(r"^tp_chunk_(\d{6})\.npz$")
FLAG_NAMES = ("done", "abort", "error")


def json_safe(value: Any) -> Any:
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, (np.floating,)):
        v = float(value)
        return v if math.isfinite(v) else None
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, np.ndarray):
        return [json_safe(v) for v in value.tolist()]
    if isinstance(value, Mapping):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    return value


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("wb") as f:
        f.write(data)
    os.replace(tmp, path)


def atomic_write_json(path: Path, obj: Any) -> None:
    text = json.dumps(json_safe(obj), ensure_ascii=False, indent=1, sort_keys=True)
    atomic_write_bytes(path, (text + "\n").encode("utf-8"))


def atomic_write_npz(path: Path, arrays: Mapping[str, np.ndarray]) -> None:
    buffer = io.BytesIO()
    np.savez(buffer, **{k: np.asarray(v) for k, v in arrays.items()})
    atomic_write_bytes(path, buffer.getvalue())


def read_json(path: Path, default: Any = None) -> Any:
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, ValueError):
        return default


def read_npz(path: Path) -> Optional[Dict[str, np.ndarray]]:
    try:
        with np.load(path, allow_pickle=False) as data:
            return {k: data[k] for k in data.files}
    except (FileNotFoundError, ValueError, OSError):
        return None


def safe_session_id(record_name: str) -> str:
    text = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(record_name).strip("/"))
    return text.strip("._") or "session"


class SessionPaths:
    def __init__(self, root: os.PathLike, session_id: str) -> None:
        self.root = Path(root)
        self.session_id = session_id
        self.dir = self.root / "sessions" / session_id

    manifest = property(lambda self: self.dir / "manifest.json")
    catalog = property(lambda self: self.dir / "product_catalog.json")
    config = property(lambda self: self.dir / "quicklook_config_resolved.json")
    producer_status = property(lambda self: self.dir / "producer_status.json")
    latest = property(lambda self: self.dir / "latest")
    product_status = property(lambda self: self.dir / "latest" / "product_status.json")
    spectra = property(lambda self: self.dir / "latest" / "spectra_preview.npz")
    tp_tail = property(lambda self: self.dir / "latest" / "tp_tail.npz")
    timeseries = property(lambda self: self.dir / "timeseries")
    flags = property(lambda self: self.dir / "flags")

    def chunk(self, index: int) -> Path:
        return self.timeseries / f"tp_chunk_{index:06d}.npz"

    def chunk_paths(self) -> List[Path]:
        if not self.timeseries.is_dir():
            return []
        paths = [p for p in self.timeseries.iterdir() if CHUNK_PATTERN.match(p.name)]
        return sorted(paths)

    def set_flag(self, name: str, message: str = "") -> None:
        atomic_write_bytes(self.flags / f"{name}.flag", (message + "\n").encode())

    def flags_set(self) -> List[str]:
        return [n for n in FLAG_NAMES if (self.flags / f"{n}.flag").exists()]


def current_session_path(root: os.PathLike) -> Path:
    return Path(root) / "current_session.json"


def source_status_path(root: os.PathLike) -> Path:
    return Path(root) / "source_status.json"


def mirror_status_path(root: os.PathLike) -> Path:
    return Path(root) / "mirror_status.json"


def list_sessions(root: os.PathLike) -> List[str]:
    base = Path(root) / "sessions"
    if not base.is_dir():
        return []
    return sorted(
        (p.name for p in base.iterdir() if (p / "manifest.json").exists()),
        key=lambda name: (base / name / "manifest.json").stat().st_mtime,
    )


def tp_arrays_to_npz(per_product: List[Dict[str, np.ndarray]]) -> Dict[str, np.ndarray]:
    """Pack per-product TP arrays as ``t_<i>``, ``tp_<i>``, ``m_<i>``, ``f_<i>``."""

    out: Dict[str, np.ndarray] = {"n_products": np.asarray(len(per_product))}
    for i, arrays in enumerate(per_product):
        out[f"t_{i}"] = arrays["time"]
        out[f"tp_{i}"] = arrays["tp"]
        out[f"m_{i}"] = arrays["mode"]
        out[f"f_{i}"] = arrays["finite"]
    return out


def npz_to_tp_arrays(data: Mapping[str, np.ndarray]) -> List[Dict[str, np.ndarray]]:
    n = int(np.asarray(data.get("n_products", 0)))
    out = []
    for i in range(n):
        out.append(
            {
                "time": data[f"t_{i}"],
                "tp": data[f"tp_{i}"],
                "mode": data[f"m_{i}"],
                "finite": data[f"f_{i}"],
            }
        )
    return out
