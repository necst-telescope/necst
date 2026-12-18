"""Quicklook viewer service: JSON API over the data contract plus the web UI.

Same structure as the NECST operator console and progress UI: a stdlib
``ThreadingHTTPServer`` and a browser that polls ``/api/*``. The server only
reads files, so it works both on the spectrometer PC (direct local) and on the
analysis PC (rsync mirror). TP binning is done here so that the browser never
holds every dump of a long observation.
"""

from __future__ import annotations

import json
import logging
import math
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import numpy as np

from .accumulator import OBSMODE_NAMES, OTHER_CODE
from .mirror import SyncThresholds, classify
from .contract import (
    SessionPaths,
    current_session_path,
    json_safe,
    list_sessions,
    mirror_status_path,
    npz_to_tp_arrays,
    read_json,
    read_npz,
    source_status_path,
)

logger = logging.getLogger("necst.quicklook.viewer")

WEB_ROOT = Path(__file__).resolve().parent / "web"
VIEW_SECONDS = {"last60": 60.0, "last300": 300.0, "last600": 600.0, "last900": 900.0}
MAX_BINS = 2000
CONTENT_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
}


class SessionCache:
    """Caches closed TP chunks (immutable) and concatenated series per session."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._chunks: Dict[str, Tuple[float, List[Dict[str, np.ndarray]]]] = {}
        self._series: Dict[str, Tuple[Tuple, List[Dict[str, np.ndarray]]]] = {}

    def _chunk(self, path: Path) -> List[Dict[str, np.ndarray]]:
        key = str(path)
        mtime = path.stat().st_mtime
        cached = self._chunks.get(key)
        if cached and cached[0] == mtime:
            return cached[1]
        data = read_npz(path)
        arrays = npz_to_tp_arrays(data) if data else []
        self._chunks[key] = (mtime, arrays)
        return arrays

    def tp_series(self, paths: SessionPaths) -> List[Dict[str, np.ndarray]]:
        with self._lock:
            generation = paths.active_generation()
            cached = self._series.get(paths.session_id)
            last_consistent = cached[1] if cached and cached[0][0] == generation else []
            try:
                tail_mtime = paths.tp_tail.stat().st_mtime_ns
            except FileNotFoundError:
                tail_mtime = 0
            tail = read_npz(paths.tp_tail)
            if generation:
                # rsync can receive a new tail before its immutable chunks.
                # Keep the last complete view of this generation in that case.
                if not tail or str(tail.get("producer_generation", "")) != generation:
                    return last_consistent
                watermark = int(tail.get("closed_through", 0))
                chunk_paths = [
                    paths.chunk(i, generation) for i in range(1, watermark + 1)
                ]
                if any(not p.is_file() for p in chunk_paths):
                    return last_consistent
            else:
                # Read recordings from before producer generations were introduced.
                chunk_paths = paths.chunk_paths("")
            key = (generation, tuple(p.name for p in chunk_paths), tail_mtime)
            if cached and cached[0] == key:
                return cached[1]
            parts = [self._chunk(p) for p in chunk_paths]
            if generation and any(not p for p in parts):
                return last_consistent
            if tail:
                parts.append(npz_to_tp_arrays(tail))
            n = max((len(p) for p in parts), default=0)
            series = []
            for i in range(n):
                pieces = [p[i] for p in parts if i < len(p) and p[i]["time"].size]
                if pieces:
                    merged = {
                        k: np.concatenate([x[k] for x in pieces]) for k in pieces[0]
                    }
                    order = np.argsort(merged["time"], kind="stable")
                    merged = {k: v[order] for k, v in merged.items()}
                else:
                    merged = {
                        "time": np.zeros(0),
                        "tp": np.zeros(0, np.float32),
                        "mode": np.zeros(0, np.uint8),
                        "finite": np.zeros(0, np.float32),
                    }
                series.append(merged)
            self._series[paths.session_id] = (key, series)
            return series


def _round_list(values: Optional[np.ndarray], digits: int = 5) -> Optional[List[Any]]:
    if values is None:
        return None
    out = []
    for v in np.asarray(values, dtype=float).tolist():
        if math.isfinite(v):
            out.append(float(f"{v:.{digits}g}"))
        else:
            out.append(None)
    return out


def bin_series(
    time_s: np.ndarray, values: np.ndarray, edges: np.ndarray
) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """NaN-aware per-bin mean, min and max."""

    nb = edges.size - 1
    idx = np.searchsorted(edges, time_s, side="right") - 1
    ok = (idx >= 0) & (idx < nb) & np.isfinite(values)
    idx, vals = idx[ok], values[ok].astype(float)
    total = np.bincount(idx, weights=vals, minlength=nb)
    count = np.bincount(idx, minlength=nb)
    with np.errstate(invalid="ignore", divide="ignore"):
        mean = np.where(count > 0, total / np.maximum(count, 1), np.nan)
    vmin = np.full(nb, np.inf)
    vmax = np.full(nb, -np.inf)
    np.minimum.at(vmin, idx, vals)
    np.maximum.at(vmax, idx, vals)
    vmin[count == 0] = np.nan
    vmax[count == 0] = np.nan
    return mean, vmin, vmax


def bin_modes(time_s: np.ndarray, modes: np.ndarray, edges: np.ndarray) -> np.ndarray:
    nb = edges.size - 1
    out = np.full(nb, OTHER_CODE, dtype=int)
    if time_s.size == 0:
        return out
    idx = np.searchsorted(edges, time_s, side="right") - 1
    ok = (idx >= 0) & (idx < nb)
    counts = np.zeros((nb, OTHER_CODE + 1), dtype=int)
    np.add.at(counts, (idx[ok], np.minimum(modes[ok].astype(int), OTHER_CODE)), 1)
    has = counts.sum(axis=1) > 0
    out[has] = counts[has].argmax(axis=1)
    out[~has] = -1
    return out


class QuicklookViewer:
    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        self.cache = SessionCache()

    # ------------------------------------------------------------ helpers
    def session_id(self, query: Dict[str, List[str]]) -> Optional[str]:
        requested = (query.get("session") or [""])[0]
        sessions = list_sessions(self.root)
        if requested and requested in sessions:
            return requested
        current = (read_json(current_session_path(self.root), {}) or {}).get(
            "session_id"
        )
        if current in sessions:
            return current
        return sessions[-1] if sessions else None

    def data_source(self) -> Dict[str, Any]:
        """Sync state evaluated *now* (a dead mirror loop must show as stale)."""

        now = time.time()
        source = read_json(source_status_path(self.root), {}) or {}
        producer_running = source.get("producer_state") not in ("stopped", None)
        mirror = read_json(mirror_status_path(self.root))
        if mirror:
            available = mirror.get("available_time_unix")
            lag = None
            if producer_running and isinstance(available, (int, float)):
                lag = max(0.0, now - float(available))
            mirror["sync_lag_sec"] = lag
            settings = mirror.get("thresholds") or {}
            defaults = SyncThresholds()
            thresholds = SyncThresholds(
                delayed_sec=settings.get("delayed_sec", defaults.delayed_sec),
                stale_sec=settings.get("stale_sec", defaults.stale_sec),
                disconnected_failures=settings.get(
                    "disconnected_failures", defaults.disconnected_failures
                ),
            )
            mirror["sync_state"] = classify(
                exit_code=mirror.get("last_sync_exit_code"),
                consecutive_failures=int(mirror.get("consecutive_failures") or 0),
                last_success_unix=mirror.get("last_success_unix"),
                sync_lag_sec=lag,
                now=now,
                thresholds=thresholds,
            )
            mirror["producer_state"] = source.get("producer_state")
            return mirror
        updated = source.get("updated_unix")
        age = (now - updated) if isinstance(updated, (int, float)) else None
        state = "live"
        if age is None:
            state = "starting"
        elif not producer_running:
            state = "idle"
        elif age > 30:
            state = "stale"
        elif age > 10:
            state = "delayed"
        return {
            "data_source_mode": "direct_local",
            "sync_lag_sec": 0.0,
            "sync_state": state,
            "producer_status_age_sec": age,
            "available_time_unix": source.get("latest_record_time_unix"),
        }

    # ---------------------------------------------------------------- api
    def api_sessions(self, query) -> Dict[str, Any]:
        out = []
        for sid in list_sessions(self.root):
            paths = SessionPaths(self.root, sid)
            manifest = read_json(paths.manifest, {}) or {}
            out.append(
                {
                    "session_id": sid,
                    "record_name": manifest.get("record_name"),
                    "observation_type": manifest.get("observation_type"),
                    "created_unix": manifest.get("created_unix"),
                    "flags": paths.flags_set(),
                }
            )
        current = read_json(current_session_path(self.root), {}) or {}
        return {"sessions": out[::-1], "current_session_id": current.get("session_id")}

    def api_state(self, query) -> Dict[str, Any]:
        sid = self.session_id(query)
        result: Dict[str, Any] = {
            "server_time_unix": time.time(),
            "session_id": sid,
            "data_source": self.data_source(),
        }
        if sid is None:
            return result
        paths = SessionPaths(self.root, sid)
        result.update(
            {
                "manifest": read_json(paths.manifest, {}),
                "catalog": read_json(paths.catalog, {}),
                "config": read_json(paths.config, {}),
                "product_status": read_json(paths.product_status, {}),
                "producer_status": read_json(paths.producer_status, {}),
                "flags": paths.flags_set(),
            }
        )
        return result

    def api_tp(self, query) -> Dict[str, Any]:
        sid = self.session_id(query)
        if sid is None:
            return {"session_id": None, "products": []}
        view = (query.get("view") or ["overview"])[0]
        bins = int((query.get("bins") or ["720"])[0])
        bins = max(10, min(MAX_BINS, bins))
        scale = (query.get("scale") or ["raw"])[0]
        series = self.cache.tp_series(SessionPaths(self.root, sid))
        nonempty = [s for s in series if s["time"].size]
        if not nonempty:
            return {"session_id": sid, "products": [], "bins": 0}
        t_first = min(float(s["time"][0]) for s in nonempty)
        t_last = max(float(s["time"][-1]) for s in nonempty)
        ref = max(nonempty, key=lambda s: s["time"].size)
        if view in VIEW_SECONDS:
            t0 = max(t_first, t_last - VIEW_SECONDS[view])
        elif view == "current":
            t0 = self._current_block_start(ref, t_first)
        else:
            t0 = t_first
        t1 = max(t_last, t0 + 1e-3)
        # Never use bins shorter than the dump interval (avoids striped plots).
        if ref["time"].size > 1:
            dt = float(np.median(np.diff(ref["time"][-200:])))
            if dt > 0:
                bins = max(1, min(bins, int(math.ceil((t1 - t0) / dt))))
        edges = np.linspace(t0, t1 + 1e-6, bins + 1)
        products = []
        for s in series:
            values = s["tp"].astype(float)
            if scale == "log":
                with np.errstate(invalid="ignore", divide="ignore"):
                    values = np.log10(np.where(values > 0, values, np.nan))
            elif scale == "modeNorm":
                values = self._mode_normalised(values, s["mode"])
            mean, vmin, vmax = bin_series(s["time"], values, edges)
            products.append(
                {
                    "mean": _round_list(mean),
                    "min": _round_list(vmin),
                    "max": _round_list(vmax),
                }
            )
        modes = bin_modes(ref["time"], ref["mode"], edges)
        return {
            "session_id": sid,
            "view": view,
            "scale": scale,
            "t_first_unix": t_first,
            "t_start_unix": t0,
            "t_end_unix": t1,
            "bins": bins,
            "bin_sec": (t1 - t0) / bins,
            "obsmode": [
                OBSMODE_NAMES.get(int(m), "OTHER") if m >= 0 else None for m in modes
            ],
            "products": products,
        }

    @staticmethod
    def _current_block_start(ref: Dict[str, np.ndarray], default: float) -> float:
        """Start of the latest HOT/OFF/ON sequence (last HOT before now)."""

        modes = ref["mode"]
        hot = np.nonzero(modes == 0)[0]
        if hot.size == 0:
            return max(default, float(ref["time"][-1]) - 300.0)
        last = hot[-1]
        while last > 0 and modes[last - 1] == 0:
            last -= 1
        return float(ref["time"][last])

    @staticmethod
    def _mode_normalised(values: np.ndarray, modes: np.ndarray) -> np.ndarray:
        out = np.full(values.shape, np.nan)
        for code in np.unique(modes):
            sel = modes == code
            finite = values[sel][np.isfinite(values[sel])]
            if finite.size:
                median = np.median(finite)
                if median != 0:
                    out[sel] = values[sel] / median
        return out

    def api_spectra(self, query) -> Dict[str, Any]:
        sid = self.session_id(query)
        if sid is None:
            return {"session_id": None, "products": []}
        paths = SessionPaths(self.root, sid)
        selected = (query.get("product") or [""])[0]
        catalog = read_json(paths.catalog, {}) or {}
        ids = [p["product_id"] for p in catalog.get("products", [])]
        status = read_json(paths.product_status, {}) or {}
        meta = {m.get("product_id"): m for m in status.get("spectra", [])}
        data = read_npz(paths.spectra) or {}
        n = int(np.asarray(data.get("n_products", 0)))
        products = []
        for i in range(n):
            pid = ids[i] if i < len(ids) else str(i)
            entry: Dict[str, Any] = {"product_id": pid, "meta": meta.get(pid, {})}
            for key in ("axis", "cur", "mean"):
                arr = data.get(f"{key}_{i}")
                entry[key] = _round_list(arr) if arr is not None and arr.size else None
            if pid == selected:
                for key in ("hot", "off", "on"):
                    arr = data.get(f"{key}_{i}")
                    entry[key] = (
                        _round_list(arr) if arr is not None and arr.size else None
                    )
            products.append(entry)
        return {"session_id": sid, "products": products}


def make_handler(viewer: QuicklookViewer):
    routes = {
        "/api/sessions": viewer.api_sessions,
        "/api/state": viewer.api_state,
        "/api/tp": viewer.api_tp,
        "/api/spectra": viewer.api_spectra,
    }

    class Handler(BaseHTTPRequestHandler):
        server_version = "NECSTQuicklook/1"

        def log_message(self, fmt: str, *args: Any) -> None:  # quiet polling
            logger.debug(fmt % args)

        def _send(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            route = routes.get(parsed.path)
            if route is not None:
                try:
                    payload = route(parse_qs(parsed.query))
                    body = json.dumps(json_safe(payload), separators=(",", ":"))
                    self._send(HTTPStatus.OK, body.encode(), "application/json")
                except Exception as exc:  # report, keep serving
                    logger.exception("quicklook api failed")
                    body = json.dumps({"error": f"{type(exc).__name__}: {exc}"})
                    self._send(
                        HTTPStatus.INTERNAL_SERVER_ERROR,
                        body.encode(),
                        "application/json",
                    )
                return
            name = "index.html" if parsed.path in ("/", "") else parsed.path.lstrip("/")
            path = (WEB_ROOT / name).resolve()
            try:
                path.relative_to(WEB_ROOT)
            except ValueError:
                self._send(HTTPStatus.NOT_FOUND, b"not found", "text/plain")
                return
            if not path.is_file():
                self._send(HTTPStatus.NOT_FOUND, b"not found", "text/plain")
                return
            ctype = CONTENT_TYPES.get(path.suffix, "application/octet-stream")
            self._send(HTTPStatus.OK, path.read_bytes(), ctype)

    return Handler


def serve(root: Path, host: str = "127.0.0.1", port: int = 8094) -> ThreadingHTTPServer:
    viewer = QuicklookViewer(root)
    server = ThreadingHTTPServer((host, port), make_handler(viewer))
    server.daemon_threads = True
    return server
