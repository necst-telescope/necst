"""QuicklookProducer: read-only sidecar that follows a NECSTDB record directory.

The producer never talks to the spectrometer or the recorder. It reads complete
records appended to the spectral tables, updates per-product accumulators and
writes the compact data contract. If it crashes or falls behind, data taking is
not affected (``docs/quicklook/xffts_reader_and_producer_boundary_ja.md``).
"""

from __future__ import annotations

import errno
import logging
import os
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

import numpy as np

from . import CONTRACT_SCHEMA_VERSION
from .accumulator import ProductAccumulator
from .catalog import (
    Product,
    build_products,
    find_snapshot,
    is_quicklook_table,
    read_toml_file,
)
from .config import resolve_product_config
from .contract import (
    SessionPaths,
    atomic_write_json,
    atomic_write_npz,
    current_session_path,
    read_json,
    safe_session_id,
    source_status_path,
    tp_arrays_to_npz,
)
from .necstdb_tail import NECSTDBTableTail, decode_text, list_tables
from .status import evaluate

logger = logging.getLogger("necst.quicklook.producer")

RECORDING_WINDOW_FILE_NAMES = ("recording_window_setup.toml",)
TIME_COLUMNS = ("time", "recorded_time")


def _find_file(record_dir: Path, names: Any) -> Optional[Path]:
    for name in names:
        direct = record_dir / name
        if direct.is_file():
            return direct
        for found in record_dir.glob(f"**/{name}"):
            if found.is_file():
                return found
    return None


def load_quicklook_section(
    record_dir: Path, explicit: Optional[os.PathLike] = None
) -> Dict[str, Any]:
    """``[quicklook]`` from an explicit TOML or the recorded window setup."""

    path = (
        Path(explicit)
        if explicit
        else _find_file(record_dir, RECORDING_WINDOW_FILE_NAMES)
    )
    if path is None:
        return {}
    try:
        data = read_toml_file(path)
    except Exception as exc:  # malformed TOML must not stop the producer
        logger.warning(f"cannot read quicklook settings from {path}: {exc}")
        return {}
    section = data.get("quicklook", data if explicit else {})
    return dict(section) if isinstance(section, Mapping) else {}


def _progress_for(record_dir: Path, progress_root: Optional[os.PathLike] = None):
    candidates = [record_dir / "observation_progress.json"]
    if progress_root:
        root = Path(progress_root)
        candidates.insert(0, root / record_dir.name / "observation_progress.json")
        candidates.append(root / "current_observation_progress.json")
    for path in candidates:
        data = read_json(path, {}) or {}
        if not isinstance(data, Mapping):
            continue
        obs = data.get("observation")
        if not isinstance(obs, Mapping):
            continue
        name = str(obs.get("record_name", "")).strip("/")
        if (name and name != record_dir.name) or (
            path.name.startswith("current_") and not name
        ):
            continue
        yield data


def observation_type_for(
    record_dir: Path, progress_root: Optional[os.PathLike] = None
) -> str:
    for data in _progress_for(record_dir, progress_root):
        obs = data["observation"]
        if obs.get("type"):
            return str(obs["type"]).upper()
    return ""


class QuicklookProducer:
    def __init__(
        self,
        record_dir: os.PathLike,
        output_root: os.PathLike,
        *,
        session_id: Optional[str] = None,
        quicklook_config: Optional[os.PathLike] = None,
        observation_type: Optional[str] = None,
        progress_root: Optional[os.PathLike] = None,
        preview_points: int = 512,
        chunk_sec: float = 60.0,
        write_interval_sec: float = 2.0,
        max_records_per_poll: int = 2000,
        integration_sec: Optional[float] = None,
    ) -> None:
        self.record_dir = Path(record_dir)
        self.output_root = Path(output_root)
        self.session_id = session_id or safe_session_id(self.record_dir.name)
        self.paths = SessionPaths(self.output_root, self.session_id)
        # Replaying raw inputs must not append to the previous run's output.
        self.generation = uuid.uuid4().hex
        self.quicklook_config = quicklook_config
        self.progress_root = progress_root
        self.observation_type = (observation_type or "").upper()
        self.preview_points = int(preview_points)
        self.chunk_sec = float(chunk_sec)
        self.write_interval_sec = float(write_interval_sec)
        self.max_records_per_poll = int(max_records_per_poll)
        self.integration_sec = integration_sec

        self.started_unix = time.time()
        self.products: List[Product] = []
        self.accumulators: Dict[str, ProductAccumulator] = {}
        self.tails: Dict[str, NECSTDBTableTail] = {}
        self.snapshot: Optional[Dict[str, Any]] = None
        self.snapshot_path: Optional[Path] = None
        self.section: Dict[str, Any] = {}
        self.known_tables: set = set()
        self.chunk_index = 0
        self.record_fault = ""
        self.chunk_start_time: Optional[float] = None
        self.last_write = 0.0
        self.last_new_data_unix = time.time()
        self.records_processed = 0
        self.state = "running"
        self.last_error = ""
        self.write_errors = 0
        self.finished = False

    # ---------------------------------------------------------------- setup
    def _load_inputs(self) -> None:
        if self.snapshot is None:
            path = find_snapshot(self.record_dir)
            if path is not None:
                try:
                    self.snapshot = read_toml_file(path)
                    self.snapshot_path = path
                except Exception as exc:
                    self.last_error = f"cannot read snapshot {path}: {exc}"
        if not self.section:
            self.section = load_quicklook_section(
                self.record_dir, self.quicklook_config
            )
        if not self.observation_type:
            self.observation_type = observation_type_for(
                self.record_dir, self.progress_root
            )

    def discover(self) -> bool:
        """Add products for tables that appeared since the last call."""

        tables = set(list_tables(self.record_dir))
        new_tables = tables - self.known_tables
        if not new_tables and self.products:
            return False
        self._load_inputs()
        tails: Dict[str, NECSTDBTableTail] = {}
        nchan: Dict[str, int] = {}
        for table in tables:
            if not is_quicklook_table(table):
                continue
            try:
                tail = self.tails.get(table) or NECSTDBTableTail(self.record_dir, table)
            except (OSError, ValueError) as exc:
                self.last_error = f"cannot open table {table}: {exc}"
                continue
            tails[table] = tail
            if "data" in tail.columns:
                shape = tail.dtype["data"].shape
                nchan[table] = int(shape[0]) if shape else 1
        candidates = build_products(self.snapshot, tails, nchan, self.preview_points)
        added = False
        for product in candidates:
            if product.product_id in self.accumulators:
                continue
            if product.kind == "spectrum" and nchan.get(product.table_name, 0) <= 1:
                product.kind = "tp"
            cfg = resolve_product_config(product, self.section, self.observation_type)
            self.products.append(product)
            self.accumulators[product.product_id] = ProductAccumulator(
                product, cfg, integration_sec=self.integration_sec
            )
            self.tails[product.table_name] = tails[product.table_name]
            added = True
        # Failed header reads must not suppress later discovery of that table.
        self.known_tables = {t for t in tables if not is_quicklook_table(t)} | set(
            tails
        )
        if added or not self.paths.manifest.exists():
            self._write_static()
        return added

    def _write_static(self) -> None:
        manifest = {
            "schema_version": CONTRACT_SCHEMA_VERSION,
            "session_id": self.session_id,
            "producer_generation": self.generation,
            "record_dir": str(self.record_dir),
            "record_name": self.record_dir.name,
            "observation_type": self.observation_type or "UNKNOWN",
            "snapshot_path": str(self.snapshot_path) if self.snapshot_path else None,
            "setup_id": (self.snapshot or {}).get("setup_id"),
            "created_unix": self.started_unix,
            "preview_points": self.preview_points,
            "chunk_sec": self.chunk_sec,
        }
        atomic_write_json(self.paths.manifest, manifest)
        atomic_write_json(
            self.paths.catalog,
            {
                "schema_version": CONTRACT_SCHEMA_VERSION,
                "products": [p.to_json() for p in self.products],
            },
        )
        atomic_write_json(
            self.paths.config,
            {
                "schema_version": CONTRACT_SCHEMA_VERSION,
                "source_quicklook_config": str(self.quicklook_config or ""),
                "observation_type": self.observation_type,
                "resolved_at_unix": time.time(),
                "products": [
                    self.accumulators[p.product_id].config.to_json()
                    for p in self.products
                ],
            },
        )
        atomic_write_json(
            current_session_path(self.output_root),
            {
                "session_id": self.session_id,
                "producer_generation": self.generation,
                "record_dir": str(self.record_dir),
                "state": "running",
                "updated_unix": time.time(),
            },
        )

    # ---------------------------------------------------------------- loop
    def step(self) -> int:
        """Read new records once. Returns the number of records processed."""

        if self.record_fault:
            self.state = "input_error"
            return 0
        if self.state == "output_error":
            # Preserve the pending batch and leave further records on disk
            # until the output volume can accept them again.
            if not self.flush() or self.state == "output_error":
                return 0
        self.discover()
        processed = 0
        for product in self.products:
            tail = self.tails.get(product.table_name)
            if tail is None:
                continue
            resets = tail.state.resets
            records = tail.poll(self.max_records_per_poll)
            if tail.state.resets != resets:
                self.record_fault = f"{tail.table_name} was replaced or truncated"
                self.state, self.last_error = "input_error", self.record_fault
                break
            if records.size == 0:
                continue
            try:
                self._feed(product, tail, records)
            except (KeyError, TypeError, ValueError) as exc:
                # This batch may already have modified an accumulator.
                # Stop this generation rather than replaying it into that state.
                self.record_fault = f"cannot decode {tail.table_name}: {exc}"
                self.state, self.last_error = "input_error", self.record_fault
                break
            processed += int(records.size)
        if processed:
            self.records_processed += processed
            self.last_new_data_unix = time.time()
        return processed

    def _feed(
        self, product: Product, tail: NECSTDBTableTail, records: np.ndarray
    ) -> None:
        names = set(tail.columns)
        time_col = next((c for c in TIME_COLUMNS if c in names), None)
        if time_col is None:
            raise ValueError("missing time column")
        times = np.asarray(records[time_col], dtype=float)
        positions = (
            [decode_text(v) for v in records["position"]]
            if "position" in names
            else ["OTHER"] * records.size
        )
        obs_ids = (
            [decode_text(v) for v in records["id"]]
            if "id" in names
            else [""] * records.size
        )
        acc = self.accumulators[product.product_id]
        if product.kind == "spectrum" and "data" in names:
            acc.add_records(times, positions, obs_ids, spectra=records["data"])
        else:
            column = "tp_mean" if "tp_mean" in names else "data"
            values = np.asarray(records[column], dtype=float).reshape(records.size, -1)
            acc.add_records(times, positions, obs_ids, tp_values=values[:, 0])

    def backlog(self) -> int:
        return sum(t.backlog for t in self.tails.values())

    def latest_record_time(self) -> float:
        times = [a.latest_time for a in self.accumulators.values() if a.n_records]
        return max(times) if times else float("nan")

    # ---------------------------------------------------------------- output
    def flush(self, force: bool = False, close_chunk: bool = False) -> bool:
        now = time.time()
        if not force and now - self.last_write < self.write_interval_sec:
            return True
        try:
            if self.state == "output_error":
                self.state = "input_error" if self.record_fault else "running"
            self._write_outputs(close_chunk=close_chunk)
            self.last_write = now
            return True
        except OSError as exc:
            self.write_errors += 1
            self.last_error = f"write failed: {exc}"
            self.state = "output_error"
            if exc.errno == errno.ENOSPC:
                self.last_error = "output disk full; quicklook output suspended"
            logger.error(self.last_error)
            return False

    def _write_outputs(self, close_chunk: bool) -> None:
        accs = [self.accumulators[p.product_id] for p in self.products]
        pending = [a.peek_tp() for a in accs]
        times = [p["time"] for p in pending if p["time"].size]
        if times:
            t_min = min(float(t[0]) for t in times)
            t_max = max(float(t[-1]) for t in times)
            if self.chunk_start_time is None:
                self.chunk_start_time = t_min
            if close_chunk or t_max - self.chunk_start_time >= self.chunk_sec:
                next_index = self.chunk_index + 1
                atomic_write_npz(
                    self.paths.chunk(next_index, self.generation),
                    tp_arrays_to_npz(pending),
                )
                self.chunk_index = next_index
                for acc in accs:
                    acc.clear_tp()
                self.chunk_start_time = None
                pending = [a.peek_tp() for a in accs]
        tail_snapshot = tp_arrays_to_npz(pending)
        tail_snapshot["producer_generation"] = np.asarray(self.generation)
        tail_snapshot["closed_through"] = np.asarray(self.chunk_index)
        atomic_write_npz(self.paths.tp_tail, tail_snapshot)

        spectra: Dict[str, np.ndarray] = {"n_products": np.asarray(len(accs))}
        meta: List[Dict[str, Any]] = []
        for i, acc in enumerate(accs):
            preview = acc.spectra_preview()
            for key, short in (
                ("axis_preview", "axis"),
                ("current", "cur"),
                ("mean", "mean"),
                ("raw_hot", "hot"),
                ("raw_off", "off"),
                ("raw_on", "on"),
            ):
                value = preview.pop(key)
                spectra[f"{short}_{i}"] = (
                    np.zeros(0, np.float32)
                    if value is None
                    else np.asarray(value, dtype=np.float32)
                )
            meta.append(preview)
        atomic_write_npz(self.paths.spectra, spectra)
        atomic_write_json(
            self.paths.product_status,
            {
                "updated_unix": time.time(),
                "latest_record_time_unix": self.latest_record_time(),
                "products": evaluate({a.product.product_id: a for a in accs}),
                "spectra": meta,
            },
        )
        self._write_status()

    def _write_status(self) -> None:
        now = time.time()
        latest = self.latest_record_time()
        status = {
            "producer_state": self.state,
            "session_id": self.session_id,
            "producer_generation": self.generation,
            "record_dir": str(self.record_dir),
            "observation_type": self.observation_type or "UNKNOWN",
            "records_processed": self.records_processed,
            "backlog_records": self.backlog(),
            "latest_record_time_unix": latest,
            "producer_lag_sec": (now - latest) if np.isfinite(latest) else None,
            "last_new_data_unix": self.last_new_data_unix,
            "n_products": len(self.products),
            "n_chunks": self.chunk_index,
            "write_errors": self.write_errors,
            "last_error": self.last_error,
            "tables": {
                name: {
                    "records_read": tail.state.records_read,
                    "resets": tail.state.resets,
                    "incomplete_tail_bytes": tail.incomplete_tail_bytes,
                }
                for name, tail in self.tails.items()
            },
            "updated_unix": now,
            "pid": os.getpid(),
        }
        atomic_write_json(self.paths.producer_status, status)
        atomic_write_json(source_status_path(self.output_root), status)

    def recording_finished(self) -> bool:
        """The progress writer marks finished after recorder-stop succeeds."""

        for data in _progress_for(self.record_dir, self.progress_root):
            lifecycle = data.get("lifecycle", {})
            if isinstance(lifecycle, Mapping) and lifecycle.get("state") == "finished":
                return True
        return False

    def _unprocessed_input(self) -> str:
        if self.record_fault:
            return self.record_fault
        sources = {
            p.stem
            for ext in ("*.data", "*.header")
            for p in self.record_dir.glob(ext)
            if is_quicklook_table(p.stem)
        }
        unopened = sources - self.tails.keys()
        if unopened:
            return "unopened recording tables: " + ", ".join(sorted(unopened))
        if not self.records_processed:
            return "no complete spectral or TP records processed"
        for name, tail in self.tails.items():
            if not tail.data_path.is_file() or not tail.header_path.is_file():
                return f"missing recording input: {name}"
            try:
                inode = tail.data_path.stat().st_ino
            except FileNotFoundError:
                return f"missing recording input: {name}"
            if tail.state.inode not in (-1, inode):
                return f"replaced recording input: {name}"
            available = tail.available_records()
            if tail.incomplete_tail_bytes:
                return f"partial recording record: {name}"
            if available != tail.state.records_read:
                return f"unprocessed or changed input: {name}"
        return ""

    def _report_failed_finish(self, reason: str, state: str) -> bool:
        self.state, self.last_error = state, reason
        try:
            self._write_status()
        except OSError:
            logger.warning("cannot write final producer status: %s", reason)
        return False

    def finish(self, flag: str = "done", message: str = "") -> bool:
        if self.finished:
            return True
        if flag == "done" and (reason := self._unprocessed_input()):
            return self._report_failed_finish(reason, "incomplete")
        for acc in self.accumulators.values():
            acc.finish()
        self.state = "stopped" if flag == "done" else flag
        if not self.flush(force=True, close_chunk=True):
            return self._report_failed_finish(self.last_error, "output_error")
        if flag == "done" and (reason := self._unprocessed_input()):
            return self._report_failed_finish(reason, "incomplete")
        try:
            current = read_json(current_session_path(self.output_root), {}) or {}
            if current.get("producer_generation") == self.generation:
                current.update({"state": self.state, "updated_unix": time.time()})
                atomic_write_json(current_session_path(self.output_root), current)
            self.paths.set_flag(
                flag, message, self.generation, closed_through=self.chunk_index
            )
        except OSError as exc:
            return self._report_failed_finish(
                f"cannot write final flags: {exc}", "output_error"
            )
        self.finished = True
        return True

    def run_once(self) -> bool:
        """Offline mode: process a finished recording, then publish completion."""

        while self.step():
            self.flush()
        return self.finish("done")

    def run_follow(
        self,
        *,
        poll_interval_sec: float = 0.5,
        idle_finish_sec: Optional[float] = None,
        should_stop=None,
    ) -> bool:
        """Follow the recording; an idle timeout or process stop is not completion."""

        while should_stop is None or not should_stop():
            try:
                processed = self.step()
                if self.state in ("error", "incomplete") and not self.record_fault:
                    self.state = "running"
                self.flush()
                if not self.backlog() and self.recording_finished():
                    if self.finish("done"):
                        return True
            except Exception as exc:  # keep running; raw recording is unaffected
                self.state = "error"
                self.last_error = f"{type(exc).__name__}: {exc}"
                logger.exception("quicklook producer step failed")
                try:
                    self._write_status()
                except OSError:
                    pass
                time.sleep(max(1.0, poll_interval_sec))
                continue
            idle = time.time() - self.last_new_data_unix
            if idle_finish_sec is not None and idle >= idle_finish_sec:
                return self.finish("abort", "idle timeout without confirmed completion")
            if not processed:
                time.sleep(poll_interval_sec)
        return self.finish("abort", "producer stopped while following the recorder")
