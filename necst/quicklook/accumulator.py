"""Per-product accumulation: TP time series, spectrum units and running mean.

Rules (``docs/quicklook``):

* TP is appended for every complete record, in every OBSMODE.
* Spectra are updated per *completed unit*: a finished ON block
  (``completed_on``) or a finished integration window inside ON
  (``integration_window``, used for OTF / radio-pointing scans).
* Rough calibration is chopper-wheel style with the latest HOT and OFF blocks:
  ``Ta* = T_hot * (ON - OFF) / (HOT - OFF)``.
* The running mean is the incremental mean of the same calibrated units that are
  shown as "current", so current and mean always come from one stream:
  ``mean += (current - mean) / count`` (per channel, NaN aware).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np

from .catalog import Product
from .config import ResolvedProductConfig

OBSMODE_CODES = {"HOT": 0, "OFF": 1, "ON": 2, "SKY": 3}
OTHER_CODE = 4
OBSMODE_NAMES = {v: k for k, v in OBSMODE_CODES.items()}
OBSMODE_NAMES[OTHER_CODE] = "OTHER"
MAX_PENDING_UNITS = 8


def obsmode_code(position: str) -> int:
    key = str(position or "").strip().upper()
    if key in ("R", "HOT_LOAD"):
        key = "HOT"
    return OBSMODE_CODES.get(key, OTHER_CODE)


def downsample(spectrum: Optional[np.ndarray], points: int) -> Optional[np.ndarray]:
    """Block-average a spectrum to ``points`` samples (NaN aware)."""

    if spectrum is None:
        return None
    spectrum = np.asarray(spectrum, dtype=float)
    n = spectrum.size
    if points <= 0 or n <= points:
        return spectrum.copy()
    edges = np.linspace(0, n, points + 1).astype(int)
    out = np.full(points, np.nan)
    for i in range(points):
        block = spectrum[edges[i] : edges[i + 1]]
        finite = block[np.isfinite(block)]
        if finite.size:
            out[i] = finite.mean()
    return out


def _ranges_values(spectrum: np.ndarray, ranges: Sequence[Sequence[int]]) -> np.ndarray:
    parts = [spectrum[int(a) : int(b)] for a, b in ranges if int(b) > int(a)]
    if not parts:
        return np.zeros(0)
    return np.concatenate(parts)


def baseline_rms(
    spectrum: Optional[np.ndarray], ranges: Sequence[Sequence[int]]
) -> float:
    """RMS in line-free ranges after removing a constant baseline."""

    if spectrum is None or not ranges:
        return float("nan")
    values = _ranges_values(np.asarray(spectrum, dtype=float), ranges)
    values = values[np.isfinite(values)]
    if values.size < 2:
        return float("nan")
    return float(np.std(values - values.mean(), ddof=1))


@dataclass
class Segment:
    """Consecutive records with the same OBSMODE and observation id."""

    code: int
    obs_id: str
    start_time: float
    last_time: float
    total: Optional[np.ndarray] = None
    count: Optional[np.ndarray] = None
    n_records: int = 0

    def add(self, time: float, spectrum: Optional[np.ndarray]) -> None:
        self.last_time = time
        self.n_records += 1
        if spectrum is None:
            return
        finite = np.isfinite(spectrum)
        if self.total is None:
            self.total = np.zeros(spectrum.size)
            self.count = np.zeros(spectrum.size)
        self.total[finite] += spectrum[finite]
        self.count[finite] += 1

    def mean(self) -> Optional[np.ndarray]:
        if self.total is None:
            return None
        with np.errstate(invalid="ignore", divide="ignore"):
            return np.where(self.count > 0, self.total / self.count, np.nan)

    @property
    def duration(self) -> float:
        """Covered time including one sample interval (n records x dt)."""

        span = max(0.0, self.last_time - self.start_time)
        if self.n_records > 1:
            return span * self.n_records / (self.n_records - 1)
        return span


@dataclass
class SpectrumUnit:
    start_time: float
    stop_time: float
    n_records: int
    raw_on: np.ndarray
    obs_id: str


class ProductAccumulator:
    """All quicklook state of one product. Fed in time order."""

    def __init__(
        self,
        product: Product,
        config: ResolvedProductConfig,
        *,
        integration_sec: Optional[float] = None,
    ) -> None:
        self.product = product
        self.config = config
        self.integration_sec = float(
            integration_sec
            if integration_sec is not None
            else config.otf_spectrum_integration_sec
        )
        self.integration_mode = config.spectrum_update_mode == "integration_window"
        # TP time series not yet flushed to a chunk.
        self.tp_time: List[float] = []
        self.tp_value: List[float] = []
        self.tp_mode: List[int] = []
        self.tp_finite: List[float] = []
        self.n_records = 0
        self.n_nonfinite_records = 0
        self.latest_time = float("nan")
        self.latest_tp = float("nan")
        self.latest_code = OTHER_CODE
        self.latest_obs_id = ""
        self.segment: Optional[Segment] = None
        self.unit: Optional[Segment] = None
        self.raw_ref: Dict[str, Optional[np.ndarray]] = {
            "HOT": None,
            "OFF": None,
            "ON": None,
            "SKY": None,
        }
        self.raw_ref_time: Dict[str, float] = {}
        self.pending: List[SpectrumUnit] = []
        self.current: Optional[np.ndarray] = None
        self.current_unit: Optional[SpectrumUnit] = None
        self.mean: Optional[np.ndarray] = None
        self.mean_count: Optional[np.ndarray] = None
        self.n_completed = 0
        self.n_uncalibrated = 0
        self.n_invalid_calibration = 0
        self.calibration_state = "waiting"
        self.history_rms: List[Tuple[float, float, float]] = []

    # ------------------------------------------------------------------ input
    def tp_from_spectrum(self, spectrum: np.ndarray) -> Tuple[float, float]:
        values = _ranges_values(spectrum, self.config.tp_channel_ranges)
        if values.size == 0:
            values = spectrum
        finite = values[np.isfinite(values)]
        fraction = float(finite.size) / float(max(1, values.size))
        return (float(finite.mean()) if finite.size else float("nan")), fraction

    def add_records(
        self,
        times: np.ndarray,
        positions: Sequence[str],
        obs_ids: Sequence[str],
        spectra: Optional[np.ndarray] = None,
        tp_values: Optional[np.ndarray] = None,
    ) -> None:
        for i in range(len(times)):
            spectrum = None
            if spectra is not None:
                spectrum = np.asarray(spectra[i], dtype=float)
                tp, fraction = self.tp_from_spectrum(spectrum)
            else:
                tp = float(tp_values[i]) if tp_values is not None else float("nan")
                fraction = 1.0 if np.isfinite(tp) else 0.0
            self.add_record(
                float(times[i]), positions[i], obs_ids[i], spectrum, tp, fraction
            )

    def add_record(
        self,
        time: float,
        position: str,
        obs_id: str,
        spectrum: Optional[np.ndarray],
        tp: float,
        finite_fraction: float,
    ) -> None:
        code = obsmode_code(position)
        self.n_records += 1
        if finite_fraction < 1.0:
            self.n_nonfinite_records += 1
        self.tp_time.append(time)
        self.tp_value.append(tp)
        self.tp_mode.append(code)
        self.tp_finite.append(finite_fraction)
        self.latest_time = time
        self.latest_tp = tp
        self.latest_code = code
        self.latest_obs_id = obs_id

        if (
            self.segment is None
            or self.segment.code != code
            or self.segment.obs_id != obs_id
        ):
            self._close_segment()
            self.segment = Segment(code, obs_id, time, time)
            if code == OBSMODE_CODES["ON"]:
                self.unit = Segment(code, obs_id, time, time)
        self.segment.add(time, spectrum)
        if code == OBSMODE_CODES["ON"] and self.unit is not None:
            if (
                self.integration_mode
                and self.unit.n_records > 0
                and time - self.unit.start_time >= self.integration_sec - 1e-9
            ):
                self._close_unit()
                self.unit = Segment(code, obs_id, time, time)
            self.unit.add(time, spectrum)

    def finish(self) -> None:
        """Close the open segment at the end of a record (no more data)."""

        self._close_segment()
        self.segment = None

    # --------------------------------------------------------------- internal
    def _close_segment(self) -> None:
        seg = self.segment
        if seg is None or seg.n_records == 0:
            return
        name = OBSMODE_NAMES.get(seg.code, "OTHER")
        if name in ("HOT", "OFF", "SKY"):
            mean = seg.mean()
            if mean is not None:
                self.raw_ref[name] = mean
                self.raw_ref_time[name] = seg.last_time
            if name in ("HOT", "OFF"):
                self._calibrate_pending()
        elif name == "ON":
            if self.unit is not None and self.unit.n_records > 0:
                keep = (not self.integration_mode) or (
                    self.unit.duration >= 0.5 * self.integration_sec - 1e-6
                )
                if keep:
                    self._close_unit()
            self.unit = None

    def _close_unit(self) -> None:
        unit = self.unit
        if unit is None or unit.n_records == 0:
            return
        raw = unit.mean()
        if raw is None:
            return
        self.raw_ref["ON"] = raw
        self.raw_ref_time["ON"] = unit.last_time
        self.pending.append(
            SpectrumUnit(
                unit.start_time, unit.last_time, unit.n_records, raw, unit.obs_id
            )
        )
        if len(self.pending) > MAX_PENDING_UNITS:
            self.pending.pop(0)
            self.n_uncalibrated += 1
        self._calibrate_pending()

    def _calibrate_pending(self) -> None:
        hot, off = self.raw_ref["HOT"], self.raw_ref["OFF"]
        if hot is None or off is None or not self.pending:
            return
        for unit in self.pending:
            if (
                unit.raw_on.size != hot.size
                or hot.size != off.size
                or not np.isfinite(self.config.t_hot_k)
                or self.config.t_hot_k <= 0
            ):
                self.n_invalid_calibration += 1
                self.calibration_state = "invalid"
                continue
            with np.errstate(invalid="ignore", divide="ignore", over="ignore"):
                denom = hot - off
                valid = np.isfinite(denom) & (denom > 0)
                cal = np.full(unit.raw_on.shape, np.nan)
                np.divide(
                    self.config.t_hot_k * (unit.raw_on - off),
                    denom,
                    out=cal,
                    where=valid,
                )
            finite = np.isfinite(cal)
            if not finite.any():
                self.n_invalid_calibration += 1
                self.calibration_state = "invalid"
                continue
            cal[~finite] = np.nan
            self.calibration_state = "valid" if finite.all() else "partial"
            self._add_completed(unit, cal)
        self.pending = []

    def _add_completed(self, unit: SpectrumUnit, cal: np.ndarray) -> None:
        self.current = cal
        self.current_unit = unit
        self.n_completed += 1
        finite = np.isfinite(cal)
        if self.mean is None:
            self.mean = np.full(cal.size, np.nan)
            self.mean_count = np.zeros(cal.size)
        self.mean_count[finite] += 1
        prev = np.where(np.isfinite(self.mean), self.mean, 0.0)
        updated = prev + (cal - prev) / np.maximum(self.mean_count, 1)
        self.mean = np.where(finite, updated, self.mean)
        self.history_rms.append((unit.stop_time, self.current_rms, self.mean_rms))
        if len(self.history_rms) > 5000:
            self.history_rms = self.history_rms[-5000:]

    # ---------------------------------------------------------------- outputs
    @property
    def current_rms(self) -> float:
        return baseline_rms(self.current, self.config.rms_channel_ranges)

    @property
    def mean_rms(self) -> float:
        return baseline_rms(self.mean, self.config.rms_channel_ranges)

    def clear_tp(self) -> None:
        """Release the samples after the caller has written the chunk."""

        self.tp_time, self.tp_value, self.tp_mode, self.tp_finite = [], [], [], []

    def peek_tp(self) -> Dict[str, np.ndarray]:
        return {
            "time": np.asarray(self.tp_time, dtype=np.float64),
            "tp": np.asarray(self.tp_value, dtype=np.float32),
            "mode": np.asarray(self.tp_mode, dtype=np.uint8),
            "finite": np.asarray(self.tp_finite, dtype=np.float32),
        }

    def spectra_preview(self) -> Dict[str, object]:
        points = self.product.preview_points or self.product.saved_nchan
        axis = None
        if self.product.saved_nchan > 0:
            centres = downsample(
                np.arange(self.product.saved_nchan, dtype=float), points
            )
            axis = self.product.velocity_axis_kms(centres)
        unit = self.current_unit
        return {
            "product_id": self.product.product_id,
            "axis_kind": "velocity_kms" if self.product.has_velocity else "channel",
            "axis_preview": axis,
            "current": downsample(self.current, points),
            "mean": downsample(self.mean, points),
            "raw_hot": downsample(self.raw_ref["HOT"], points),
            "raw_off": downsample(self.raw_ref["OFF"], points),
            "raw_on": downsample(self.raw_ref["ON"], points),
            "current_unit_start_unix": unit.start_time if unit else None,
            "current_unit_stop_unix": unit.stop_time if unit else None,
            "current_unit_records": unit.n_records if unit else 0,
            "current_unit_kind": (
                "integration_window" if self.integration_mode else "completed_on"
            ),
            "n_completed_spectra": self.n_completed,
            "current_rms_K": self.current_rms,
            "running_mean_rms_K": self.mean_rms,
        }
