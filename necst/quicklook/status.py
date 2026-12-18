"""Product status evaluation (kept separate from data-source / sync status).

Rules from ``docs/quicklook``:

* current RMS alone never makes a product ``warn``;
* comparison is relative within a family (median of the running-mean RMS);
* too few completed spectra -> ``unknown``;
* explicit non-finite data or missing TP -> ``warn``;
* sync lag or a stopped rsync never changes product status.
"""

from __future__ import annotations

import math
from typing import Dict, List, Mapping, Sequence

from .accumulator import OBSMODE_NAMES, ProductAccumulator

WATCH_RATIO = 1.5
WARN_RATIO = 2.5
MIN_COMPLETED = 2


def _median(values: Sequence[float]) -> float:
    finite = sorted(v for v in values if math.isfinite(v))
    if not finite:
        return float("nan")
    mid = len(finite) // 2
    if len(finite) % 2:
        return finite[mid]
    return 0.5 * (finite[mid - 1] + finite[mid])


def _num(value: float) -> object:
    return float(value) if math.isfinite(value) else None


def evaluate(accumulators: Mapping[str, ProductAccumulator]) -> List[Dict[str, object]]:
    families: Dict[str, List[float]] = {}
    for acc in accumulators.values():
        families.setdefault(acc.product.family_id, []).append(acc.mean_rms)
    family_median = {k: _median(v) for k, v in families.items()}

    rows: List[Dict[str, object]] = []
    for product_id, acc in accumulators.items():
        status, reasons = "ok", []
        ratio = float("nan")
        if acc.n_records == 0:
            status, reasons = "unknown", ["no data yet"]
        else:
            if not math.isfinite(acc.latest_tp):
                status = "warn"
                reasons.append("latest TP is not finite")
            if acc.n_nonfinite_records:
                status = "warn"
                reasons.append(f"{acc.n_nonfinite_records} records with NaN channels")
            if acc.product.kind == "spectrum":
                median = family_median.get(acc.product.family_id, float("nan"))
                if math.isfinite(acc.mean_rms) and math.isfinite(median) and median > 0:
                    ratio = acc.mean_rms / median
                if acc.n_completed < MIN_COMPLETED:
                    if status == "ok":
                        status = "unknown"
                    reasons.append(
                        f"{acc.n_completed} completed spectra (need {MIN_COMPLETED})"
                    )
                elif math.isfinite(ratio) and ratio >= WARN_RATIO:
                    status = "warn"
                    reasons.append(f"RMS {ratio:.1f}x family median")
                elif math.isfinite(ratio) and ratio >= WATCH_RATIO and status == "ok":
                    status = "watch"
                    reasons.append(f"RMS {ratio:.1f}x family median")
                if acc.calibration_state in ("invalid", "partial"):
                    status = "warn"
                    reasons.append(f"{acc.calibration_state} HOT/OFF calibration")
                elif not math.isfinite(acc.mean_rms) and status == "ok":
                    status = "unknown"
                    reasons.append("no finite calibrated RMS")
                if acc.n_uncalibrated:
                    reasons.append(f"{acc.n_uncalibrated} ON units without HOT/OFF")
        rows.append(
            {
                "product_id": product_id,
                "status": status,
                "reason": "; ".join(reasons),
                "current_rms_K": _num(acc.current_rms),
                "running_mean_rms_K": _num(acc.mean_rms),
                "relative_rms_ratio": _num(ratio),
                "n_completed_spectra": acc.n_completed,
                "calibration_state": acc.calibration_state,
                "n_invalid_calibration": acc.n_invalid_calibration,
                "n_records": acc.n_records,
                "latest_tp_raw": _num(acc.latest_tp),
                "latest_obsmode": OBSMODE_NAMES.get(acc.latest_code, "OTHER"),
                "latest_time_unix": _num(acc.latest_time),
            }
        )
    return rows
