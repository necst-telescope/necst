"""Resolve the ``[quicklook]`` TOML section into per-product channel ranges.

The section lives in ``recording_window_setup.toml`` (or a separate file given
to the producer)::

    [quicklook.defaults]
    tp_ranges_kms = [[-30.0, 30.0]]
    rms_ranges_kms = [[-150.0, -90.0], [90.0, 150.0]]
    otf_spectrum_integration_sec = 5.0
    psw_grid_spectrum_update = "completed_on"
    t_hot_k = 300.0

    [[quicklook.groups]]
    recording_group = "xffts_board1_12co21"
    windows = ["12CO_J2_1"]
    tp_ranges_kms = [[-40.0, 40.0]]

Matching priority: group + window > group > window only > defaults. Viewer
preferences (replay speed, panel state, ...) never go into this section.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Mapping, Optional, Sequence

from .catalog import Product

BUILTIN_DEFAULTS: Dict[str, Any] = {
    "tp_ranges_kms": [[-30.0, 30.0]],
    "rms_ranges_kms": [[-150.0, -90.0], [90.0, 150.0]],
    "otf_spectrum_integration_sec": 5.0,
    "psw_grid_spectrum_update": "completed_on",
    "t_hot_k": 300.0,
    "status_profile": "relative_by_family",
}
INTEGRATION_WINDOW_MODES = {"OTF", "RADIO_POINTING_SCAN", "RADIOPOINTING_SCAN"}


@dataclass
class ResolvedProductConfig:
    product_id: str
    group_id: str
    range_basis: str
    tp_ranges_kms: List[List[float]]
    tp_channel_ranges: List[List[int]]
    rms_ranges_kms: List[List[float]]
    rms_channel_ranges: List[List[int]]
    spectrum_update_mode: str
    otf_spectrum_integration_sec: float
    t_hot_k: float
    status_profile: str
    validation_state: str = "ok"
    validation_messages: List[str] = field(default_factory=list)
    tp_range_basis: str = ""
    rms_range_basis: str = ""
    tp_effective_ranges_kms: List[List[float]] = field(default_factory=list)
    rms_effective_ranges_kms: List[List[float]] = field(default_factory=list)

    def to_json(self) -> Dict[str, Any]:
        return asdict(self)


def _ranges(value: Any) -> List[List[float]]:
    out: List[List[float]] = []
    if not isinstance(value, Sequence):
        return out
    for item in value:
        if isinstance(item, Sequence) and len(item) == 2:
            out.append([float(item[0]), float(item[1])])
    return out


def _match_groups(
    product: Product, groups: Sequence[Mapping[str, Any]]
) -> List[Mapping[str, Any]]:
    """Return matching groups ordered from least to most specific."""

    scored = []
    for order, group in enumerate(groups):
        rg = group.get("recording_group")
        windows = group.get("windows")
        group_hit = rg is not None and str(rg) == product.recording_group_id
        window_hit = isinstance(windows, Sequence) and product.window_id in [
            str(w) for w in windows
        ]
        if rg is not None and not group_hit:
            continue
        if windows is not None and not window_hit:
            continue
        if rg is None and windows is None:
            continue
        score = (2 if group_hit else 0) + (1 if window_hit else 0)
        scored.append((score, order, group))
    scored.sort(key=lambda x: (x[0], x[1]))
    return [g for _, _, g in scored]


def _default_channel_ranges(nchan: int) -> Dict[str, List[List[int]]]:
    """Fallback when velocity is unknown: centre half for TP, edges for RMS."""

    if nchan <= 0:
        return {"tp": [], "rms": []}
    edge = max(1, nchan // 20)
    tp = [[nchan // 4, max(nchan // 4 + 1, (3 * nchan) // 4)]]
    rms = [
        [edge, max(edge + 1, nchan // 5)],
        [min(nchan - edge - 1, (4 * nchan) // 5), nchan - edge],
    ]
    return {"tp": tp, "rms": rms}


def _effective_ranges(
    product: Product, channel_ranges: Sequence[Sequence[int]]
) -> List[List[float]]:
    vel = product.velocity_axis_kms()
    return [
        sorted((float(vel[start]), float(vel[stop - 1])))
        for start, stop in channel_ranges
    ]


def resolve_product_config(
    product: Product,
    section: Optional[Mapping[str, Any]],
    observation_type: str = "",
) -> ResolvedProductConfig:
    section = section or {}
    merged: Dict[str, Any] = dict(BUILTIN_DEFAULTS)
    merged.update(dict(section.get("defaults", {}) or {}))
    groups = section.get("groups", []) or []
    group_id = "defaults"
    for group in _match_groups(product, groups):
        merged.update({k: v for k, v in group.items() if k not in ("windows",)})
        group_id = str(group.get("recording_group") or group.get("windows"))

    mode = str(observation_type or "").upper()
    integration = mode in INTEGRATION_WINDOW_MODES
    messages: List[str] = []
    state = "ok"
    tp_kms = _ranges(merged.get("tp_ranges_kms"))
    rms_kms = _ranges(merged.get("rms_ranges_kms"))
    tp_ch: List[List[int]] = []
    rms_ch: List[List[int]] = []
    basis = "velocity"

    if product.kind == "spectrum" and product.has_velocity:
        for r in tp_kms:
            ch = product.velocity_range_to_saved_channels(*r)
            if ch is None:
                messages.append(f"TP range {r} km/s is outside the saved band")
            else:
                tp_ch.append(ch)
        for r in rms_kms:
            ch = product.velocity_range_to_saved_channels(*r)
            if ch is None:
                messages.append(f"RMS range {r} km/s is outside the saved band")
            else:
                rms_ch.append(ch)
    tp_basis = "velocity" if tp_ch else "channel"
    rms_basis = "velocity" if rms_ch else "channel"
    if product.kind == "spectrum":
        if not tp_ch or not rms_ch:
            fallback = _default_channel_ranges(product.saved_nchan)
            if not product.has_velocity:
                messages.append(
                    "no velocity axis; channel-based default ranges are used"
                )
            if not tp_ch:
                tp_ch = fallback["tp"]
            if not rms_ch:
                rms_ch = fallback["rms"]
        basis = tp_basis if tp_basis == rms_basis else "mixed"
        if messages or basis != "velocity":
            state = "warn"
    else:
        tp_basis = rms_basis = "not_applicable"

    return ResolvedProductConfig(
        product_id=product.product_id,
        group_id=group_id,
        range_basis=basis,
        tp_ranges_kms=tp_kms,
        tp_channel_ranges=tp_ch,
        rms_ranges_kms=rms_kms,
        rms_channel_ranges=rms_ch,
        spectrum_update_mode=(
            "integration_window"
            if integration
            else str(merged.get("psw_grid_spectrum_update", "completed_on"))
        ),
        otf_spectrum_integration_sec=float(
            merged.get("otf_spectrum_integration_sec", 5.0)
        ),
        t_hot_k=float(merged.get("t_hot_k", 300.0)),
        status_profile=str(merged.get("status_profile", "relative_by_family")),
        validation_state=state,
        validation_messages=messages,
        tp_range_basis=tp_basis,
        rms_range_basis=rms_basis,
        tp_effective_ranges_kms=(
            _effective_ranges(product, tp_ch) if tp_basis == "velocity" else []
        ),
        rms_effective_ranges_kms=(
            _effective_ranges(product, rms_ch) if rms_basis == "velocity" else []
        ),
    )


def resolve_all(
    products: Sequence[Product],
    section: Optional[Mapping[str, Any]],
    observation_type: str = "",
) -> Dict[str, ResolvedProductConfig]:
    return {
        p.product_id: resolve_product_config(p, section, observation_type)
        for p in products
    }
