"""Product catalog: which NECSTDB table becomes which quicklook product.

A product is one recorded stream (``stream_id``), i.e. spectrometer input x
recording window. Products are built from ``spectral_recording_snapshot.toml``
when the record directory has one. Spectral tables that the snapshot does not
describe (legacy ``data/spectral/<key>/board<N>`` recording) become channel-axis
products without velocity information.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional

import numpy as np

C_KM_PER_S = 299792.458
SNAPSHOT_FILE_NAMES = ("spectral_recording_snapshot.toml",)
_LEGACY_TABLE = re.compile(
    r"-data-(spectral|tp)-([A-Za-z0-9_]+?)-board(\d+)(?:__([A-Za-z0-9_.-]+))?$"
)


@dataclass
class Product:
    product_id: str
    table_name: str
    kind: str = "spectrum"  # "spectrum" or "tp"
    short_label: str = ""
    display_label: str = ""
    family_id: str = ""
    recording_group_id: str = ""
    stream_id: str = ""
    window_id: str = ""
    line_name: str = ""
    rest_frequency_ghz: Optional[float] = None
    frontend: str = ""
    lo_chain_id: str = ""
    beam_id: str = ""
    polarization: str = ""
    spectrometer_key: str = ""
    board_id: int = -1
    full_nchan: int = 0
    saved_ch_start: int = 0
    saved_nchan: int = 0
    sky_freq_ch0_hz: Optional[float] = None
    sky_freq_step_hz: Optional[float] = None
    velocity_definition: str = "radio"
    velocity_frame: str = "TOPOCENTRIC"
    vlsrk_correction_kms: Optional[float] = None
    velocity_min_kms: Optional[float] = None
    velocity_max_kms: Optional[float] = None
    preview_points: int = 0
    source: str = "snapshot"  # "snapshot" or "legacy_table"
    extra: Dict[str, Any] = field(default_factory=dict)

    @property
    def has_velocity(self) -> bool:
        return (
            self.rest_frequency_ghz is not None
            and self.sky_freq_ch0_hz is not None
            and self.sky_freq_step_hz is not None
        )

    def velocity_axis_kms(self, saved_index: Optional[np.ndarray] = None) -> np.ndarray:
        """Velocity of saved channels (radio/optical definition, LSRK if known)."""

        if saved_index is None:
            saved_index = np.arange(self.saved_nchan, dtype=float)
        if not self.has_velocity:
            return np.asarray(saved_index, dtype=float)
        full_ch = np.asarray(saved_index, dtype=float) + self.saved_ch_start
        freq = float(self.sky_freq_ch0_hz) + full_ch * float(self.sky_freq_step_hz)
        if self.vlsrk_correction_kms is not None:
            freq = freq / _doppler_factor(float(self.vlsrk_correction_kms))
        rest = float(self.rest_frequency_ghz) * 1e9
        if self.velocity_definition.lower() == "optical":
            return C_KM_PER_S * (rest / freq - 1.0)
        if self.velocity_definition.lower() == "relativistic":
            ratio2 = (freq / rest) ** 2
            return C_KM_PER_S * (1.0 - ratio2) / (1.0 + ratio2)
        return C_KM_PER_S * (1.0 - freq / rest)

    def velocity_range_to_saved_channels(
        self, vmin: float, vmax: float
    ) -> Optional[List[int]]:
        """Return ``[start, stop)`` saved-channel range covering a velocity range."""

        if self.saved_nchan <= 0:
            return None
        lo, hi = sorted((float(vmin), float(vmax)))
        vel = self.velocity_axis_kms()
        idx = np.nonzero((vel >= lo) & (vel <= hi))[0]
        if idx.size == 0:
            return None
        return [int(idx.min()), int(idx.max()) + 1]

    def to_json(self) -> Dict[str, Any]:
        data = asdict(self)
        data["has_velocity"] = self.has_velocity
        return data


def _doppler_factor(v_kms: float) -> float:
    beta = v_kms / C_KM_PER_S
    return math.sqrt((1.0 + beta) / (1.0 - beta))


def _toml_loads(text: str) -> Dict[str, Any]:
    try:
        import tomllib  # type: ignore[import-not-found]
    except ModuleNotFoundError:  # pragma: no cover - Python < 3.11
        import tomli as tomllib  # type: ignore[no-redef]
    return tomllib.loads(text)


def read_toml_file(path: Path) -> Dict[str, Any]:
    """Read TOML, tolerating comment headers that FileWriter prepends."""

    return _toml_loads(path.read_text(encoding="utf-8"))


def find_snapshot(record_dir: Path) -> Optional[Path]:
    for name in SNAPSHOT_FILE_NAMES:
        for candidate in (record_dir / name, *record_dir.glob(f"**/{name}")):
            if candidate.is_file():
                return candidate
    return None


def _float_or_none(value: Any) -> Optional[float]:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if math.isfinite(out) else None


def _sky_axis(
    stream: Mapping[str, Any], snapshot: Mapping[str, Any]
) -> Optional[List[float]]:
    axes = snapshot.get("frequency_axes", {}) or {}
    chains = snapshot.get("lo_chains", {}) or {}
    axis = axes.get(str(stream.get("frequency_axis_id", "")))
    if not isinstance(axis, Mapping):
        return None
    if "sky_freq_at_full_ch0_hz" in axis and "sky_freq_step_hz" in axis:
        return [float(axis["sky_freq_at_full_ch0_hz"]), float(axis["sky_freq_step_hz"])]
    chain = chains.get(str(stream.get("lo_chain", "")))
    if not isinstance(chain, Mapping) or "signed_lo_sum_hz" not in chain:
        return None
    sign = float(chain.get("if_frequency_sign", 1.0))
    try:
        start = float(chain["signed_lo_sum_hz"]) + sign * float(
            axis["if_freq_at_full_ch0_hz"]
        )
        step = sign * float(axis["if_freq_step_hz"])
    except (KeyError, TypeError, ValueError):
        return None
    return [start, step]


def _first_window(stream: Mapping[str, Any]) -> Dict[str, Any]:
    windows = stream.get("computed_windows")
    if isinstance(windows, list) and windows and isinstance(windows[0], Mapping):
        return dict(windows[0])
    text = stream.get("computed_windows_json")
    if text:
        try:
            parsed = json.loads(str(text))
        except ValueError:
            return {}
        if isinstance(parsed, list) and parsed and isinstance(parsed[0], Mapping):
            return dict(parsed[0])
    return {}


def table_suffix(db_table_path: str) -> str:
    return str(db_table_path).replace("/", "-").strip("-")


def _short_label(stream: Mapping[str, Any]) -> str:
    board = stream.get("board_id", "")
    window = stream.get("window_id") or stream.get("line_name") or ""
    pol = stream.get("polariza", "")
    beam = stream.get("beam_id", "")
    parts = [f"b{board}", str(window)]
    if beam and beam != "B00":
        parts.append(str(beam))
    if pol:
        parts.append(str(pol))
    return " ".join(p for p in parts if p)


def products_from_snapshot(
    snapshot: Mapping[str, Any], tables: Iterable[str]
) -> List[Product]:
    streams = snapshot.get("streams", {}) or {}
    table_list = list(tables)
    products: List[Product] = []
    for stream_id, stream in sorted(streams.items()):
        if not isinstance(stream, Mapping):
            continue
        mode = str(stream.get("recording_mode", "spectrum"))
        if mode not in ("spectrum", "tp"):
            continue
        if stream.get("enabled") is False:
            continue
        suffix = table_suffix(str(stream.get("db_table_path", "")))
        table = next(
            (t for t in table_list if suffix and (t == suffix or t.endswith(suffix))),
            None,
        )
        if table is None:
            continue
        window = _first_window(stream)
        axis = _sky_axis(stream, snapshot)
        rest_hz = _float_or_none(
            stream.get("rest_frequency_hz", window.get("rest_frequency_hz"))
        )
        full_nchan = int(stream.get("full_nchan", 0) or 0)
        start = int(stream.get("saved_ch_start", 0) or 0)
        stop = int(stream.get("saved_ch_stop", full_nchan) or full_nchan)
        product = Product(
            product_id=str(stream_id),
            table_name=table,
            kind=mode,
            short_label=_short_label(stream),
            display_label=(
                f"{stream_id} | {stream.get('line_name', '')} | "
                f"{stream.get('frontend', '')} board {stream.get('board_id', '')}"
            ),
            family_id=str(stream.get("window_id") or stream.get("line_name") or ""),
            recording_group_id=str(stream.get("stream_group_id", "")),
            stream_id=str(stream_id),
            window_id=str(stream.get("window_id", "")),
            line_name=str(stream.get("line_name", "")),
            rest_frequency_ghz=(rest_hz / 1e9) if rest_hz else None,
            frontend=str(stream.get("frontend", "")),
            lo_chain_id=str(stream.get("lo_chain", "")),
            beam_id=str(stream.get("beam_id", "")),
            polarization=str(stream.get("polariza", "")),
            spectrometer_key=str(stream.get("spectrometer_key", "")),
            board_id=int(stream.get("board_id", -1)),
            full_nchan=full_nchan,
            saved_ch_start=start,
            saved_nchan=int(stream.get("saved_nchan", stop - start) or (stop - start)),
            sky_freq_ch0_hz=axis[0] if axis else None,
            sky_freq_step_hz=axis[1] if axis else None,
            velocity_definition=str(window.get("velocity_definition", "radio")),
            velocity_frame=(
                "LSRK" if window.get("vlsrk_correction_applied") else "TOPOCENTRIC"
            ),
            vlsrk_correction_kms=(
                _float_or_none(window.get("vlsrk_correction_kms"))
                if window.get("vlsrk_correction_applied")
                else None
            ),
            source="snapshot",
        )
        if mode == "tp":
            product.saved_nchan = 0
        products.append(product)
    return products


def legacy_products(
    tables: Iterable[str], nchan_by_table: Mapping[str, int]
) -> List[Product]:
    products: List[Product] = []
    for table in tables:
        match = _LEGACY_TABLE.search(table)
        if match is None:
            continue
        kind = "tp" if match.group(1) == "tp" else "spectrum"
        key, board, window = match.group(2), int(match.group(3)), match.group(4)
        nchan = int(nchan_by_table.get(table, 0))
        product_id = f"{key}_board{board}" + (f"__{window}" if window else "")
        products.append(
            Product(
                product_id=product_id,
                table_name=table,
                kind=kind,
                short_label=f"b{board} {window or key}",
                display_label=f"{product_id} (no snapshot, channel axis)",
                family_id=window or key,
                window_id=window or "",
                stream_id=product_id,
                spectrometer_key=key,
                board_id=board,
                full_nchan=nchan,
                saved_nchan=nchan,
                source="legacy_table",
            )
        )
    return products


def is_quicklook_table(table: str) -> bool:
    """Spectral (``data/spectral/...``) or TP (``data/tp/...``) tables."""

    return "-data-spectral-" in table or "-data-tp-" in table


def build_products(
    snapshot: Optional[Mapping[str, Any]],
    tables: Iterable[str],
    nchan_by_table: Mapping[str, int],
    preview_points: int,
) -> List[Product]:
    candidates = [t for t in tables if is_quicklook_table(t)]
    products = products_from_snapshot(snapshot, candidates) if snapshot else []
    used = {p.table_name for p in products}
    products += legacy_products(
        [t for t in candidates if t not in used], nchan_by_table
    )
    for product in products:
        if product.kind == "spectrum":
            nchan = int(nchan_by_table.get(product.table_name, product.saved_nchan))
            if nchan and nchan != product.saved_nchan:
                product.extra["snapshot_saved_nchan"] = product.saved_nchan
                product.saved_nchan = nchan
            product.preview_points = min(int(preview_points), product.saved_nchan)
            if product.saved_nchan > 0:
                vel = product.velocity_axis_kms()
                product.velocity_min_kms = float(np.nanmin(vel))
                product.velocity_max_kms = float(np.nanmax(vel))
    products.sort(key=lambda p: (p.board_id, p.product_id))
    return products
