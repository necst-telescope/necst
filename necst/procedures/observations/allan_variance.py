"""Uninterrupted measurement of a constant load for Allan variance analysis."""

import json
import math
import time
from typing import Any, Dict, Optional, Union

from neclib.coordinates.observations.observation_spec_base import ObservationSpec

from ... import config
from ...rx.spectral_recording_runtime import is_tp_stream, load_snapshot_from_toml_text
from .file_based import _apply_file_based_obs_defaults
from .observation_base import Observation
from .spectral_recording_mixin import SpectralRecordingObservationMixin
from .spectral_recording_sequence import build_spectral_recording_observation_setup

DEFAULT_CHANNELS = 1024
RUN_INFO_NAME = "allan_run.json"
MAIN_ID = "allan"

# Wait for spectra taken before the channel-number change to leave the queues.
# A NECSTDB table cannot hold rows of different lengths.
_BINNING_SETTLE_SEC = 3.0

_PROGRESS_INTERVAL_SEC = 2.0

_POINTING_REFERENCE_PREFIXES = ("pointing_reference_beam", "point_reference_beam")


class _RecordingSpec(ObservationSpec):
    """Read recording parameters and the target of any ``.obs`` file."""

    def observe(self):
        return iter(())


class AllanVariance(SpectralRecordingObservationMixin, Observation):
    """Record a constant load without interruption.

    The antenna is held at a fixed Az/El. The opposite load is measured briefly
    before and after the main section, for intensity calibration.

    Parameters
    ----------
    record_name
        Optional suffix of the record name.
    load
        What to look at in the main section, ``"hot"`` or ``"sky"``.
    integ_time
        Length of the main section in seconds.
    settle
        Wait time in seconds between the last chopper motion and the main section.
    cal
        Integration time in seconds of each calibration. 0 to skip them.
    az, el
        Direction to hold in degrees. The current direction is used if omitted.
    ch
        Number of spectral channels, power of 2. Cannot be combined with ``obs_file``.
    obs_file
        ``.obs`` file whose recording setup is used, to save only the velocity
        ranges to be observed. The antenna doesn't track the target in the file.

    Examples
    --------
    >>> necst.procedures.AllanVariance(load="hot", integ_time=3600).execute()

    """

    observation_type = "Allan"

    def __init__(
        self,
        record_name: Optional[str] = None,
        /,
        *,
        load: str = "hot",
        integ_time: Union[int, float] = 3600,
        settle: Union[int, float] = 30,
        cal: Union[int, float] = 10,
        az: Optional[Union[int, float]] = None,
        el: Optional[Union[int, float]] = None,
        ch: Optional[int] = None,
        obs_file: Optional[str] = None,
    ) -> None:
        load = str(load).strip().lower()
        if load not in ("hot", "sky"):
            raise ValueError(f"load must be 'hot' or 'sky', got {load!r}")
        for name, value, positive in (
            ("integ_time", integ_time, True),
            ("settle", settle, False),
            ("cal", cal, False),
        ):
            if not math.isfinite(value) or value < 0 or (positive and value == 0):
                raise ValueError(f"Invalid {name}: {value!r}")
        if (az is None) != (el is None):
            raise ValueError("az and el must be specified together")
        if az is not None and not (math.isfinite(az) and math.isfinite(el)):
            raise ValueError(f"Invalid direction: az={az!r}, el={el!r}")
        if obs_file is not None and ch is not None:
            raise ValueError("ch cannot be combined with obs_file")
        if ch is not None and (ch <= 0 or ch & (ch - 1)):
            raise ValueError(f"Input channel number {ch} is not power of 2.")

        if obs_file is not None:
            self._obs_file = obs_file
            self.obsspec = _RecordingSpec.from_file(obs_file)
            _apply_file_based_obs_defaults(self.obsspec)
        elif ch is None:
            ch = DEFAULT_CHANNELS
        self.ch = ch
        self._run_info: Dict[str, Any] = {
            "schema_version": 1,
            "load": load,
            "requested_integ_sec": float(integ_time),
            "settle_sec": float(settle),
            "cal_sec": float(cal),
            "ch": ch,
            "obs_file": None if obs_file is None else str(obs_file),
            "main_id": MAIN_ID,
            "main_start_unix": None,
            "main_stop_unix": None,
            "completed": False,
        }
        super().__init__(
            record_name,
            load=load,
            integ_time=float(integ_time),
            settle=float(settle),
            cal=float(cal),
            az=az,
            el=el,
        )

    def build_spectral_recording_setup(self):
        if self.obsspec is None:
            return None
        # The antenna direction is fixed, so beam offset correction is meaningless.
        params = {
            k: v
            for k, v in dict(self.obsspec.parameters).items()
            if not str(k).startswith(_POINTING_REFERENCE_PREFIXES)
        }
        setup = build_spectral_recording_observation_setup(
            params=params,
            obs_file=self._obs_file,
            default_setup_id=self.record_name,
            obsspec=self.obsspec,
        )
        if setup is None:
            raise ValueError(
                f"No spectral recording setup (e.g. lo_profile) in {self._obs_file!r}"
            )
        streams = load_snapshot_from_toml_text(setup.snapshot_toml)["streams"]
        tp_streams = sorted(k for k, v in streams.items() if is_tp_stream(v))
        if tp_streams:
            raise ValueError(
                "Allan variance measurement requires spectra, but these streams are "
                f"recorded in total power mode: {tp_streams}"
            )
        return setup

    def before_record_controls(self) -> None:
        super().before_record_controls()
        # Thinned-out data would raise the noise level, so save every spectrum.
        self.com.record("reduce", nth=1)
        if self.ch is not None:
            names = {key.split(".")[0] for key in config.spectrometer.keys()}
            self._legacy_binning_changed_specs.update(names)
            for name in sorted(names):
                self.binning(self.ch, name)
            self._sleep_with_abort(_BINNING_SETTLE_SEC)

    def before_record_stop(self) -> None:
        try:
            self.com.record(
                "file",
                name=RUN_INFO_NAME,
                content=json.dumps(self._run_info, ensure_ascii=False, indent=2),
            )
        finally:
            super().before_record_stop()

    def _direction(self, az, el) -> tuple:
        if az is not None:
            return float(az), float(el)
        encoder = self.com.get_message("encoder")
        # Same handling as Skydip.
        return float(encoder.lon + encoder.dlon), float(encoder.lat + encoder.dlat)

    def _move_chopper(self, load: str) -> None:
        self.com.chopper("insert" if load == "hot" else "remove")

    def _integrate(self, item: Dict[str, Any], *, main: bool = False) -> None:
        """Integrate without touching the chopper or the antenna."""
        position, id_ = item["mode"], item["obs_id"]
        duration = item["integration_sec"]
        self.logger.info(f"Starting {position} for {duration:g} s (id={id_})")
        with self.progress.integration(
            phase=position,
            metadata_position=position,
            id=id_,
            geometry=item["geometry"],
            integ_time_sec=duration,
            integration_elapsed_sec=0.0,
        ):
            self.com.metadata("set", position=position, id=id_)
            if main:
                self._run_info["main_start_unix"] = time.time()
            try:
                self._sleep_with_progress(duration)
            finally:
                if main:
                    self._run_info["main_stop_unix"] = time.time()
                self.com.metadata("set", position="", id=id_)

    def _sleep_with_progress(self, duration: float) -> None:
        """Wait, updating only the progress display."""
        start = time.monotonic()
        while True:
            elapsed = time.monotonic() - start
            self.progress.heartbeat(
                activity={"integration_elapsed_sec": min(elapsed, duration)}
            )
            if elapsed >= duration:
                return
            self._sleep_with_abort(min(_PROGRESS_INTERVAL_SEC, duration - elapsed))

    def _plan(self, load, integ_time, settle, cal, geometry) -> list:
        opposite = "sky" if load == "hot" else "hot"
        steps = [(load, MAIN_ID, integ_time, "main")]
        if cal > 0:
            steps.insert(0, (opposite, "cal0", cal, "calibration"))
            steps.append((opposite, "cal1", cal, "calibration"))
        return [
            {
                "item_uid": f"allan:{i:05d}:{id_}",
                "index0": i,
                "total": len(steps),
                "label": f"{position.upper()} {id_}",
                "mode": position.upper(),
                "role": role,
                "obs_id": id_,
                "drive_kind": "hold",
                "integration_sec": float(sec),
                "planned_duration_sec": float(sec) + (settle if id_ == MAIN_ID else 0),
                "geometry": geometry,
            }
            for i, (position, id_, sec, role) in enumerate(steps)
        ]

    def run(self, load, integ_time, settle, cal, az=None, el=None) -> None:
        self.com.metadata("set", position="", id="")
        az, el = self._direction(az, el)
        self._run_info.update(az_deg=az, el_deg=el)
        geometry = {
            "kind": "fixed_altaz",
            "frame": "altaz",
            "unit": "deg",
            "target": [az, el, "altaz"],
            "az_deg": az,
            "el_deg": el,
        }
        plan = self._plan(load, integ_time, settle, cal, geometry)
        self.progress.set_plan(plan, observation_type=self.observation_type)

        try:
            for item in plan:
                with self.progress.item(**item):
                    if item is plan[0]:
                        with self.progress.drive(
                            kind="point", stage="moving", geometry=geometry
                        ):
                            self.com.antenna(
                                "point", target=(az, el, "altaz"), unit="deg", wait=True
                            )
                    with self.progress.drive(
                        kind="hold", stage="tracking", geometry=geometry
                    ):
                        self._move_chopper(item["mode"].lower())
                        main = item["role"] == "main"
                        if main:
                            self._sleep_with_abort(settle)
                        self._integrate(item, main=main)
                        if main:
                            self._run_info["completed"] = True
        finally:
            # Common cleanup doesn't move the chopper. Don't wait for it, so that
            # recorder and antenna are stopped even if the chopper doesn't respond.
            self.com.chopper("remove", wait=False)
