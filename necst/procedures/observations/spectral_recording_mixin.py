"""Spectral-recording setup lifecycle shared by observation runners."""

from typing import Any, Optional

from .spectral_recording_sequence import (
    SpectralRecordingObservationSetup,
    apply_setup_with_commander,
    build_spectral_recording_observation_setup,
    clear_setup_with_commander,
    reject_legacy_recording_kwargs_for_setup,
    run_sg_preflight_with_commander,
    save_sidecars_with_commander,
    set_gate_with_commander,
)


class SpectralRecordingObservationMixin:
    """Apply, gate and clear the setup requested by an ``.obs`` file.

    Place this before :class:`Observation` in the base-class list. ``obsspec`` may
    be ``None``, in which case the legacy recording flow is used.
    """

    obsspec: Any = None
    _obs_file: Any = None
    _spectral_recording_setup: Optional[SpectralRecordingObservationSetup] = None
    _spectral_recording_gate_open: bool = False

    def build_spectral_recording_setup(
        self,
    ) -> Optional[SpectralRecordingObservationSetup]:
        """Resolve the setup from ``.obs`` parameters; ``None`` if not requested."""
        if self.obsspec is None:
            return None
        return build_spectral_recording_observation_setup(
            params=getattr(self.obsspec, "parameters", {}) or {},
            obs_file=self._obs_file,
            default_setup_id=self.record_name,
            obsspec=self.obsspec,
        )

    def before_record_controls(self) -> None:
        setup = self.build_spectral_recording_setup()
        if setup is None:
            return
        reject_legacy_recording_kwargs_for_setup(self._kwargs, setup)
        sg_results = run_sg_preflight_with_commander(self.com, setup)
        if sg_results:
            failed = [
                sg_id
                for sg_id, result in sg_results.items()
                if not bool(result.get("success", False))
            ]
            if failed:
                self.logger.warning(
                    "SG preflight completed with warnings only; "
                    f"policy={setup.sg_preflight_policy!r}, failed={failed}"
                )
            else:
                self.logger.info(
                    "SG preflight completed before recorder start; "
                    f"policy={setup.sg_preflight_policy!r}, "
                    f"scope={setup.sg_preflight_scope!r}, n_sg={len(sg_results)}"
                )
        apply_setup_with_commander(self.com, setup)
        self._spectral_recording_setup = setup
        self._spectral_recording_gate_open = False
        self.logger.info(
            "Applied spectral recording setup before recorder start; "
            f"setup_id={setup.setup_id!r}, setup_hash={setup.setup_hash}"
        )

    def after_record_start(self) -> None:
        setup = self._spectral_recording_setup
        if setup is None:
            return
        save_sidecars_with_commander(self.com, setup)
        set_gate_with_commander(self.com, setup, allow_save=True)
        self._spectral_recording_gate_open = True
        self.logger.info(
            "Saved spectral recording sidecars and opened setup gate; "
            f"n_sidecars={len(setup.sidecars)}"
        )

    def before_record_stop(self) -> None:
        setup = self._spectral_recording_setup
        if setup is None:
            return
        try:
            if self._spectral_recording_gate_open:
                set_gate_with_commander(self.com, setup, allow_save=False)
                self.logger.info(
                    "Closed spectral recording setup gate before recorder stop"
                )
        finally:
            self._spectral_recording_gate_open = False

    def after_record_stop(self) -> None:
        setup = self._spectral_recording_setup
        if setup is None:
            return
        try:
            clear_setup_with_commander(self.com, setup, strict=True)
            self.logger.info("Cleared spectral recording setup after recorder stop")
        finally:
            self._spectral_recording_setup = None
            self._spectral_recording_gate_open = False

    def allow_legacy_recording_cleanup_controls(self) -> bool:
        return self._spectral_recording_setup is None

    def allow_legacy_recording_startup_controls(self) -> bool:
        return self._spectral_recording_setup is None
