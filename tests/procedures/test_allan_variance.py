import json
import time
from types import SimpleNamespace

import pytest

from necst.procedures import AllanVariance
from necst.procedures.observations import allan_variance
from necst.procedures.observations.progress import ObservationProgressReporter


class FakeCommander:
    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        def call(*args, **kwargs):
            self.calls.append((name, args, kwargs))

        return call

    def get_message(self, name, **kwargs):
        assert name == "encoder"
        return SimpleNamespace(lon=100.0, lat=45.0, dlon=0.5, dlat=-0.25)

    def named(self, name):
        return [(args, kwargs) for n, args, kwargs in self.calls if n == name]

    @property
    def sequence(self):
        """Chopper motion, metadata and wait, in executed order."""
        out = []
        for name, args, kwargs in self.calls:
            if name == "chopper":
                out.append(args[0])
            elif name == "metadata" and kwargs["position"]:
                out.append((kwargs["position"], kwargs["id"]))
            elif name == "sleep":
                out.append(args[0])
        return out


@pytest.fixture
def make():
    def _make(**kwargs):
        obs = AllanVariance(**kwargs)
        obs._start = 1.8e9
        obs.com = FakeCommander()
        obs._sleep_with_abort = lambda sec: obs.com.sleep(sec)
        obs._sleep_with_progress = lambda sec: obs.com.sleep(sec)
        return obs

    return _make


class TestSequence:
    def test_hot(self, make):
        obs = make(load="hot", integ_time=600, settle=30, cal=10)
        obs.run(**obs._kwargs)
        assert obs.com.sequence == [
            *("remove", ("SKY", "cal0"), 10),
            *("insert", 30, ("HOT", "allan"), 600),
            *("remove", ("SKY", "cal1"), 10),
            "remove",
        ]
        ((_, kwargs),) = obs.com.named("antenna")
        assert kwargs["target"] == (100.5, 44.75, "altaz")

    def test_sky(self, make):
        obs = make(load="sky", integ_time=600, settle=30, cal=10, az=180, el=60)
        obs.run(**obs._kwargs)
        assert obs.com.sequence == [
            *("insert", ("HOT", "cal0"), 10),
            *("remove", 30, ("SKY", "allan"), 600),
            *("insert", ("HOT", "cal1"), 10),
            "remove",
        ]
        ((_, kwargs),) = obs.com.named("antenna")
        assert kwargs["target"] == (180, 60, "altaz")

    def test_no_calibration(self, make):
        obs = make(integ_time=600, settle=0, cal=0)
        obs.run(**obs._kwargs)
        assert obs.com.sequence == ["insert", 0, ("HOT", "allan"), 600, "remove"]

    def test_abort(self, make):
        obs = make(integ_time=600)

        def sleep(sec):
            if sec == 600:
                raise KeyboardInterrupt

        obs._sleep_with_progress = sleep
        with pytest.raises(KeyboardInterrupt):
            obs.run(**obs._kwargs)
        assert obs.com.named("chopper")[-1] == (("remove",), {"wait": False})
        assert obs.com.named("metadata")[-1][1]["position"] == ""

        obs.before_record_stop()
        ((_, kwargs),) = obs.com.named("record")
        info = json.loads(kwargs["content"])
        assert kwargs["name"] == "allan_run.json"
        assert info["completed"] is False
        assert info["main_start_unix"] <= info["main_stop_unix"]


class TestProgress:
    def test_updated_during_integration(self, make, tmp_path, monkeypatch):
        monkeypatch.setattr(allan_variance, "_PROGRESS_INTERVAL_SEC", 0.05)
        obs = make(integ_time=0.4, settle=0.1, cal=0)
        del obs._sleep_with_progress
        obs.progress = ObservationProgressReporter(
            observation_type="Allan", record_name="test", root=tmp_path
        )
        snapshots = []

        def sleep(sec):
            time.sleep(sec)
            text = (tmp_path / "current_observation_progress.json").read_text()
            snapshots.append(json.loads(text))

        obs._sleep_with_abort = sleep
        obs.run(**obs._kwargs)
        snapshots = snapshots[2:]
        assert len(snapshots) >= 4
        for name in ("elapsed_sec", "estimated_remaining_sec"):
            values = [x["time"][name] for x in snapshots]
            assert values == sorted(values, reverse="remaining" in name)
            assert len(set(values)) == len(values)
        assert 0 < snapshots[0]["plan"]["percent"] < 100
        assert 0 < snapshots[-1]["activity"]["integration_elapsed_sec"] <= 0.4
        assert obs.progress.snapshot["plan"]["percent"] == pytest.approx(100)
        assert obs.progress.snapshot["time"]["estimated_remaining_sec"] == 0


class TestRecording:
    def test_save_all_spectra(self, make):
        obs = make()
        obs.before_record_controls()
        calls = obs.com.named("record")
        assert (("reduce",), {"nth": 1}) in calls
        binning = [kwargs["ch"] for args, kwargs in calls if args == ("binning",)]
        assert set(binning) <= {1024}

    def test_obs_file(self, make, tmp_path, monkeypatch):
        obs_file = tmp_path / "test.obs"
        obs_file.write_text(
            '[observation_property]\ntarget = "x"\n'
            '[coordinate]\n"lambda_on[deg]" = 10.0\n"beta_on[deg]" = 20.0\n'
            'coord_sys = "J2000"\n'
            '[parameters]\nlo_profile = "lo.toml"\npointing_reference_beam_id = "B01"\n'
        )
        requested = {}

        def build(**kwargs):
            requested.update(kwargs)
            return SimpleNamespace(snapshot_toml="")

        streams = {"a": {"recording_mode": "spectrum"}}
        monkeypatch.setattr(
            allan_variance, "build_spectral_recording_observation_setup", build
        )
        monkeypatch.setattr(
            allan_variance,
            "load_snapshot_from_toml_text",
            lambda _: {"streams": streams},
        )
        obs = make(obs_file=str(obs_file))
        assert obs.ch is None
        obs.build_spectral_recording_setup()
        assert requested["params"]["lo_profile"] == "lo.toml"
        assert "pointing_reference_beam_id" not in requested["params"]
        assert requested["obsspec"]._reference[2] == "J2000"

        streams["a"]["recording_mode"] = "tp"
        with pytest.raises(ValueError, match="total power"):
            obs.build_spectral_recording_setup()

        monkeypatch.setattr(
            allan_variance,
            "build_spectral_recording_observation_setup",
            lambda **_: None,
        )
        with pytest.raises(ValueError, match="No spectral recording setup"):
            obs.build_spectral_recording_setup()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"load": "cold"},
        {"integ_time": 0},
        {"settle": -1},
        {"cal": float("nan")},
        {"az": 180},
        {"ch": 1000},
        {"ch": 1024, "obs_file": "test.obs"},
    ],
)
def test_invalid_arguments(kwargs):
    with pytest.raises(ValueError):
        AllanVariance(**kwargs)
