"""Tests for necst.quicklook (ROS-free: producer, contract, mirror, viewer API)."""

import errno
import json
import shutil
import struct
import subprocess
import time
from pathlib import Path

import numpy as np
import pytest

from necst.quicklook import accumulator, catalog, config, contract, mirror, viewer
from necst.quicklook.necstdb_tail import NECSTDBTableTail, table_dtype
from necst.quicklook.producer import QuicklookProducer
from necst.quicklook.synthetic import create_record, default_streams


def _run(record: Path, out: Path, **kwargs) -> QuicklookProducer:
    producer = QuicklookProducer(record, out, **kwargs)
    producer.run_once()
    return producer


class TestNECSTDBTail:
    def test_dtype_matches_struct_layout(self):
        header = {
            "data": [
                {"key": "recorded_time", "format": "d"},
                {"key": "data", "format": "4f"},
                {"key": "position", "format": "8s"},
                {"key": "ch", "format": "0i"},
                {"key": "board_id", "format": "i"},
            ]
        }
        dtype, size = table_dtype(header)
        assert size == struct.calcsize("<d4f8s0ii")
        raw = struct.pack("<d4f8si", 1.5, 1, 2, 3, 4, b"ON      ", 7)
        rec = np.frombuffer(raw, dtype=dtype)[0]
        assert rec["recorded_time"] == 1.5
        assert list(rec["data"]) == [1, 2, 3, 4]
        assert rec["board_id"] == 7
        assert "ch" not in dtype.names

    def test_incomplete_tail_is_not_read(self, tmp_path):
        record = create_record(tmp_path / "rec", duration_sec=1.0)
        stream = default_streams()[0]
        tail = NECSTDBTableTail(record, stream.table_name)
        first = tail.poll()
        assert first.size == 10
        with (record / f"{stream.table_name}.data").open("ab") as f:
            f.write(b"\x00" * (tail.record_size // 2))
        assert tail.poll().size == 0
        assert tail.incomplete_tail_bytes == tail.record_size // 2

    def test_shrink_resets_cursor(self, tmp_path):
        record = create_record(tmp_path / "rec", duration_sec=1.0)
        stream = default_streams()[0]
        tail = NECSTDBTableTail(record, stream.table_name)
        tail.poll()
        path = record / f"{stream.table_name}.data"
        data = path.read_bytes()
        path.write_bytes(data[: 3 * tail.record_size])
        assert tail.poll().size == 3
        assert tail.state.resets == 1


class TestCatalogAndConfig:
    def test_products_from_snapshot_with_velocity(self, tmp_path):
        record = create_record(tmp_path / "rec", duration_sec=1.0)
        out = tmp_path / "ql"
        producer = _run(record, out)
        ids = [p.product_id for p in producer.products]
        assert ids == [s.stream_id for s in default_streams()]
        co = producer.products[0]
        assert co.has_velocity
        vel = co.velocity_axis_kms()
        assert vel.size == co.saved_nchan
        assert vel.min() < 0 < vel.max()

    def test_legacy_tables_without_snapshot(self, tmp_path):
        record = create_record(tmp_path / "rec", duration_sec=1.0, write_sidecars=False)
        producer = _run(record, tmp_path / "ql")
        assert len(producer.products) == 3
        assert all(not p.has_velocity for p in producer.products)
        cfg = producer.accumulators[producer.products[0].product_id].config
        assert cfg.range_basis == "channel"
        assert cfg.validation_state == "warn"

    def test_group_matching_priority(self):
        product = catalog.Product(
            product_id="p", table_name="t", recording_group_id="g1", window_id="w1"
        )
        section = {
            "defaults": {"t_hot_k": 290.0},
            "groups": [
                {"windows": ["w1"], "t_hot_k": 280.0},
                {"recording_group": "g1", "windows": ["w1"], "t_hot_k": 270.0},
                {"recording_group": "g1", "t_hot_k": 260.0},
                {"recording_group": "other", "t_hot_k": 1.0},
            ],
        }
        assert config.resolve_product_config(product, section).t_hot_k == 270.0

    def test_otf_uses_integration_window(self):
        product = catalog.Product(product_id="p", table_name="t")
        cfg = config.resolve_product_config(product, {}, "OTF")
        assert cfg.spectrum_update_mode == "integration_window"
        cfg = config.resolve_product_config(product, {}, "PSW")
        assert cfg.spectrum_update_mode == "completed_on"


class TestAccumulator:
    def _acc(self, mode="completed_on", t_hot=300.0, nchan=64):
        product = catalog.Product(product_id="p", table_name="t", saved_nchan=nchan)
        cfg = config.ResolvedProductConfig(
            product_id="p",
            group_id="",
            range_basis="channel",
            tp_ranges_kms=[],
            tp_channel_ranges=[[0, nchan]],
            rms_ranges_kms=[],
            rms_channel_ranges=[[0, 20]],
            spectrum_update_mode=mode,
            otf_spectrum_integration_sec=2.0,
            t_hot_k=t_hot,
            status_profile="",
        )
        return accumulator.ProductAccumulator(product, cfg)

    def test_chopper_wheel_and_running_mean(self):
        acc = self._acc()
        hot, off = np.full(64, 380.0), np.full(64, 110.0)
        on1, on2 = off + 27.0, off + 54.0
        t = 0.0
        for pos, spec, n in (
            ("HOT", hot, 5),
            ("OFF", off, 5),
            ("ON", on1, 5),
            ("OFF", off, 5),
            ("ON", on2, 5),
            ("HOT", hot, 1),
        ):
            for _ in range(n):
                acc.add_record(t, pos, "1", spec, float(spec.mean()), 1.0)
                t += 0.1
        assert acc.n_completed == 2
        np.testing.assert_allclose(acc.current, 60.0)  # 300 * 54 / 270
        np.testing.assert_allclose(acc.mean, 45.0)  # mean of 30 and 60

    def test_on_before_off_is_calibrated_later(self):
        acc = self._acc()
        hot, off = np.full(64, 380.0), np.full(64, 110.0)
        t = 0.0
        for pos, spec in (("HOT", hot), ("ON", off + 27.0), ("OFF", off), ("HOT", hot)):
            for _ in range(3):
                acc.add_record(t, pos, "1", spec, 0.0, 1.0)
                t += 0.1
        assert acc.n_completed == 1
        np.testing.assert_allclose(acc.current, 30.0)

    @pytest.mark.parametrize("hot_offset", [0.0, -20.0])
    def test_invalid_hot_off_never_counts_as_calibrated(self, hot_offset):
        from necst.quicklook.status import evaluate

        acc = self._acc()
        off = np.full(64, 100.0)
        for i, (mode, spectrum) in enumerate(
            [
                ("HOT", off + hot_offset),
                ("OFF", off),
                ("ON", off + 15.0),
                ("OFF", off),
                ("ON", off + 20.0),
                ("OFF", off),
            ]
        ):
            acc.add_record(float(i), mode, "one", spectrum, spectrum.mean(), 1.0)
        row = evaluate({"p": acc})[0]
        assert acc.current is None and acc.mean is None
        assert row["n_completed_spectra"] == 0
        assert row["n_invalid_calibration"] == 2
        assert row["status"] == "warn" and row["calibration_state"] == "invalid"

    def test_integration_window_splits_on_block(self):
        acc = self._acc(mode="integration_window")
        hot, off = np.full(64, 380.0), np.full(64, 110.0)
        t = 0.0
        for pos, spec, n in (
            ("HOT", hot, 5),
            ("OFF", off, 5),
            ("ON", off + 27.0, 70),
            ("OFF", off, 2),
        ):
            for _ in range(n):
                acc.add_record(t, pos, "1", spec, 0.0, 1.0)
                t += 0.1
        # 7 s of ON with 2 s windows: 3 full windows + 1 s remainder (>= half) = 4
        assert acc.n_completed == 4

    def test_downsample_and_rms(self):
        x = np.arange(10.0)
        np.testing.assert_allclose(
            accumulator.downsample(x, 5), [0.5, 2.5, 4.5, 6.5, 8.5]
        )
        rng = np.random.default_rng(0)
        spec = rng.normal(0, 0.5, 1000) + 3.0
        assert abs(accumulator.baseline_rms(spec, [[0, 1000]]) - 0.5) < 0.05


class TestProducerEndToEnd:
    def test_psw_record(self, tmp_path):
        record = create_record(tmp_path / "rec" / "obs1", mode="PSW", duration_sec=80.0)
        out = tmp_path / "ql"
        producer = _run(record, out, chunk_sec=20.0)
        paths = contract.SessionPaths(out, "obs1")
        assert paths.flags_set() == ["done"]
        status = contract.read_json(paths.product_status)
        rows = {r["product_id"]: r for r in status["products"]}
        assert all(r["n_completed_spectra"] == 4 for r in rows.values())
        assert all(r["status"] == "ok" for r in rows.values())
        spectra = contract.read_npz(paths.spectra)
        mean = spectra["mean_0"]
        axis = spectra["axis_0"]
        peak = axis[np.nanargmax(mean)]
        assert 0.0 < peak < 16.0  # synthetic line at 8 km/s
        series = viewer.SessionCache().tp_series(paths)
        assert (
            series[0]["time"].size
            == producer.accumulators[producer.products[0].product_id].n_records
        )

    def test_follow_reads_appended_records(self, tmp_path):
        streams = default_streams()
        record = tmp_path / "rec" / "live"
        create_record(record, duration_sec=10.0, start_unix=1000.0, streams=streams)
        producer = QuicklookProducer(record, tmp_path / "ql", write_interval_sec=0.0)
        producer.step()
        first = producer.records_processed
        create_record(
            record,
            duration_sec=10.0,
            start_unix=1010.0,
            streams=streams,
            write_sidecars=False,
        )
        producer.step()
        assert producer.records_processed == 2 * first
        producer.finish()


class TestViewerApi:
    def test_api_payloads(self, tmp_path):
        record = create_record(
            tmp_path / "rec" / "obs1", mode="OTF", duration_sec=150.0
        )
        out = tmp_path / "ql"
        _run(record, out, chunk_sec=30.0)
        v = viewer.QuicklookViewer(out)
        sessions = v.api_sessions({})
        assert sessions["sessions"][0]["session_id"] == "obs1"
        state = v.api_state({})
        assert state["data_source"]["data_source_mode"] == "direct_local"
        assert len(state["catalog"]["products"]) == 3
        tp = v.api_tp({"view": ["overview"], "bins": ["100"]})
        assert tp["bins"] == 100
        assert len(tp["obsmode"]) == 100 and len(tp["products"]) == 3
        assert {"HOT", "OFF", "ON"} <= set(m for m in tp["obsmode"] if m)
        sp = v.api_spectra({"product": ["xffts_board1__12CO_J1_0"]})
        first = sp["products"][0]
        assert first["hot"] is not None and len(first["cur"]) == len(first["axis"])
        assert sp["products"][1].get("hot") is None
        json.dumps(contract.json_safe(tp))

    def test_bin_series_nan_aware(self):
        t = np.arange(10.0)
        v = np.array([1, 2, np.nan, 4, 5, 6, 7, 8, 9, 10], dtype=float)
        mean, vmin, vmax = viewer.bin_series(t, v, np.array([0, 5, 10.0]))
        np.testing.assert_allclose(mean, [3.0, 8.0])
        np.testing.assert_allclose(vmin, [1.0, 6.0])


class TestMirror:
    def test_classify(self):
        th = mirror.SyncThresholds(
            delayed_sec=10, stale_sec=30, disconnected_failures=3
        )
        kw = dict(exit_code=0, consecutive_failures=0, now=100.0, thresholds=th)
        assert mirror.classify(last_success_unix=99.0, sync_lag_sec=2.0, **kw) == "live"
        assert (
            mirror.classify(last_success_unix=99.0, sync_lag_sec=15.0, **kw)
            == "delayed"
        )
        assert (
            mirror.classify(last_success_unix=60.0, sync_lag_sec=2.0, **kw) == "stale"
        )
        kw["consecutive_failures"] = 3
        assert (
            mirror.classify(last_success_unix=99.0, sync_lag_sec=2.0, **kw)
            == "disconnected"
        )

    @pytest.mark.skipif(shutil.which("rsync") is None, reason="rsync not installed")
    def test_local_rsync_pull(self, tmp_path):
        record = create_record(tmp_path / "rec" / "obs1", duration_sec=50.0)
        src = tmp_path / "ql"
        _run(record, src, chunk_sec=10.0)
        dest = tmp_path / "mirror"
        m = mirror.RsyncMirror(str(src), dest, timeout_sec=60)
        assert m.sync_once() == 0, m.last_error
        status = contract.read_json(contract.mirror_status_path(dest))
        assert status["sync_state"] in ("live", "delayed")
        assert contract.read_json(dest / "sessions/obs1/latest/product_status.json")
        src_paths = contract.SessionPaths(src, "obs1")
        dest_paths = contract.SessionPaths(dest, "obs1")
        assert len(dest_paths.chunk_paths()) == len(src_paths.chunk_paths()) > 0
        assert dest_paths.flags_set() == ["done"]
        state = viewer.QuicklookViewer(dest).api_state({})
        assert state["data_source"]["data_source_mode"] == "rsync_mirror"
        assert not (src / "mirror_status.json").exists()


def test_cli_offline_once(tmp_path):
    record = create_record(tmp_path / "rec" / "obs1", duration_sec=30.0)
    from necst.quicklook.cli import main_producer

    assert (
        main_producer(
            [
                "--record-dir",
                str(record),
                "--output-root",
                str(tmp_path / "ql"),
                "--once",
                "--nice",
                "0",
                "--no-ionice",
            ]
        )
        == 0
    )
    assert contract.SessionPaths(tmp_path / "ql", "obs1").flags_set() == ["done"]


def test_bin_launcher_without_ros(tmp_path):
    """bin/quicklook-producer works where ``import necst`` fails (no ROS)."""

    repo = Path(__file__).resolve().parents[2]
    record = create_record(tmp_path / "rec" / "obs1", duration_sec=10.0)
    start = time.time()
    proc = subprocess.run(
        [
            "python3",
            str(repo / "bin" / "quicklook-producer"),
            "--record-dir",
            str(record),
            "--output-root",
            str(tmp_path / "ql"),
            "--once",
            "--nice",
            "0",
            "--no-ionice",
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stderr
    assert time.time() - start < 120
    assert contract.SessionPaths(tmp_path / "ql", "obs1").flags_set() == ["done"]


def test_viewer_marks_dead_mirror_stale(tmp_path):
    record = create_record(tmp_path / "rec" / "obs1", duration_sec=10.0)
    root = tmp_path / "mirror"
    producer = QuicklookProducer(record, root, write_interval_sec=0.0)
    producer.step()
    producer.flush(force=True)
    now = time.time()
    contract.atomic_write_json(
        contract.mirror_status_path(root),
        {
            "data_source_mode": "rsync_mirror",
            "last_sync_exit_code": 0,
            "consecutive_failures": 0,
            "last_success_unix": now - 120.0,
            "available_time_unix": now - 120.0,
            "sync_state": "live",
        },
    )
    source = viewer.QuicklookViewer(root).data_source()
    assert source["sync_state"] == "stale"
    producer.finish()
    source = viewer.QuicklookViewer(root).data_source()
    assert source["sync_lag_sec"] is None


@pytest.mark.parametrize("failed_output", ["chunk", "tail"])
def test_failed_output_retains_tp_and_does_not_finish(
    tmp_path, monkeypatch, failed_output
):
    from necst.quicklook import producer as producer_module

    record = create_record(tmp_path / "rec" / "obs1", duration_sec=10.0)
    p = QuicklookProducer(record, tmp_path / "ql", chunk_sec=1.0)
    assert p.step()
    original = producer_module.atomic_write_npz

    def fail(path, arrays):
        is_chunk = path.parent.name == "timeseries"
        if (failed_output == "chunk" and is_chunk) or (
            failed_output == "tail" and path == p.paths.tp_tail
        ):
            raise OSError(errno.ENOSPC, "test disk full")
        return original(path, arrays)

    monkeypatch.setattr(producer_module, "atomic_write_npz", fail)
    assert not p.finish()
    assert p.paths.flags_set() == []
    assert p.state == "output_error" and not p.finished
    first = p.accumulators[p.products[0].product_id]
    if failed_output == "chunk":
        assert p.chunk_index == 0
        assert first.peek_tp()["time"].size == first.n_records
    else:
        assert p.chunk_index == 1
        assert not first.peek_tp()["time"].size

    monkeypatch.setattr(producer_module, "atomic_write_npz", original)
    assert p.finish()
    series = viewer.SessionCache().tp_series(p.paths)
    assert len(p.paths.chunk_paths()) == 1
    assert series[0]["time"].size == first.n_records
    assert p.paths.flags_set() == ["done"]


def test_unconsumed_and_partial_inputs_are_not_marked_done(tmp_path):
    record = create_record(tmp_path / "rec" / "obs1", duration_sec=10.0)
    out = tmp_path / "ql"
    p = QuicklookProducer(record, out, max_records_per_poll=1)
    assert p.step()
    assert p.backlog() > 0 and not p.finish()
    assert p.state == "incomplete" and not p.paths.flags_set()
    assert p.run_once() and p.paths.flags_set() == ["done"]

    with next(record.glob("*.data")).open("ab") as fh:
        fh.write(b"x")
    restart = QuicklookProducer(record, out)
    assert not restart.run_once()
    assert restart.paths.flags_set() == []
    assert "partial recording record" in restart.last_error


def test_same_record_restart_rebuilds_without_copying_old_tp(tmp_path):
    record = create_record(tmp_path / "rec" / "obs1", duration_sec=25.0)
    out = tmp_path / "ql"
    first = _run(record, out, chunk_sec=5.0, max_records_per_poll=32)
    cache = viewer.SessionCache()
    baseline = cache.tp_series(first.paths)
    old_chunk_paths = list(first.paths.chunk_paths())
    assert first.paths.flags_set() == ["done"] and old_chunk_paths

    second = QuicklookProducer(record, out, chunk_sec=5.0, max_records_per_poll=32)
    assert second.step()
    assert not second.paths.flags_set()
    assert not cache.tp_series(second.paths)
    assert second.run_once()
    assert second.generation != first.generation
    assert all(path.is_file() for path in old_chunk_paths)
    assert not set(old_chunk_paths) & set(second.paths.chunk_paths())
    assert second.paths.flags_set() == ["done"]
    for previous, rebuilt in zip(baseline, cache.tp_series(second.paths), strict=True):
        np.testing.assert_array_equal(rebuilt["time"], previous["time"])
        np.testing.assert_array_equal(rebuilt["tp"], previous["tp"])


def test_follow_requires_matching_finished_progress(tmp_path):
    record = create_record(tmp_path / "rec" / "obs1", duration_sec=10.0)
    progress = tmp_path / "progress"
    out = tmp_path / "ql"
    p = QuicklookProducer(record, out, progress_root=progress)
    contract.atomic_write_json(
        progress / "current_observation_progress.json",
        {"observation": {"record_name": "other"}, "lifecycle": {"state": "finished"}},
    )
    assert p.run_follow(idle_finish_sec=0)
    assert p.paths.flags_set() == ["abort"]
    assert not p.recording_finished()

    complete = QuicklookProducer(record, out, progress_root=progress)
    contract.atomic_write_json(
        progress / "obs1" / "observation_progress.json",
        {"observation": {"record_name": "obs1"}, "lifecycle": {"state": "finished"}},
    )
    assert complete.run_follow(idle_finish_sec=0)
    assert complete.paths.flags_set() == ["done"]


def test_shrunk_input_does_not_append_data_before_replay(tmp_path):
    record = create_record(tmp_path / "rec" / "obs1", duration_sec=10.0)
    p = QuicklookProducer(record, tmp_path / "ql")
    assert p.step() and p.flush(force=True)
    table = next(iter(p.tails.values()))
    with table.data_path.open("r+b") as stream:
        stream.truncate(table.record_size)
    p.step()
    assert p.state == "input_error"
    assert not p.finish()
    assert "replaced or truncated" in p.last_error
    assert not p.paths.flags_set()


def test_mirror_missing_chunks_hides_done_and_keeps_previous_tp(tmp_path):
    t0 = 1000.0
    source_record = create_record(
        tmp_path / "rec" / "obs1", duration_sec=10.0, start_unix=t0
    )
    p = QuicklookProducer(source_record, tmp_path / "ql", chunk_sec=60.0)
    assert p.step() and p.flush(force=True)
    mirror_paths = contract.SessionPaths(tmp_path / "mirror", "obs1")
    shutil.copytree(p.paths.dir, mirror_paths.dir)
    cache = viewer.SessionCache()
    old_time = cache.tp_series(mirror_paths)[0]["time"]
    assert old_time.size

    create_record(
        source_record, duration_sec=10.0, start_unix=t0 + 10, write_sidecars=False
    )
    assert p.run_once()
    shutil.copy2(p.paths.tp_tail, mirror_paths.tp_tail)
    shutil.copytree(p.paths.flags, mirror_paths.flags)
    assert not mirror_paths.flags_set()
    np.testing.assert_array_equal(cache.tp_series(mirror_paths)[0]["time"], old_time)
    shutil.copytree(p.paths.timeseries, mirror_paths.timeseries)
    assert cache.tp_series(mirror_paths)[0]["time"].size == 2 * old_time.size
    assert mirror_paths.flags_set() == ["done"]


def test_mirror_custom_thresholds_applied_by_viewer(tmp_path):
    now = time.time()
    contract.atomic_write_json(
        contract.mirror_status_path(tmp_path),
        {
            "last_success_unix": now - 15.0,
            "last_sync_exit_code": 0,
            "consecutive_failures": 0,
            "thresholds": {
                "delayed_sec": 50.0,
                "stale_sec": 100.0,
                "disconnected_failures": 5,
            },
        },
    )
    assert viewer.QuicklookViewer(tmp_path).data_source()["sync_state"] == "live"


def test_range_fallback_is_reported_separately_from_effective_velocity():
    product = catalog.Product(
        product_id="p",
        table_name="t",
        saved_nchan=32,
        rest_frequency_ghz=110.0,
        sky_freq_ch0_hz=110e9,
        sky_freq_step_hz=110e9 / catalog.C_KM_PER_S,
    )
    resolved = config.resolve_product_config(
        product,
        {"defaults": {"tp_ranges_kms": [[-3.1, -0.9]], "rms_ranges_kms": [[50, 60]]}},
    )
    assert resolved.range_basis == "mixed" and resolved.validation_state == "warn"
    assert resolved.tp_range_basis == "velocity"
    np.testing.assert_allclose(resolved.tp_effective_ranges_kms, [[-3, -1]])
    assert resolved.rms_range_basis == "channel"
    assert resolved.rms_effective_ranges_kms == []
    assert resolved.rms_channel_ranges


def test_legacy_tp_and_flags_still_readable(tmp_path):
    paths = contract.SessionPaths(tmp_path, "legacy")
    contract.atomic_write_json(paths.manifest, {"session_id": "legacy"})
    contract.atomic_write_npz(
        paths.chunk(1),
        contract.tp_arrays_to_npz(
            [
                {
                    "time": np.asarray([1.0, 2.0]),
                    "tp": np.asarray([2.0, 3.0]),
                    "mode": np.asarray([1, 2]),
                    "finite": np.asarray([1.0, 1.0]),
                }
            ]
        ),
    )
    paths.set_flag("done")
    assert paths.flags_set() == ["done"]
    prior = viewer.SessionCache().tp_series(paths)
    np.testing.assert_array_equal(prior[0]["time"], [1.0, 2.0])
