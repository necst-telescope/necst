import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pytest

path = Path(__file__).parents[1] / "bin" / "allan_analyze.py"
spec = importlib.util.spec_from_file_location("allan_analyze", path)
allan = importlib.util.module_from_spec(spec)
sys.modules["allan_analyze"] = allan
spec.loader.exec_module(allan)


def test_allan_variance_by_hand():
    x = np.array([10.0, 12, 11, 13])[:, None]
    assert allan.allan_variance(x, 1)[0] == pytest.approx(1.5)
    assert allan.allan_variance(x, 2)[0] == pytest.approx(0.5)


def test_gap_is_not_bridged():
    x = np.array([0.0, 0, np.nan, 100, 100])[:, None]
    avar, n_pairs = allan.allan_variance(x, 1)
    assert avar == pytest.approx(0)
    assert n_pairs == 2


def test_regular_grid():
    index, dt = allan.regular_grid(np.array([0, 0.1, 0.2, 0.5, 0.6]) + 1.8e9)
    assert index.tolist() == [0, 1, 2, 5, 6]
    assert dt == pytest.approx(0.1, rel=1e-4)


def test_white_noise():
    rng = np.random.default_rng(0)
    n_ch, channel_hz, dt = 64, 1e5, 0.1
    spectra = 5 * (1 + rng.normal(size=(20000, n_ch)) / np.sqrt(channel_hz * dt))
    total, narrow, wide = allan.analyze(
        np.array_split(spectra, 7), np.arange(20000), dt, channel_hz, {"1": 1, "8": 8}
    )
    assert total.bandwidth_hz == pytest.approx(n_ch * channel_hz)
    assert wide.bandwidth_hz == pytest.approx(8 * channel_hz)
    for curve in (total, narrow, wide):
        short = curve.tau < 2
        assert curve.avar[short] == pytest.approx(curve.white[short], rel=0.1)
        assert curve.limit == ">"


def test_invalid_spectra_are_ignored(capsys):
    rng = np.random.default_rng(0)
    n_ch, channel_hz, dt = 64, 1e5, 0.1
    spectra = 5 * (1 + rng.normal(size=(5000, n_ch)) / np.sqrt(channel_hz * dt))
    spectra[[0, 100, 101]] = 0
    spectra[200, 3] = np.nan
    curves = allan.analyze([spectra], np.arange(5000), dt, channel_hz, {"1": 1})
    assert "4 of 5000 spectra" in capsys.readouterr().out
    for curve in curves:
        short = curve.tau < 1
        assert curve.avar[short] == pytest.approx(curve.white[short], rel=0.15)


def test_broken_spectra_are_dropped(capsys):
    rng = np.random.default_rng(0)
    bandpass = np.geomspace(1, 100, 64)
    spectra = bandpass * (1 + 0.01 * rng.normal(size=(30, 64)))
    # Restarts from channel 0 halfway, at the end and the start of chunks.
    for row, cut in [(9, 40), (20, 50)]:
        spectra[row, cut:] = bandpass[: 64 - cut]
    chunks = [spectra[:10], spectra[10:20], spectra[20:]]
    result = np.concatenate(list(allan.drop_broken(chunks, first_row=100)))
    assert np.flatnonzero(np.isnan(result).all(axis=1)).tolist() == [9, 20]
    assert np.delete(result, [9, 20], axis=0) == pytest.approx(
        np.delete(spectra, [9, 20], axis=0)
    )
    assert "2 broken spectra (row 109, 120)" in capsys.readouterr().out


def test_level_change_is_not_broken():
    spectra = np.ones((20, 16))
    spectra[10:] = 5
    spectra[5] = 0
    result = np.concatenate(list(allan.drop_broken([spectra])))
    assert result == pytest.approx(spectra)


def test_periodic_variation_is_removed(capsys):
    rng = np.random.default_rng(0)
    n, n_ch, channel_hz, dt = 6000, 64, 2.5e6, 0.1
    time = np.arange(n) * dt
    # Frequency drifts around 1.2 Hz; the shape of the band also varies.
    phase = 2 * np.pi * 1.1994 * time + 0.8 * np.sin(2 * np.pi * time / 400)
    shape = np.linspace(-0.5, 1.5, n_ch)
    wave = 0.02 * (np.sin(phase) + 0.3 * np.sin(2 * phase))
    noise = rng.normal(size=(n, n_ch)) / np.sqrt(channel_hz * dt)
    spectra = 5 * (1 + noise + wave[:, None] * shape)
    index = np.delete(np.arange(n), [1000, 1001, 3000])
    spectra = spectra[index]
    raw = allan.analyze([spectra], index, dt, channel_hz, {"1": 1})
    removed = allan.analyze([spectra], index, dt, channel_hz, {"1": 1}, remove_hz=1.2)
    assert "removed 1.199" in capsys.readouterr().out
    for before, after in zip(raw, removed):
        short = after.tau < 1
        assert before.avar[short][0] > 3 * before.white[short][0]
        assert after.avar[short] == pytest.approx(after.white[short], rel=0.2)


def test_broken_timestamps_are_replaced():
    pc = 1.8e9 + np.arange(1000) * 0.1
    stamp = (pc - 0.07).copy()
    stamp[500] += 230
    rows = np.zeros(1000, dtype=[("time", "f8"), ("time_spectrometer", "S32")])
    rows["time"] = pc
    rows["time_spectrometer"] = [
        f"{np.datetime64(int(round(t * 1e6)), 'us')}GPS".encode() for t in stamp
    ]
    time = allan.spectrometer_time(rows)
    assert np.diff(time) == pytest.approx(0.1, abs=1e-3)


def test_board_without_signal():
    with pytest.raises(ValueError, match="Too few valid spectra"):
        allan.analyze([np.zeros((100, 8))], np.arange(100), 0.1, 1e5, {"1": 1})


def test_allan_time_of_random_walk():
    rng = np.random.default_rng(0)
    white, walk, dt = 1e-3, 3e-5, 0.1
    x = 1 + white * rng.normal(size=50000) + walk * np.cumsum(rng.normal(size=50000))
    curve = allan.make_curve("", x[:, None], dt, 1 / (white**2 * dt))
    # white**2 / m + walk**2 * m / 3 is the minimum at this time.
    assert curve.limit == ""
    assert curve.tau_a == pytest.approx(np.sqrt(3) * white / walk * dt, rel=0.3)


def test_display_name():
    name = "xffts-board1__12CO_J2_1"
    assert allan.display_name(name, "12CO J=2-1") == name
    assert allan.display_name("xffts-board1", "CO") == "xffts-board1 CO"
    assert allan.display_name("xffts-board1", None) == "xffts-board1"


def test_select():
    name = "xffts-board1__12CO_J2_1"
    assert allan.is_selected(name, None)
    assert allan.is_selected(name, ["board3", "board1"])
    assert allan.is_selected(name, ["12co"])
    assert not allan.is_selected(name, ["J1_0"])
    assert not allan.is_selected("xffts-board10", ["board1"])


def test_channel_widths(capsys):
    widths = allan.channel_widths([0, 1, 1000], 76296.27, 115.2712018e9, 1612)
    assert list(widths.values()) == [1, 5]
    assert allan.channel_widths([1], 76296.27, None, 1612) == {}


def test_run_info_with_recorder_header(tmp_path):
    header = "# Original file: allan_run.json\n# Recorded time: 1.0\n"
    text = header + json.dumps({"completed": True}, indent=2)
    (tmp_path / "allan_run.json").write_text(text)
    assert allan.load_run_info(tmp_path) == {"completed": True}
