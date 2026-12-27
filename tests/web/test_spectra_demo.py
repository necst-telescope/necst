"""Check the deterministic synthetic feed without connecting to a telescope."""

import runpy
from pathlib import Path

import pytest


@pytest.fixture(scope="module")
def demo():
    pytest.importorskip("panel")
    return runpy.run_path(
        str(Path(__file__).resolve().parents[2] / "bin/spectra-demo.py")
    )


def test_products_and_reference_phases(demo):
    assert len(demo["PRODUCTS"]) == 23
    assert len({row["board"] for row in demo["PRODUCTS"]}) == 16
    seconds = demo["np"].array([0, 10, 20, 60, 80, 120])
    assert demo["modes"](seconds).tolist() == [0, 1, 2, 1, 2, 0]


def test_replay_mean_matches_completed_on_samples(demo):
    np = demo["np"]
    read = demo["spectra"]
    assert np.isnan(read(0)[2]).all()
    samples = [read(i)[2] for i in range(1, 9)]
    hot, off, current, mean = read(8)
    assert np.all(hot > off)
    np.testing.assert_array_equal(current, samples[-1])
    np.testing.assert_allclose(mean, np.mean(samples, axis=0))
    np.testing.assert_array_equal(read(2)[2], samples[1])
