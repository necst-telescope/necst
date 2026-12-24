#!/usr/bin/env python3
"""Calculate Allan variance from a record taken by ``necst allan``.

This script doesn't need ROS 2, so it can be run on any computer.
Two kinds of variance are calculated for every spectral table:

- total: the average of all channels, i.e. stability of the intensity.
- spectral: channels divided by their average at each time, then averaged to the
  given velocity widths. This is what matters for spectral line observations.

Both are normalized by the time average, so white noise gives 1 / (B tau).

Spectra broken in the transfer from the spectrometer (different from both the
previous and the next one by a factor of 2 or more) aren't used.

With ``--remove-hz``, a periodic variation such as the 1.2 Hz one and its
harmonics are subtracted before the calculation. They remain by default.

Examples
--------
$ necst allan_analyze necst_allan_20261223_150000
$ necst allan_analyze necst_allan_20261223_150000 --width 1 5
$ necst allan_analyze necst_allan_20261223_150000 --remove-hz
$ necst allan_analyze necst_allan_20261223_150000 --select board3 board4
$ necst allan_analyze necst_allan_20261223_150000 --rest-freq 115.2712 --width 10

"""

import argparse
import json
import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np

C_KMS = 299792.458
RUN_INFO_NAME = "allan_run.json"
SNAPSHOT_NAME = "spectral_recording_snapshot.toml"
MIN_PAIRS = 8
MIN_COVERAGE = 0.95
MIN_BINS = 4
N_HARMONICS = 4


@dataclass
class Curve:
    """Allan variance of one time series, or the average over spectral bins."""

    label: str
    bandwidth_hz: float
    tau: np.ndarray
    avar: np.ndarray
    n_pairs: np.ndarray
    white: np.ndarray
    fit: Optional[Tuple[float, float, float]] = field(default=None)
    tau_a: float = float("nan")
    limit: str = ""

    @property
    def tau_a_text(self) -> str:
        return f"{self.limit}{self.tau_a:.3g} s" if self.tau_a > 0 else "-"


def block_sizes(n: int, n_tau: int = 25, min_pairs: int = MIN_PAIRS) -> np.ndarray:
    """Numbers of samples to average, equally spaced in logarithm."""
    m_max = n // (min_pairs + 1)
    if m_max < 1:
        return np.array([], dtype=int)
    return np.unique(np.round(np.geomspace(1, m_max, n_tau)).astype(int))


def allan_variance(
    x: np.ndarray, m: int, min_coverage: float = MIN_COVERAGE
) -> Tuple[np.ndarray, int]:
    """Non-overlapping Allan variance for ``m``-sample averages.

    ``x`` is (time, bin) on a regular time grid, with NaN rows for missing data.
    Blocks missing more than ``1 - min_coverage`` of the samples aren't used.
    """
    n_block = len(x) // m
    blocks = x[: n_block * m].reshape(n_block, m, -1)
    valid = np.isfinite(blocks[:, :, 0])
    ok = valid.mean(axis=1) >= min_coverage
    total = np.where(valid[:, :, None], blocks, 0).sum(axis=1)
    mean = total / np.maximum(valid.sum(axis=1), 1)[:, None]
    pairs = ok[1:] & ok[:-1]
    n_pairs = int(pairs.sum())
    if n_pairs == 0:
        return np.full(x.shape[1], np.nan), 0
    diff = np.diff(mean, axis=0)[pairs]
    return 0.5 * np.mean(diff**2, axis=0), n_pairs


def fit_allan_time(
    tau: np.ndarray, avar: np.ndarray, n_pairs: np.ndarray
) -> Tuple[Optional[Tuple[float, float, float]], float, str]:
    """Fit a / tau + b * tau**gamma, then return its parameters and minimum.

    The last item is ">" or "<" if the minimum is outside the measured range.
    """
    if len(tau) < 4:
        return None, float("nan"), ""
    weight = np.sqrt(n_pairs / 3) / avar
    white = weight / tau
    target = weight * avar

    def solve(columns):
        coeff, *_ = np.linalg.lstsq(columns, target, rcond=None)
        return coeff, float(np.sum((columns @ coeff - target) ** 2))

    (a0,), chi2_white = solve(white[:, None])
    best = (float(a0), 0.0, 0.0)
    chi2_best = chi2_white
    for gamma in np.arange(0, 2.01, 0.1):
        (a, b), chi2 = solve(np.stack([white, weight * tau**gamma], axis=1))
        if a > 0 and b > 0 and chi2 < chi2_best:
            best, chi2_best = (float(a), float(b), float(gamma)), chi2
    a, b, gamma = best
    # Drift not significant, or 1/f noise which never increases again.
    if chi2_white - chi2_best < 9 or gamma < 0.05:
        return best, float(tau[-1]), ">"
    tau_a = (a / (b * gamma)) ** (1 / (gamma + 1))
    if tau_a > tau[-1]:
        return best, float(tau[-1]), ">"
    if tau_a < tau[0]:
        return best, float(tau[0]), "<"
    return best, float(tau_a), ""


def regular_grid(time: np.ndarray) -> Tuple[np.ndarray, float]:
    """Index of each sample on a regular time grid, and its interval."""
    step = np.diff(time)
    dt = float(np.median(step))
    if not dt > 0:
        raise ValueError("Timestamps are not increasing")
    # Accumulate rounded steps, so error in dt doesn't accumulate.
    count = np.maximum(np.round(step / dt).astype(int), 1)
    return np.r_[0, np.cumsum(count)], dt


def make_curve(
    label: str, x: np.ndarray, dt: float, bandwidth_hz: float, white_factor: float = 1
) -> Curve:
    taus, avars, pairs = [], [], []
    for m in block_sizes(len(x)):
        avar, n_pairs = allan_variance(x, m)
        if n_pairs >= MIN_PAIRS:
            taus.append(m * dt)
            avars.append(np.mean(avar))
            pairs.append(n_pairs)
    tau, avar, n_pairs = np.array(taus), np.array(avars), np.array(pairs)
    curve = Curve(
        label,
        bandwidth_hz,
        tau,
        avar,
        n_pairs,
        white_factor / (bandwidth_hz * tau) if len(tau) else tau,
    )
    curve.fit, curve.tau_a, curve.limit = fit_allan_time(tau, avar, n_pairs)
    return curve


def fill_gaps(x: np.ndarray, index: np.ndarray) -> np.ndarray:
    grid = np.full((index[-1] + 1, x.shape[1]), np.nan)
    grid[index] = x
    return grid


def rebin(x: np.ndarray, n: int) -> np.ndarray:
    n_bin = x.shape[1] // n
    return x[:, : n_bin * n].reshape(len(x), n_bin, n).mean(axis=2)


def remove_periodic(
    series: List[np.ndarray], index: np.ndarray, dt: float, freq: float
) -> List[np.ndarray]:
    """Subtract a periodic variation and its harmonics from (time, bin) series.

    The phase is tracked with the first series, so a slowly drifting frequency
    is followed. Then the amplitude of each harmonic is fitted to every bin.
    """
    from scipy.ndimage import gaussian_filter1d

    n_harmonics = min(N_HARMONICS, int(0.5 / dt / freq - 1e-6))
    if n_harmonics < 1:
        raise ValueError(f"{freq} Hz is too high for dt = {dt:.4g} s")

    weight = np.zeros(index[-1] + 1)
    weight[index] = 1

    def smooth(y: np.ndarray, sec: float) -> np.ndarray:
        """Gaussian smoothing which ignores missing data."""
        grid = np.zeros((len(weight),) + y.shape[1:])
        grid[index] = y
        norm = gaussian_filter1d(weight, sec / dt)[index]
        smoothed = gaussian_filter1d(grid, sec / dt, axis=0)[index]
        return smoothed / norm.reshape((-1,) + (1,) * (y.ndim - 1))

    time = index * dt
    reference = series[0][:, 0]
    z = 2 * (reference - smooth(reference, 5)) * np.exp(-2j * np.pi * freq * time)
    phase = 2 * np.pi * freq * time
    phase += np.unwrap(np.angle(smooth(z.real, 4) + 1j * smooth(z.imag, 4)))
    basis = np.array(
        [f(h * phase) for h in range(1, n_harmonics + 1) for f in (np.cos, np.sin)]
    ).T
    inverse = np.linalg.pinv(basis)
    found = np.polyfit(time, phase, 1)[0] / (2 * np.pi)
    print(f"  removed {found:.4f} Hz and harmonics (up to {n_harmonics})")

    results = []
    for x in series:
        result = x.copy()
        # In pieces, not to use too much memory with many channels.
        for i in range(0, x.shape[1], 1024):
            piece = np.asarray(x[:, i : i + 1024], dtype=np.float64)
            result[:, i : i + 1024] -= basis @ (inverse @ (piece - smooth(piece, 5)))
        results.append(result)
    return results


def drop_broken(chunks, first_row: int = 0, ratio: float = 2.0, min_ch: int = 5):
    """Replace spectra broken in transfer with NaN, so they count as missing.

    XFFTS may record a spectrum which restarts from channel 0 halfway, without
    any error. A spectrum is regarded as broken if ``min_ch`` or more channels
    differ by ``ratio`` or more from both the previous and the next spectrum.
    Two broken spectra in a row, the first and the last one aren't detected.
    """
    broken = []

    def clean(current, before, after, start):
        x = np.concatenate([before, current, after])
        middle = x[1:-1]
        differ = middle > 0  # Zeros are handled by ``analyze``.
        for other in (x[:-2], x[2:]):
            differ &= (other > 0) & (
                (middle > ratio * other) | (middle * ratio < other)
            )
        (rows,) = np.nonzero(differ.sum(axis=1) >= min_ch)
        broken.extend(int(row) + start for row in rows)
        result = current.copy()
        result[rows] = np.nan
        return result

    current = before = None
    start = first_row
    for chunk in chunks:
        chunk = np.asarray(chunk, dtype=np.float64)
        if current is not None:
            yield clean(current, before, chunk[:1], start)
            start += len(current)
            before = current[-1:]
        else:
            # Comparing with itself never detects anything.
            before = chunk[:1]
        current = chunk
    if current is not None:
        yield clean(current, before, current[-1:], start)
    if broken:
        more = ", ..." if len(broken) > 10 else ""
        rows = ", ".join(map(str, broken[:10])) + more
        print(f"  {len(broken)} broken spectra (row {rows}); not used")


def analyze(
    chunks,
    index: np.ndarray,
    dt: float,
    channel_hz: float,
    widths: Dict[str, int],
    remove_hz: Optional[float] = None,
) -> List[Curve]:
    """Calculate all the curves of a table, from chunks of (time, channel) spectra."""
    total = []
    binned: Dict[str, list] = {label: [] for label in widths}
    n_ch = 0
    for spectra in chunks:
        spectra = np.asarray(spectra, dtype=np.float64)
        n_ch = spectra.shape[1]
        mean = spectra.mean(axis=1, keepdims=True)
        # Treat spectra without valid power, e.g. all zero, as missing data.
        mean[~(np.isfinite(mean) & (mean > 0))] = np.nan
        total.append(mean)
        for label, n in widths.items():
            binned[label].append(rebin(spectra / mean, n).astype(np.float32))

    x = np.concatenate(total)
    good = np.isfinite(x[:, 0])
    if not good.all():
        print(f"  {np.sum(~good)} of {len(x)} spectra have no valid power; not used")
    if good.sum() < 2 * (MIN_PAIRS + 1):
        raise ValueError("Too few valid spectra; check the input of this board")
    x, index = x[good], index[good]
    index = index - index[0]
    series = [np.concatenate(binned[label])[good] for label in widths]
    if remove_hz:
        x, *series = remove_periodic([x, *series], index, dt, remove_hz)
    curves = [
        make_curve("total", fill_gaps(x / x.mean(), index), dt, n_ch * channel_hz)
    ]
    for (label, n), values in zip(widths.items(), series):
        x = values.astype(np.float64)
        response = x.mean(axis=0)
        # Band edges with almost no response would dominate the average.
        use = response > 0.1 * np.median(response)
        x = x[:, use] / response[use]
        curves.append(
            make_curve(
                f"spectral {label}",
                fill_gaps(x, index),
                dt,
                n * channel_hz,
                # Dividing by the average of all channels removes a bit of noise.
                white_factor=1 - n / n_ch,
            )
        )
    return curves


def channel_widths(
    widths_kms: List[float],
    channel_hz: float,
    rest_hz: Optional[float],
    n_ch: int,
) -> Dict[str, int]:
    """Number of channels to average for each velocity width; 0 means 1 channel."""
    out = {}
    for width in widths_kms:
        if width == 0:
            out["1 ch"] = 1
            continue
        if rest_hz is None:
            print(f"  skip {width:g} km/s: --rest-freq is required for this table")
            continue
        n = max(1, round(width / C_KMS * rest_hz / channel_hz))
        if n_ch // n < MIN_BINS:
            print(f"  skip {width:g} km/s: too wide for {n_ch} channels")
            continue
        out[f"{n * channel_hz / rest_hz * C_KMS:.2g} km/s ({n} ch)"] = n
    return out


def strip_header(text: str) -> str:
    """Remove comment lines added by NECST recorder."""
    return "\n".join(x for x in text.splitlines() if not x.startswith("#"))


def load_run_info(record: Path) -> dict:
    path = record / RUN_INFO_NAME
    return json.loads(strip_header(path.read_text())) if path.exists() else {}


def load_streams(record: Path) -> Dict[str, dict]:
    """Streams of spectral recording setup, by the end of the table name."""
    path = record / SNAPSHOT_NAME
    if not path.exists():
        return {}
    snapshot = tomllib.loads(path.read_text())
    streams = {}
    for stream in snapshot["streams"].values():
        axis = snapshot["frequency_axes"][stream["frequency_axis_id"]]
        streams[stream["db_table_path"].replace("/", "-")] = {
            "channel_hz": abs(axis["if_freq_step_hz"]),
            "rest_hz": stream.get("rest_frequency_hz"),
            "name": stream.get("line_name") or "",
        }
    return streams


def board_bandwidth_hz(record: Path, table_name: str) -> Optional[float]:
    """Bandwidth of the board in the telescope config saved in the record."""
    key, _, board = table_name.split("-data-spectral-")[1].rpartition("-board")
    for path in sorted(record.glob("*config.toml")):
        spectrometer = tomllib.loads(path.read_text()).get("spectrometer", {})
        bandwidth = spectrometer.get(key, spectrometer).get("bw_MHz", {})
        if board in bandwidth:
            return bandwidth[board] * 1e6
    return None


def spectrometer_time(rows: np.ndarray) -> np.ndarray:
    """Time given by the spectrometer if available, otherwise by the computer."""
    if "time_spectrometer" not in rows.dtype.names:
        return rows["time"]
    try:
        text = [x.decode()[:24] for x in rows["time_spectrometer"]]
        time = np.array(text, dtype="datetime64[us]").astype(np.int64) / 1e6
        # A transfer error may break a few of them.
        offset = time - rows["time"]
        broken = np.abs(offset - np.median(offset)) > 1
        if broken.mean() < 0.01:
            time[broken] = rows["time"][broken] + np.median(offset)
        if np.all(np.diff(time) > 0):
            return time
    except (ValueError, UnicodeDecodeError):
        pass
    return rows["time"]


def main_section(time: np.ndarray, rows: np.ndarray, info: dict) -> slice:
    start, stop = info.get("main_start_unix"), info.get("main_stop_unix")
    if start and stop:
        # Spectrum just after the start may be integrated from before it.
        (used,) = np.nonzero((time > start + 0.2) & (time < stop))
    else:
        print(f"  {RUN_INFO_NAME} is incomplete; using metadata of spectra instead")
        ids = np.char.strip(rows["id"], b" \0")
        (used,) = np.nonzero(ids == b"allan")
    if len(used) < 2 * (MIN_PAIRS + 1):
        raise ValueError(f"Only {len(used)} spectra in the continuous section")
    return slice(int(used[0]), int(used[-1]) + 1)


def plot(record: Path, results: Dict[str, List[Curve]], path: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    n_col = min(len(results), 3)
    n_row = -(-len(results) // n_col)
    fig, axes = plt.subplots(
        n_row, n_col, figsize=(5.5 * n_col, 4.5 * n_row), squeeze=False
    )
    for ax in axes.flat[len(results) :]:
        ax.set_visible(False)
    for ax, (name, curves) in zip(axes.flat, results.items()):
        for i, curve in enumerate(curves):
            if len(curve.tau) == 0:
                continue
            label = f"{curve.label}: $\\tau_A$ {curve.tau_a_text}"
            ax.loglog(curve.tau, curve.avar, "o-", ms=4, lw=1, c=f"C{i}", label=label)
        ax.set(xlabel="Integration time [s]", ylabel="Allan variance", title=name)
        ax.grid(True, which="major", lw=0.7, alpha=0.6)
        ax.grid(True, which="minor", lw=0.5, alpha=0.35)
        ax.legend(fontsize=8)
    fig.suptitle(record.name)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def display_name(table: str, line: Optional[str]) -> str:
    """Add the line name unless the table name already contains it."""

    def simplify(text: str) -> str:
        return re.sub(r"[^a-z0-9]", "", text.lower())

    if not line or simplify(line) in simplify(table):
        return table
    return f"{table} {line}"


def is_selected(name: str, select: Optional[List[str]]) -> bool:
    """Whether the name contains any of the words. ``board1`` excludes ``board10``."""
    return not select or any(
        re.search(
            re.escape(word) + (r"(?!\d)" if word[-1:].isdigit() else ""), name, re.I
        )
        for word in select
    )


def analyze_record(
    record: Path,
    widths_kms: List[float],
    rest_freq_ghz: Optional[float] = None,
    bandwidth_mhz: Optional[float] = None,
    chunk_size: int = 500,
    select: Optional[List[str]] = None,
    remove_hz: Optional[float] = None,
) -> Dict[str, List[Curve]]:
    import necstdb

    info = load_run_info(record)
    if info and not info.get("completed"):
        print("Warning: the measurement was aborted")
    streams = load_streams(record)
    db = necstdb.opendb(record)
    results = {}
    skipped, excluded = [], []
    for table_name in db.list_tables():
        if "-data-spectral-" not in table_name:
            continue
        suffix = "data-spectral-" + table_name.split("-data-spectral-")[1]
        stream = streams.get(suffix, {})
        name = display_name(suffix[len("data-spectral-") :], stream.get("name"))
        if not is_selected(name, select):
            excluded.append(name)
            continue
        print(name)

        table = db.open_table(table_name)
        try:
            if table.nrecords == 0:
                print("  skip: no data")
                continue
            first = table.read(num=1, astype="sa")
            if first["data"].ndim < 2:
                print("  skip: recorded in total power mode, no spectra")
                continue
            n_ch = first["data"].shape[1]
            columns = [
                name
                for name in ("time", "time_spectrometer", "id")
                if name in first.dtype.names
            ]
            rows = np.concatenate(
                [
                    table.read(num=chunk_size, start=i, astype="sa")[columns].copy()
                    for i in range(0, table.nrecords, chunk_size)
                ]
            )
            section = main_section(rows["time"], rows, info)
            index, dt = regular_grid(spectrometer_time(rows[section]))
            n_lost = index[-1] + 1 - len(index)
            print(
                f"  {len(index)} spectra, dt = {dt:.4g} s, "
                f"lost {n_lost} ({n_lost / (index[-1] + 1):.2%})"
            )

            channel_hz = stream.get("channel_hz")
            if bandwidth_mhz is not None:
                channel_hz = bandwidth_mhz * 1e6 / n_ch
            elif channel_hz is None:
                bandwidth = board_bandwidth_hz(record, table_name)
                if bandwidth is None:
                    raise ValueError("Bandwidth is unknown; specify --bandwidth")
                channel_hz = bandwidth / n_ch
            rest_hz = stream.get("rest_hz")
            if rest_freq_ghz is not None:
                rest_hz = rest_freq_ghz * 1e9
            widths = channel_widths(widths_kms, channel_hz, rest_hz, n_ch)

            chunks = (
                table.read(num=min(chunk_size, section.stop - i), start=i, astype="sa")[
                    "data"
                ]
                for i in range(section.start, section.stop, chunk_size)
            )
            curves = analyze(
                drop_broken(chunks, section.start),
                index,
                dt,
                channel_hz,
                widths,
                remove_hz,
            )
        except ValueError as e:
            # Don't lose the results of other tables.
            print(f"  skip: {e}")
            skipped.append(name)
            continue
        finally:
            table.close()
        for curve in curves:
            excess = curve.avar[-1] / curve.white[-1] if len(curve.tau) else np.nan
            print(
                f"  {curve.label:<24} B = {curve.bandwidth_hz / 1e6:9.4g} MHz   "
                f"tau_A = {curve.tau_a_text:<10}  "
                f"variance / white noise at longest tau = {excess:.3g}"
            )
        results[name] = curves
    if skipped:
        print(f"Warning: not analyzed: {', '.join(skipped)}")
    if excluded:
        print(f"Not selected: {', '.join(excluded)}")
    if not results:
        raise SystemExit(f"Nothing to analyze in {record}")
    return results


def main() -> None:
    p = argparse.ArgumentParser(description="Calculate Allan variance")
    p.add_argument("record", type=Path, help="Record directory of `necst allan`.")
    p.add_argument(
        "--width",
        type=float,
        nargs="+",
        default=[0, 1, 5],
        help="Velocity widths to average in km/s, 0 for 1 channel. (default: 0 1 5)",
    )
    p.add_argument(
        "--remove-hz",
        type=float,
        nargs="?",
        const=1.2,
        metavar="HZ",
        help="Subtract a periodic variation of this frequency and its harmonics. "
        "1.2 Hz if the value is omitted. (default: not removed)",
    )
    p.add_argument(
        "--select",
        nargs="+",
        metavar="NAME",
        help="Analyze only boards or lines whose name contains any of these, "
        "e.g. `board3 board4` or `J1_0`. (default: all)",
    )
    p.add_argument(
        "--rest-freq",
        type=float,
        help="Rest frequency in GHz, to convert velocity widths. "
        "Not necessary for records taken with --obs.",
    )
    p.add_argument(
        "--bandwidth",
        type=float,
        help="Bandwidth of the saved channels in MHz, if not found in the record.",
    )
    p.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path("."),
        help="Directory to save the figure. (default: current directory)",
    )
    args = p.parse_args()
    if any(not (0 <= w < np.inf) for w in args.width):
        p.error("--width must not be negative")
    if not args.record.is_dir():
        p.error(f"{args.record} is not a directory")

    if args.remove_hz is not None and not (0 < args.remove_hz < np.inf):
        p.error("--remove-hz must be positive")

    record = args.record.resolve()
    results = analyze_record(
        record,
        args.width,
        args.rest_freq,
        args.bandwidth,
        select=args.select,
        remove_hz=args.remove_hz,
    )
    args.output.mkdir(parents=True, exist_ok=True)
    removed = f"_removed{args.remove_hz:g}Hz" if args.remove_hz else ""
    stem = args.output / f"{record.name}_allan{removed}"
    plot(record, results, Path(f"{stem}.png"))
    print(f"Saved {stem}.png")


if __name__ == "__main__":
    main()
