#!/usr/bin/env python3
"""Panel Spectra demo. Synthetic data only, no ROS, recorder or instrument."""

import argparse
import json
import time
from functools import lru_cache
from pathlib import Path

import numpy as np
import panel as pn
from bokeh.events import Tap
from bokeh.models import BoxAnnotation, Range1d, Span
from bokeh.plotting import figure

# Share the reference simulator's product definitions without executing its JS.
CATALOG = Path(__file__).resolve().parents[1] / "necst/web/quicklook_simulator/app.js"
PRODUCTS, _ = json.JSONDecoder().raw_decode(
    CATALOG.read_text(encoding="utf-8").split("const products = ", 1)[1]
)
N = len(PRODUCTS)
V = np.linspace(-160, 160, 720)
BLUE, GOLD, MINT = "#55baff", "#ffd069", "#67dfc0"
SCENARIOS = {
    "OTF short": 600,
    "OTF long 90m": 5400,
    "PSW": 420,
    "Grid short": 600,
    "Grid long 120m": 7200,
    "RadioPointing scan": 360,
    "RadioPointing point": 360,
    "Skydip runtime": 360,
}
CSS = """
html,body {background:#0b111a;color:#edf4ff;font:14px system-ui,sans-serif;margin:0}
h1,h2,p {margin:0} h1 {font-size:22px} h2 {font-size:16px}
small {color:#9fb1c6} .mode {color:#65dbbc;font-weight:bold}
.tiles {display:grid;grid-template-columns:repeat(auto-fit,minmax(135px,1fr));gap:8px}
.tiles div {padding:10px 12px;border:1px solid #2a3a4d;border-radius:8px;background:#142031}
.tiles b {display:block;font-size:16px;margin-top:4px}
"""
CARD = {
    "flex": "1 1 440px",
    "background": "#111b28",
    "border": "1px solid #2a3a4d",
    "border-radius": "12px",
    "padding": "10px",
}


def modes(t):
    return np.select([t % 120 < 10, t % 60 < 20], [0, 1], 2)


@lru_cache(maxsize=32)
def noise_sum(count):
    # Scrubbing and replaying a unit must yield identical samples.
    rng = np.random.default_rng(117)
    shape = (N, len(V))
    # Sum deterministic synthetic noise without storing a history cube.
    # The cumulative sum of the first n harmonics has a closed form.
    phase = rng.uniform(-np.pi, np.pi, shape)
    freq = rng.uniform(0.0001, np.pi, shape)
    total = (
        np.sqrt(2)
        * np.sin(count * freq / 2)
        * np.cos(phase + (count + 1) * freq / 2)
        / np.sin(freq / 2)
    )
    return total * 0.003


def spectra(count):
    """Deterministic current and cumulative ON measurements in receiver counts."""
    x = V[None, :]
    gain = np.array([p["gain"] for p in PRODUCTS])[:, None]
    amplitude = np.array([p["lineAmp"] for p in PRODUCTS])[:, None]
    baseline = gain * (1 + 0.07 * np.cos(x / 50) + 0.012 * np.sin(x / 6))
    off = baseline * 1000
    hot = off * 1.52
    center = -12 + np.arange(N)[:, None] % 6
    signal = amplitude * (
        np.exp(-(((x - center) / 6) ** 2)) + 0.35 * np.exp(-(((x - 9) / 9) ** 2))
    )
    if count == 0:
        return hot, off, np.full_like(off, np.nan), np.full_like(off, np.nan)
    total = noise_sum(count)
    current = off * (1 + signal + total - noise_sum(count - 1))
    mean = off * (1 + signal + total / count)
    return hot, off, current, mean


def plot(y, height, x="Elapsed time [s]", **kwargs):
    fig = figure(
        height=height,
        sizing_mode="stretch_width",
        toolbar_location=None,
        tools="pan,wheel_zoom,reset,tap",
        active_scroll=None,
        background_fill_color="#09111c",
        border_fill_color="#111b28",
        outline_line_color="#304154",
        x_axis_label=x,
        y_axis_label=y,
        **kwargs,
    )
    fig.grid.grid_line_color = "#26384a"
    fig.axis.axis_label_text_color = "#c4d4e5"
    fig.axis.major_label_text_color = "#a4bfd9"
    fig.axis.axis_line_color = "#56718a"
    return fig


def select(label, choices, value=None, width=155):
    return pn.widgets.Select(
        name=label,
        options=choices,
        width=width,
        **({"value": value} if value is not None else {}),
    )


def dashboard():
    scenario = select("Scenario", list(SCENARIOS))
    source = select(
        "Data source",
        {"Direct local": 1, "rsync 5 s": 5, "rsync 10 s": 10, "Bursty sync": -1},
    )
    product = select(
        "Product",
        {f"{p['short']}   ·   B{p['board']:02}": i for i, p in enumerate(PRODUCTS)},
        width=192,
    )
    scale = select("TP scale", ["Raw TP", "log10 Raw TP", "Mode normalized"])
    window = select(
        "TP view",
        {"Overview": 0, "Last 60 s": 60, "Last 5 min": 300, "Last 10 min": 600},
    )
    avg = select("Scan integration", {f"{n} s": n for n in (2, 5, 10, 15, 30)}, 5, 120)
    speed = select("Replay speed", {f"{n}×": n for n in (1, 3, 5, 10, 30, 60)}, 3, 112)
    pause = pn.widgets.Checkbox(name="Pause on product click", value=True)
    play = pn.widgets.Toggle(
        name="Pause replay", value=True, button_type="primary", width=130
    )
    timebar = pn.widgets.IntSlider(
        name="Time [s]", start=0, end=600, value=165, sizing_mode="stretch_width"
    )
    tref = pn.widgets.FloatInput(
        name="Tref [K]", value=273.15, start=1, end=999, width=110
    )
    rms = pn.widgets.IntRangeSlider(
        name="RMS window [km/s] · ±", start=20, end=160, value=(90, 150), width=215
    )
    tp_range = pn.widgets.IntRangeSlider(
        name="TP window [km/s]", start=-160, end=160, value=(-30, 30), width=215
    )
    status = pn.pane.HTML(sizing_mode="stretch_width")
    summary = pn.pane.HTML(sizing_mode="stretch_width")
    metrics = pn.pane.HTML(sizing_mode="stretch_width")
    heat = plot("Product", 222, y_range=Range1d(N, 0), x_range=Range1d(0, 165))
    heat.yaxis.ticker = [i + 0.5 for i in range(0, N, 4)]
    heat.yaxis.major_label_overrides = {
        i + 0.5: p["short"] for i, p in enumerate(PRODUCTS)
    }
    image = heat.image(
        image=[np.zeros((N, 2))], x=0, y=0, dw=1, dh=N, palette="Viridis256"
    )
    highlight = BoxAnnotation(
        bottom=0, top=1, line_color=GOLD, line_width=2, fill_alpha=0
    )
    heat.add_layout(highlight)
    tp = plot("TP", 185, x_range=heat.x_range)
    trace = tp.line([], [], color=MINT, line_width=1.5)
    raw = plot("Receiver counts", 235, "Velocity [km/s]")
    cal = plot("T [K]", 320, "Velocity [km/s]")
    raw_lines = [
        raw.line([], [], line_color=c, legend_label=l)
        for c, l in [(GOLD, "HOT"), (MINT, "OFF"), (BLUE, "ON")]
    ]
    current = cal.line([], [], color=BLUE, line_width=1.1, legend_label="Current")
    mean = cal.line([], [], color=GOLD, line_width=2, legend_label="Mean")
    bands = [
        BoxAnnotation(fill_color="#99aaff", fill_alpha=0.11, line_alpha=0)
        for _ in range(2)
    ]
    for band in bands:
        cal.add_layout(band)
    cal.add_layout(Span(location=0, dimension="width", line_color="#6b8298"))
    for chart in (raw, cal):
        chart.legend.orientation = "horizontal"
        chart.legend.background_fill_color = "#111b28"
        chart.legend.label_text_color = "#d4e4fa"
        chart.legend.border_line_alpha = 0
        chart.legend.label_text_font_size = "11px"
        chart.legend.padding = 4
        chart.legend.click_policy = "hide"
    # One canvas for all thumbnails. Row/column coordinates also identify taps.
    thumbs = plot("", 345, "", x_range=(0, 4), y_range=(0, 6))
    thumbs.axis.visible = False
    thumbs.grid.visible = False

    pos = np.arange(N)
    xs = pos % 4 + 0.05 + 0.9 * np.linspace(0, 1, 180)[None, :].T
    level = 5 - pos // 4 + 0.28
    mini = thumbs.multi_line(
        xs=list(xs.T), ys=list(np.zeros_like(xs.T)), color=BLUE, line_alpha=0.7
    )
    mini_avg = thumbs.multi_line(
        xs=list(xs.T), ys=list(np.zeros_like(xs.T)), color=GOLD
    )
    thumbs.text(
        pos % 4 + 0.05,
        level + 0.37,
        text=[p["short"] for p in PRODUCTS],
        text_color="#dceaff",
        text_font_size="11px",
    )
    focus = BoxAnnotation(
        fill_alpha=0.08, fill_color=BLUE, line_color=BLUE, line_width=2
    )
    thumbs.add_layout(focus)

    def pick(i):
        if 0 <= i < N:
            product.value = i
            if pause.value:
                play.value = False

    thumbs.on_event(Tap, lambda e: pick((5 - int(e.y)) * 4 + int(e.x)))
    heat.on_event(Tap, lambda e: pick(int(e.y)))

    def refresh(*_):
        i = product.value
        p = PRODUCTS[i]
        wall = timebar.value
        interval = source.value
        if interval < 0:
            # Four sync events per 30 s, with unequal gaps.
            t = wall - wall % 30 + max(v for v in (0, 3, 13, 17) if v <= wall % 30)
        else:
            t = wall // interval * interval
        start = max(0, t - window.value) if window.value else 0
        axis = np.linspace(start, t, min(720, max(2, t - start + 1)))
        m = modes(axis)
        skydip = scenario.value.startswith("Skydip")
        unit_sec = (
            avg.value
            if scenario.value.startswith(("OTF", "RadioPointing scan"))
            else 30
        )
        # Each minute has 20 s of reference time followed by 40 s on source.
        per_block = 40 // unit_sec
        count = t // 60 * per_block + max(0, t % 60 - 20) // unit_sec
        hot, off, on, acc = spectra(count)
        k = tref.value
        cur = (on - off) / (hot - off) * k
        avg_k = (acc - off) / (hot - off) * k
        left, right = tp_range.value
        # Include the closest preview channel even for a zero-width range.
        limits = [np.argmin(abs(V - bound)) for bound in (left, right)]
        base = np.mean(off[:, limits[0] : limits[1] + 1], axis=1)[:, None]
        idx = np.arange(N)[:, None]
        data = base * (
            np.choose(m, [1.52, 1.0, 1.009])
            + 0.008 * np.sin(axis / 5 + idx)
            + 0.0015 * np.cos(axis * 3 + idx)
        )
        if skydip:
            data += base * 0.12 / np.sin(np.deg2rad(80 - 60 * axis / 360))
        if scale.value == "log10 Raw TP":
            data = np.log10(data)
        elif scale.value == "Mode normalized":
            for mode in np.unique(m):
                group = m == mode
                data[:, group] /= np.median(data[:, group], axis=1)[:, None]
        heat.x_range.start = start
        heat.x_range.end = max(start + 1, t)
        heatmap = np.clip((data - data.min()) / max(np.ptp(data), 1e-8), 0, 1)
        image.data_source.data = dict(
            image=[heatmap[::-1].copy()], x=[start], dw=[max(1, t - start)]
        )
        image.glyph.x = "x"
        image.glyph.dw = "dw"
        highlight.update(bottom=i, top=i + 1)
        trace.data_source.data = dict(x=axis, y=data[i])
        tp.yaxis.axis_label = scale.value
        for line, val in zip(raw_lines, (hot[i], off[i], on[i])):
            line.data_source.data = dict(x=V, y=val)
        lo, hi = rms.value
        bands[0].update(left=-hi, right=-lo, visible=not skydip)
        bands[1].update(left=lo, right=hi, visible=not skydip)
        mask = (np.abs(V) >= lo) & (np.abs(V) <= hi)
        if skydip:
            elev = 80 - 60 * np.arange(0, t + 1, 15) / 360
            air = 1 / np.sin(np.deg2rad(elev))
            temp = k * (1 - np.exp(-(0.12 + i * 0.002) * air))
            current.data_source.data = dict(x=air, y=temp + np.sin(air * 18))
            mean.data_source.data = dict(x=air, y=temp)
            cal.xaxis.axis_label = "Airmass"
            info = "Skydip · simulated sky temperature vs. airmass"
        else:
            current.data_source.data = dict(x=V, y=cur[i])
            mean.data_source.data = dict(x=V, y=avg_k[i])
            cal.xaxis.axis_label = "Velocity [km/s]"
            info = (
                f"RMS · current {np.std(cur[i,mask]):.2f} K　 mean {np.std(avg_k[i,mask]):.2f} K　 |v| = {lo}–{hi} km/s"
                if count and mask.any()
                else "Waiting for a complete ON integration"
            )

        def rms_text(values):
            return f"{np.std(values[mask]):.2f}" if count and mask.any() else "—"

        rows = "".join(
            f'<tr style="color:{MINT if j==i else "#cbd7e4"}"><td>{row["short"]}</td><td>{row["setup"]}</td>'
            f'<td>{row["board"]:02}</td><td>{data[j,-1]:.3f}</td><td>{rms_text(cur[j])}</td><td>{rms_text(avg_k[j])}</td></tr>'
            for j, row in enumerate(PRODUCTS)
        )
        status.object = (
            '<table style="width:100%;text-align:left;font-variant-numeric:tabular-nums"><thead><tr>'
            f"<th>Product</th><th>Setup</th><th>Board</th><th>{scale.value}</th><th>RMS current [K]</th><th>RMS mean [K]</th>"
            f"</tr></thead><tbody>{rows}</tbody></table>"
        )
        metrics.object = f"<b>{p['line']}　·　{p['setup']}</b>　 {info}"
        for glyph, values in [(mini, cur), (mini_avg, avg_k)]:
            glyph.data_source.data = dict(
                xs=list(xs.T),
                ys=list(level[:, None] + np.clip(values[:, ::4] / 35, -0.22, 0.35)),
            )
        x, y = i % 4, 5 - i // 4
        focus.update(left=x, right=x + 1, bottom=y, top=y + 1)
        cards = [
            ("SCENARIO", scenario.value),
            ("TIME", f"{wall} / {timebar.end} s"),
            ("SYNC LAG", f"{wall-t} s"),
            ("OBSMODE", ["HOT", "OFF", "ON"][int(m[-1])]),
            ("PRODUCT", p["short"]),
            ("BOARD", f"{p['board']:02} · {p['pol']}"),
            ("REST GHz", p["rest_ghz"]),
            ("COMPLETE ON", count),
        ]
        summary.object = (
            '<div class="tiles">'
            + "".join(f"<div><small>{a}</small><b>{b}</b></div>" for a, b in cards)
            + "</div>"
        )

    def reset(_):
        timebar.value = 0
        timebar.end = SCENARIOS[scenario.value]
        refresh()

    scenario.param.watch(reset, "value")
    for control in (source, product, scale, window, avg, timebar, tref, rms, tp_range):
        control.param.watch(refresh, "value")
    clock = time.monotonic()

    def toggle(_):
        nonlocal clock
        clock = time.monotonic()
        play.name = "Pause replay" if play.value else "Play replay"
        if play.value and timebar.value == timebar.end:
            timebar.value = 0

    play.param.watch(toggle, "value")
    speed.param.watch(toggle, "value")

    def tick():
        nonlocal clock
        if not play.value:
            return
        n = int((time.monotonic() - clock) * speed.value)
        if n:
            clock += n / speed.value
            timebar.value = min(timebar.end, timebar.value + n)
            if timebar.value == timebar.end:
                play.value = False

    refresh()
    pn.state.add_periodic_callback(tick, period=500)

    def heading(text):
        return pn.pane.HTML(f"<h2>{text}</h2>")

    left = pn.Column(
        heading("All-product TP monitor"),
        heat,
        tp,
        heading("Raw reference spectra"),
        raw,
        styles=CARD,
        min_width=300,
        sizing_mode="stretch_width",
    )
    right = pn.Column(
        heading("Rough calibrated spectra / Skydip"),
        cal,
        metrics,
        heading("All products · click a tile to select"),
        thumbs,
        styles=CARD,
        min_width=300,
        sizing_mode="stretch_width",
    )
    return pn.Column(
        pn.pane.HTML(
            '<h1>NECST / XFFTS　Spectra Qlook　<small class="mode">DEMO</small></h1><small>23 synthetic products · no instrument connection · time and sync are simulated</small>'
        ),
        pn.FlexBox(
            scenario,
            source,
            product,
            scale,
            window,
            avg,
            tref,
            tp_range,
            rms,
            speed,
            play,
            pause,
            align_items="end",
        ),
        timebar,
        summary,
        pn.FlexBox(left, right, sizing_mode="stretch_width"),
        pn.Column(
            heading("Product status"), status, styles=CARD, sizing_mode="stretch_width"
        ),
        sizing_mode="stretch_width",
        margin=12,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8093)
    parser.add_argument("--open", action="store_true")
    args = parser.parse_args()
    pn.extension(raw_css=[CSS])
    pn.config.theme = "dark"
    pn.serve(
        dashboard,
        address="127.0.0.1",
        port=args.port,
        websocket_origin=[f"127.0.0.1:{args.port}", f"localhost:{args.port}"],
        title="NECST · Spectra Qlook",
        show=args.open,
    )
