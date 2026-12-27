#!/usr/bin/env python3
"""Local NiceGUI operator preview. Uses only the simulated command handlers."""

import argparse
import runpy
import uuid
from pathlib import Path

from nicegui import ui

demo = runpy.run_path(str(Path(__file__).with_name("console-demo.py")))


class Simulation:
    """Use the same state transitions as console-demo without an HTTP server."""

    add_log = demo["ConsoleDemoServer"].add_log

    def __init__(self):
        self.state = demo["DemoState"]()
        self.notes = []
        self.add_log(True, "Demo ready · all actions are simulated")


simulation = Simulation()


@ui.page("/")
def console():
    sid = uuid.uuid4().hex
    state = simulation.state
    ui.dark_mode().enable()
    ui.colors(primary="#1679df", negative="#cf3744")
    ui.add_css(
        """
    body.body--dark {background:#111317;color:#eef0f3;font-family:system-ui;font-size:14px}
    .nicegui-content {width:100%;display:block;padding:16px 24px}
    .q-card, .q-header {background:#1b1e23!important;border:1px solid #343941;box-shadow:none}
    .q-card {padding:18px;border-radius:12px;width:100%}
    .q-btn {text-transform:none;font-weight:600}
    .q-tab {text-transform:none;color:#a8c6e5}
    .q-tab-panel {background:#1b1e23;padding:14px 0}
    .q-field__control {background:#15171b;border-radius:6px}
    .q-splitter__separator {background:#424956;width:2px}
    .q-splitter__before {padding-right:12px}
    .q-splitter__after {padding-left:12px}
    .readout {flex:1;min-width:135px;gap:2px}
    .dim {color:#a6afbc;font-size:13px}
    @media(max-width:850px){.q-splitter{display:block}.q-splitter__panel{width:100%!important;padding:0 0 12px}.q-splitter__separator{display:none}}
    """
    )

    def act(action, **params):
        ok, reason = demo["handle_action"](simulation, action, params, sid)
        ui.notify(reason, type="positive" if ok else "negative")
        refresh()

    def toggle():
        act(
            "release_authority"
            if state.authority_session_id == sid
            else "acquire_authority"
        )

    with ui.header().classes("items-center gap-3"):
        ui.label("NECST Operator Console").classes("text-xl font-bold")
        ui.badge("DEMO · no ROS", color="orange-9")
        ui.link("Progress ↗", args.progress_url, new_tab=True)
        ui.link("Spectra ↗", args.spectra_url, new_tab=True)
        ui.space()
        authority = ui.button("Acquire authority", on_click=toggle)
        ui.button(
            "ABORT observation",
            on_click=lambda: act("abort_observation"),
            color="negative",
        ).props("outline")
        ui.button("STOP antenna", on_click=lambda: act("stop"), color="negative")

    with ui.row().classes("w-full mb-4"):
        readouts = []
        for label in [
            "Authority",
            "Observation",
            "Manual control",
            "Az / El",
            "Chopper",
            "Record",
        ]:
            with ui.card().classes("readout"):
                ui.label(label).classes("dim")
                readouts.append(ui.label("—").classes("font-bold break-all"))

    def title(name):
        ui.label(name).classes("font-bold text-lg")

    def number(name, value):
        return (
            ui.number(label=name, value=value)
            .props("outlined dense")
            .classes("grow w-28")
        )

    with ui.splitter(value=52, limits=(32, 68)).classes("w-full") as split:
        with split.before, ui.column().classes("w-full"):
            with ui.card():
                title("Observation")
                with ui.row().classes("w-full items-center"):
                    mode = (
                        ui.select(
                            ["otf", "psw", "grid", "radio_pointing"],
                            value="otf",
                            label="Mode",
                        )
                        .props("outlined dense")
                        .classes("w-36")
                    )
                    path = (
                        ui.input("Obs file on NECST side", value="orion_otf.obs")
                        .props("outlined dense")
                        .classes("grow")
                    )

                def obs(action):
                    act(action, mode=mode.value, file=path.value, channel=channel.value)

                with ui.row():
                    ui.button("Check", on_click=lambda: obs("check_observation")).props(
                        "outline"
                    )
                    ui.button(
                        "Dry run", on_click=lambda: obs("dry_run_observation")
                    ).props("outline")
                    ui.button(
                        "Start observation", on_click=lambda: obs("start_observation")
                    )
                with ui.expansion("Advanced").classes("w-full"):
                    channel = ui.input("Channel override").props("outlined dense")
                ui.label(
                    "Demo validates names and options only. No file is read."
                ).classes("dim")
            with ui.card():
                title("Observation log")

                def note():
                    if (comment.value or "").strip():
                        simulation.notes.insert(0, comment.value.strip())
                        del simulation.notes[50:]
                        comment.value = ""
                        refresh()

                with ui.row().classes("w-full items-center"):
                    comment = (
                        ui.input("Comment").props("outlined dense").classes("grow")
                    )
                    ui.button("Add comment", on_click=note)
                notes = ui.label().classes("whitespace-pre-wrap")
                ui.label("Temporary notes · cleared on demo shutdown").classes("dim")
            with ui.card():
                title("Operation log")
                log = ui.label().classes(
                    "text-sm font-mono whitespace-pre-wrap break-all"
                )
        with split.after, ui.column().classes("w-full"):
            with ui.card():
                title("Manual control")
                with ui.tabs().classes("w-full") as tabs:
                    mount, track, chop, cal, allan = [
                        ui.tab(t)
                        for t in [
                            "Mount",
                            "Tracking",
                            "Chopper",
                            "RSky / SkyDip",
                            "Allan",
                        ]
                    ]
                with ui.tab_panels(tabs, value=mount).classes("w-full"):
                    with ui.tab_panel(mount):
                        with ui.row().classes("w-full"):
                            az = number("Az [deg]", 180)
                            el = number("El [deg]", 45)
                        with ui.row():
                            ui.button(
                                "Dry run",
                                on_click=lambda: act(
                                    "mount_move_dry_run", az=az.value, el=el.value
                                ),
                            ).props("outline")
                            ui.button(
                                "Mount Move",
                                on_click=lambda: act(
                                    "mount_move", az=az.value, el=el.value
                                ),
                            )
                    with ui.tab_panel(track):
                        kind = ui.select(
                            ["name", "sun", "moon", "radec", "galactic"],
                            value="name",
                            label="Target type",
                        )
                        name = ui.input("Name", value="Orion-KL")
                        with ui.row():
                            c1 = ui.input("RA / lon")
                            c2 = ui.input("Dec / lat")
                        with ui.row():
                            ui.button(
                                "Start tracking",
                                on_click=lambda: act(
                                    "start_tracking",
                                    kind=kind.value,
                                    name=name.value,
                                    coord1=c1.value,
                                    coord2=c2.value,
                                ),
                            )
                            ui.button(
                                "Stop tracking", on_click=lambda: act("stop_tracking")
                            ).props("outline")
                    with ui.tab_panel(chop), ui.row():
                        for op in (
                            "in",
                            "out",
                            "home",
                            "status",
                            "recover",
                            "alarm_reset",
                        ):
                            ui.button(
                                op.upper().replace("_", " "),
                                on_click=lambda action=op: act("chopper_" + action),
                            )
                    with ui.tab_panel(cal):
                        with ui.row():
                            integ = number("Integration [s]", 5)
                            repeats = number("Repeats", 1)
                        with ui.row():
                            ui.button(
                                "Run RSky",
                                on_click=lambda: act(
                                    "run_rsky",
                                    integ=integ.value,
                                    n=str(repeats.value).removesuffix(".0"),
                                ),
                            )
                            ui.button(
                                "Run SkyDip",
                                on_click=lambda: act("run_skydip", integ=integ.value),
                            )
                    with ui.tab_panel(allan):
                        duration = number("Time [min]", 60)
                        load = ui.select(["hot", "sky"], value="hot", label="Load")
                        ui.button(
                            "Run Allan",
                            on_click=lambda: act(
                                "run_allan", time_min=duration.value, load=load.value
                            ),
                        )
            with ui.card():
                title("Runtime")
                ui.label(
                    "Simulation only · no telescope, ROS, files or recorder connected"
                ).classes("dim")
                command = ui.label()
                ui.label(
                    "Progress and Spectra are independent synthetic feeds."
                ).classes("dim")

    def refresh():
        held = state.authority_session_id == sid
        authority.text = "Release authority" if held else "Acquire authority"
        authority.set_enabled(held or not state.authority_held)
        values = [
            "mine" if held else ("other session" if state.authority_held else "free"),
            state.state,
            state.manual_state,
            f"{state.az:.2f}° / {state.el:.2f}°",
            state.chopper_state,
            state.record_name or "—",
        ]
        for label, value in zip(readouts, values):
            label.text = value
        command.text = f"Task　{state.active_task}　 |　 Command Az / El　{state.command_az} / {state.command_el}"
        log.text = "\n".join(
            f"{row.time}  {'OK' if row.ok else 'NG'}  {row.message}"
            for row in reversed(state.log[-12:])
        )
        notes.text = "\n".join(simulation.notes[:5])

    def release():
        if state.authority_session_id == sid:
            demo["handle_action"](simulation, "release_authority", {}, sid)

    ui.context.client.on_delete(release)
    refresh()
    ui.timer(0.5, refresh)


if __name__ in {"__main__", "__mp_main__"}:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--progress-url", default="http://127.0.0.1:8080/")
    parser.add_argument("--spectra-url", default="http://127.0.0.1:8093/")
    args = parser.parse_args()
    ui.run(
        host="127.0.0.1",
        port=args.port,
        reload=False,
        show=False,
        title="NECST Operator Console · Demo",
    )
