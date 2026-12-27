# necst

[![Version](https://ghcr-badge.deta.dev/necst-telescope/necst/latest_tag?label=Latest)](https://github.com/necst-telescope/necst/pkgs/container/necst)
[![Image size](https://ghcr-badge.deta.dev/necst-telescope/necst/size?label=Size)](https://github.com/necst-telescope/necst/pkgs/container/necst)
[![Test status](https://img.shields.io/github/actions/workflow/status/necst-telescope/necst/test.yml?branch=main&logo=github&label=Test&style=flat-square)](https://github.com/necst-telescope/necst/actions)
[![codecov](https://codecov.io/github/necst-telescope/necst/branch/main/graph/badge.svg?token=XILGYELF61)](https://codecov.io/github/necst-telescope/necst)
[![License](https://img.shields.io/badge/license-MIT-blue.svg?label=License&style=flat-square)](https://github.com/necst-telescope/necst/blob/main/LICENSE)


NEw Control System for Telescope

## Features

This library provides:

- Distributed control system of radio telescopes, implemented on Python and ROS 2
- Flexibly configurable system, can coexist with current ones, powered by Docker

## Usage

```shell
docker pull ghcr.io/necst-telescope/necst:latest
```

- TBU

---

This library is using [Semantic Versioning](https://semver.org).

### Observation Progress (Panel)

The dashboard uses Panel for browser sessions and periodic updates. It calls
`build_state()` directly, with one shared ROS cache and time-sync poller.
The cards, saved layout and SVG Plan view use a Panel template with native HTML in
`necst/web/static/progress/` and a Panel JSComponent. There is no Web Awesome dependency on this page.

For a synthetic preview in a clean Python environment without ROS:

```shell
python -m pip install 'panel>=1.8,<2'
python bin/progress-demo.py --root "$(mktemp -d)" --host 127.0.0.1 --port 8080
```

Open http://127.0.0.1:8080/ and use Ctrl-C to stop the demo. For recorded
sidecars use `python bin/progress.py --serve --no-ros --root DIR`.
The terminal modes do not require Panel. For a LAN deployment, bind the
specific host IP or configure Bokeh's `BOKEH_ALLOW_WS_ORIGIN` with the
browser-facing host and port. The browser needs a WebSocket connection.

Normal updates do not poll any HTTP API. The JSON and Show all links and
existing read-only export URLs remain available. The Console and Progress
should be upgraded together and run as the same user with a shared home
directory. For the default local URL, the Console reads health and time-sync
results over `~/.cache/necst/progress-PORT.sock` (one local monitor per port).
Explicit remote or path-prefixed monitor URLs retain the HTTP health check.

To run the ROS-free integration tests with Chromium:

```shell
python -m pip install pytest playwright
python -m playwright install chromium
python -m pytest --noconftest tests/web/test_progress_panel.py
```

### Local Spectra and Console previews

Use Python 3.12 in a separate virtual environment. These demos only listen on
loopback. Start each in a separate terminal. They do not share observation
state or connect to hardware.

```shell
python -m pip install 'panel>=1.8,<2' 'nicegui>=3,<4'
python bin/spectra-demo.py --port 8093
python bin/console-nicegui-demo.py --port 8090
```

- **Spectra** at http://127.0.0.1:8093/ uses Panel with its Bokeh backend.
  Select a product in the heatmap, thumbnails or menu. Click Play replay
  to resume after selection. The 23 product definitions come from the
  reference simulator. Signals, reference phases, sync delays and integration
  windows are synthetic. The scenarios use simplified timing and are not a
  substitute for the reference simulator or NECSTDB calibration.
- **Console** at http://127.0.0.1:8090/ uses NiceGUI with the existing demo
  action handlers. It previews observation and manual controls, temporary
  notes and multi-client authority. The Progress and Spectra links default
  to ports 8080 and 8093. Override with `--progress-url` and `--spectra-url`.
  There is no live mode. The operational Console and its Web Awesome
  assets are unchanged.
