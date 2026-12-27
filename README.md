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
The existing Web Awesome cards, local storage keys and SVG Plan view live in
`necst/web/static/progress/` as a Panel template and JSComponent.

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
