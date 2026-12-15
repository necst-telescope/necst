#!/usr/bin/env python3
"""Serve the standalone NECST/XFFTS Quicklook web UI simulator.

This tool is intentionally independent of NECST, neclib, ROS, and real
spectrometer devices.  It serves the static Quicklook v3.12 UI simulator
located under ``necst/web/quicklook_simulator/`` so operators and developers
can inspect the layout, replay controls, and observation modes locally.
"""

from __future__ import annotations

import argparse
import functools
import signal
import sys
import threading
import webbrowser
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Optional

SIMULATOR_DIR = (
    Path(__file__).resolve().parents[1] / "necst" / "web" / "quicklook_simulator"
)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Serve the standalone NECST Quicklook web UI simulator"
    )
    parser.add_argument("--host", default="127.0.0.1", help="web bind address")
    parser.add_argument("--port", type=int, default=8093, help="web bind port")
    parser.add_argument(
        "--open",
        action="store_true",
        help="open the simulator URL in the default web browser",
    )
    args = parser.parse_args(argv)

    if not SIMULATOR_DIR.is_dir():
        print(f"error: simulator directory not found: {SIMULATOR_DIR}", file=sys.stderr)
        return 1

    handler = functools.partial(SimpleHTTPRequestHandler, directory=str(SIMULATOR_DIR))
    server = ThreadingHTTPServer((args.host, args.port), handler)
    url = f"http://{args.host}:{server.server_address[1]}/"
    print(f"Serving NECST Quicklook simulator from {SIMULATOR_DIR}")
    print(f"Open {url} (Ctrl+C to stop)")

    def _shutdown(*_args: object) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    if args.open:
        threading.Timer(0.3, lambda: webbrowser.open(url)).start()

    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
