"""Command line entry points for the spectral quicklook.

* ``producer``: follow a record directory, or the newest record under a record
  root, and write the data contract (runs on the spectrometer PC, low priority).
* ``mirror``: rsync-pull a producer output tree (runs on the analysis PC).
* ``viewer``: serve the web UI for a producer output or mirror tree.
* ``demo``: synthetic observation + producer + viewer in one process.
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import tempfile
import threading
import time
import webbrowser
from pathlib import Path
from typing import List, Optional

DEFAULT_OUTPUT_ROOT = os.environ.get(
    "NECST_QUICKLOOK_ROOT", str(Path.home() / "quicklook")
)
DEFAULT_RECORD_ROOT = os.environ.get("NECST_RECORD_ROOT", str(Path.home() / "data"))
DEFAULT_VIEWER_PORT = int(os.environ.get("NECST_QUICKLOOK_PORT", "8094"))


def _stop_event() -> threading.Event:
    event = threading.Event()

    def handler(*_args: object) -> None:
        event.set()

    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)
    return event


def lower_priority(nice: int, ionice_idle: bool) -> None:
    """Lower CPU (and, on Linux, I/O) priority so data taking always wins."""

    if nice:
        try:
            os.nice(int(nice))
        except OSError:
            pass
    if ionice_idle and sys.platform.startswith("linux"):
        try:
            import subprocess

            subprocess.run(
                ["ionice", "-c", "3", "-p", str(os.getpid())],
                check=False,
                capture_output=True,
                timeout=5,
            )
        except (OSError, subprocess.SubprocessError):
            pass


def newest_record_dir(
    record_root: Path, progress_root: Optional[Path]
) -> Optional[Path]:
    """Current record: progress ``current_observation_record.txt`` or newest dir."""

    if progress_root is not None:
        marker = progress_root / "current_observation_record.txt"
        try:
            name = marker.read_text().strip().strip("/")
        except OSError:
            name = ""
        if name and (record_root / name).is_dir():
            return record_root / name
    if not record_root.is_dir():
        return None
    candidates = []
    for path in record_root.rglob("*.data"):
        if "-data-spectral-" in path.name or "-data-tp-" in path.name:
            candidates.append((path.stat().st_mtime, path.parent))
    if not candidates:
        return None
    return max(candidates)[1]


def main_producer(argv: Optional[List[str]] = None) -> int:
    from .producer import QuicklookProducer

    parser = argparse.ArgumentParser(description="NECST spectral quicklook producer")
    src = parser.add_mutually_exclusive_group()
    src.add_argument(
        "--record-dir", type=Path, help="follow this record directory only"
    )
    src.add_argument(
        "--record-root",
        type=Path,
        default=Path(DEFAULT_RECORD_ROOT),
        help="follow the newest record under this root (default: $NECST_RECORD_ROOT)",
    )
    parser.add_argument("--output-root", type=Path, default=Path(DEFAULT_OUTPUT_ROOT))
    parser.add_argument(
        "--progress-root", type=Path, default=os.environ.get("NECST_PROGRESS_ROOT")
    )
    parser.add_argument(
        "--quicklook-config", type=Path, help="TOML with a [quicklook] section"
    )
    parser.add_argument("--observation-type", help="override: PSW, GRID, OTF, ...")
    parser.add_argument(
        "--once", action="store_true", help="process existing data and exit"
    )
    parser.add_argument("--poll-interval", type=float, default=0.5)
    parser.add_argument("--write-interval", type=float, default=2.0)
    parser.add_argument("--chunk-sec", type=float, default=60.0)
    parser.add_argument("--preview-points", type=int, default=512)
    parser.add_argument("--max-records-per-poll", type=int, default=2000)
    parser.add_argument(
        "--idle-finish-sec",
        type=float,
        default=600.0,
        help="finish a session after this many seconds without new records",
    )
    parser.add_argument("--nice", type=int, default=10)
    parser.add_argument("--no-ionice", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s"
    )
    lower_priority(args.nice, not args.no_ionice)

    def make(record_dir: Path) -> QuicklookProducer:
        return QuicklookProducer(
            record_dir,
            args.output_root,
            quicklook_config=args.quicklook_config,
            observation_type=args.observation_type,
            progress_root=args.progress_root,
            preview_points=args.preview_points,
            chunk_sec=args.chunk_sec,
            write_interval_sec=args.write_interval,
            max_records_per_poll=args.max_records_per_poll,
        )

    stop = _stop_event()
    if args.record_dir:
        producer = make(args.record_dir)
        if args.once:
            return 0 if producer.run_once() else 1
        finished = producer.run_follow(
            poll_interval_sec=args.poll_interval,
            idle_finish_sec=args.idle_finish_sec,
            should_stop=stop.is_set,
        )
        return 0 if finished else 1

    # Watch mode: switch to a new session when a newer record appears.
    current: Optional[QuicklookProducer] = None
    last_check = 0.0
    while not stop.is_set():
        now = time.time()
        if now - last_check >= 5.0 or current is None:
            last_check = now
            record = newest_record_dir(args.record_root, args.progress_root)
            if record is not None and (current is None or record != current.record_dir):
                if current is not None and not current.finished:
                    logging.info(f"new record {record}; closing {current.session_id}")
                    if not (current.recording_finished() and current.finish("done")):
                        current.finish("abort", "record changed before completion")
                current = make(record)
                logging.info(f"following {record} -> session {current.session_id}")
        if current is None or current.finished:
            stop.wait(2.0)
            continue
        try:
            processed = current.step()
            if not current.record_fault:
                if processed or current.state in ("error", "incomplete"):
                    current.state = "running"
                if (
                    current.state == "running"
                    and now - current.last_new_data_unix > args.idle_finish_sec
                ):
                    current.state = "idle"
            current.flush()
            if not current.backlog() and current.recording_finished():
                if current.finish("done"):
                    continue
        except Exception as exc:
            current.state, current.last_error = "error", f"{type(exc).__name__}: {exc}"
            logging.exception("producer step failed")
            stop.wait(2.0)
            continue
        if not processed:
            stop.wait(args.poll_interval)
    if current is not None and not current.finished:
        if not current.finish("abort", "producer stopped while watching the recorder"):
            return 1
    return 0


def main_mirror(argv: Optional[List[str]] = None) -> int:
    from .mirror import RsyncMirror, SyncThresholds

    parser = argparse.ArgumentParser(
        description="rsync-pull a NECST quicklook output tree"
    )
    parser.add_argument(
        "source", help="rsync source, e.g. spectrometer-pc:/home/necst/quicklook"
    )
    parser.add_argument(
        "--dest", type=Path, default=Path(DEFAULT_OUTPUT_ROOT + "_mirror")
    )
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--rsync", default="rsync")
    parser.add_argument(
        "--rsync-option",
        action="append",
        default=[],
        help="extra rsync option, e.g. --rsync-option=--bwlimit=2000",
    )
    parser.add_argument("--delayed-sec", type=float, default=10.0)
    parser.add_argument("--stale-sec", type=float, default=30.0)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s"
    )
    mirror = RsyncMirror(
        args.source,
        args.dest,
        interval_sec=args.interval,
        timeout_sec=args.timeout,
        rsync=args.rsync,
        extra_options=args.rsync_option,
        thresholds=SyncThresholds(
            delayed_sec=args.delayed_sec, stale_sec=args.stale_sec
        ),
    )
    if args.once:
        args.dest.mkdir(parents=True, exist_ok=True)
        return 0 if mirror.sync_once() == 0 else 1
    stop = _stop_event()
    mirror.run(should_stop=stop.is_set)
    return 0


def _serve(
    root: Path, host: str, port: int, open_browser: bool, stop: threading.Event
) -> None:
    from .viewer import serve

    server = serve(root, host, port)
    url = f"http://{host}:{server.server_address[1]}/"
    print(f"NECST quicklook viewer: {url} (data root {root})", flush=True)
    if open_browser:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    stop.wait()
    server.shutdown()
    server.server_close()


def main_viewer(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="NECST spectral quicklook web viewer")
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(DEFAULT_OUTPUT_ROOT),
        help="producer output root or rsync mirror root",
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=DEFAULT_VIEWER_PORT)
    parser.add_argument("--open", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    _serve(args.root, args.host, args.port, args.open, _stop_event())
    return 0


def main_demo(argv: Optional[List[str]] = None) -> int:
    from .producer import QuicklookProducer
    from .synthetic import create_record

    parser = argparse.ArgumentParser(description="Synthetic live quicklook demo")
    parser.add_argument("--mode", default="PSW", choices=["PSW", "OTF"])
    parser.add_argument("--duration", type=float, default=1800.0)
    parser.add_argument("--workdir", type=Path)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=DEFAULT_VIEWER_PORT)
    parser.add_argument("--open", action="store_true")
    args = parser.parse_args(argv)
    work = args.workdir or Path(tempfile.mkdtemp(prefix="necst-quicklook-demo-"))
    record = work / "record" / f"demo_{args.mode.lower()}_{int(time.time())}"
    out = work / "quicklook"
    stop = _stop_event()
    threading.Thread(
        target=create_record,
        kwargs=dict(
            record_dir=record, mode=args.mode, duration_sec=args.duration, realtime=True
        ),
        daemon=True,
    ).start()
    time.sleep(1.0)
    producer = QuicklookProducer(record, out, write_interval_sec=1.0, chunk_sec=30.0)
    threading.Thread(
        target=producer.run_follow,
        kwargs=dict(
            poll_interval_sec=0.3, idle_finish_sec=15.0, should_stop=stop.is_set
        ),
        daemon=True,
    ).start()
    print(f"demo record: {record}\ndemo output: {out}", flush=True)
    _serve(out, args.host, args.port, args.open, stop)
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    commands = {
        "producer": main_producer,
        "mirror": main_mirror,
        "viewer": main_viewer,
        "demo": main_demo,
    }
    if not argv or argv[0] not in commands:
        print(
            "usage: necst-quicklook {producer,mirror,viewer,demo} [options]",
            file=sys.stderr,
        )
        return 2
    return commands[argv[0]](argv[1:])


if __name__ == "__main__":
    raise SystemExit(main())
