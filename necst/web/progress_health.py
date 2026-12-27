"""Progress health channel for a Console running under the same Unix user."""

from __future__ import annotations

import asyncio
import json
import socket
from pathlib import Path
from typing import Any, Callable, Dict, Optional
from urllib.parse import urlsplit


def socket_path(port: int) -> Path:
    return Path.home() / ".cache" / "necst" / f"progress-{port}.sock"


def local_port(url: str) -> Optional[int]:
    target = urlsplit(url)
    if target.scheme != "http" or target.path.strip("/"):
        return None
    if target.hostname in (
        "localhost",
        "127.0.0.1",
        "0.0.0.0",
        "::1",
        socket.gethostname(),
    ):
        return target.port or 80
    return None


def read_health(port: int, timeout: float) -> Dict[str, Any]:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(timeout)
        client.connect(str(socket_path(port)))
        with client.makefile("rb") as stream:
            return json.loads(stream.read(256 * 1024))


async def serve_health(
    port: int, snapshot: Callable[[], Dict[str, Any]]
) -> asyncio.AbstractServer:
    """Respond from Panel's own event loop, so a stalled dashboard times out."""
    path = socket_path(port)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)

    async def send(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            writer.write(json.dumps(snapshot()).encode())
            await writer.drain()
        finally:
            writer.close()

    return await asyncio.start_unix_server(send, path=str(path))
