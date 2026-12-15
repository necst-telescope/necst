"""Serve bundled static files (Web Awesome, NECST theme) for the web GUIs.

The console and progress servers run on observatory machines that may have no
internet access, so every UI asset is shipped inside the package under
``necst/web/static`` and served from the ``/static/`` URL prefix.
"""

from __future__ import annotations

import mimetypes
from http import HTTPStatus
from pathlib import Path
from typing import Optional

STATIC_ROOT = Path(__file__).resolve().parent / "static"
STATIC_PREFIX = "/static/"

_EXTRA_TYPES = {
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".svg": "image/svg+xml",
    ".json": "application/json",
    ".woff2": "font/woff2",
}


def resolve_static_path(url_path: str) -> Optional[Path]:
    """Return the file for ``/static/...`` or None if it is missing or unsafe."""

    if not url_path.startswith(STATIC_PREFIX):
        return None
    relative = url_path[len(STATIC_PREFIX) :].split("?", 1)[0].split("#", 1)[0]
    if not relative:
        return None
    candidate = (STATIC_ROOT / relative).resolve()
    try:
        candidate.relative_to(STATIC_ROOT)
    except ValueError:
        return None
    return candidate if candidate.is_file() else None


def content_type_for(path: Path) -> str:
    return _EXTRA_TYPES.get(path.suffix) or (
        mimetypes.guess_type(path.name)[0] or "application/octet-stream"
    )


def send_static(handler, url_path: str) -> bool:
    """Write a static file response to ``handler``.

    Returns True if ``url_path`` is under ``/static/`` (handled, including 404),
    False if the caller should continue its own routing.
    """

    if not url_path.startswith(STATIC_PREFIX):
        return False
    path = resolve_static_path(url_path)
    if path is None:
        handler.send_error(HTTPStatus.NOT_FOUND, "not found")
        return True
    body = path.read_bytes()
    handler.send_response(HTTPStatus.OK)
    handler.send_header("Content-Type", content_type_for(path))
    handler.send_header("Content-Length", str(len(body)))
    # Vendored libraries live under a versioned directory and never change in
    # place; unversioned NECST files (theme CSS) must be revalidated so a
    # deployment shows up on the next reload.
    versioned = path.relative_to(STATIC_ROOT).parts[:1] == ("vendor",)
    handler.send_header(
        "Cache-Control", "public, max-age=86400" if versioned else "no-cache"
    )
    handler.end_headers()
    handler.wfile.write(body)
    return True
