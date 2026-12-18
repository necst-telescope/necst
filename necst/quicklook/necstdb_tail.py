"""Incremental reader of NECSTDB tables that returns complete records only.

NECSTDB stores each table as ``<name>.header`` (JSON column definitions) and
``<name>.data`` (fixed-size little-endian records appended by the recorder).
Because every record has the same size, the number of complete records is
``file_size // record_size`` and a partially written tail is never decoded.

The reader never writes to, locks or truncates the data file.
"""

from __future__ import annotations

import json
import os
import re
import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

_SINGLE_FIELD = re.compile(r"^(\d*)([?bBhHiIqQfdsc])$")
_NUMPY_CODES = {
    "?": "?",
    "b": "i1",
    "B": "u1",
    "h": "<i2",
    "H": "<u2",
    "i": "<i4",
    "I": "<u4",
    "q": "<i8",
    "Q": "<u8",
    "f": "<f4",
    "d": "<f8",
    "c": "S1",
}


def _field_dtype(fmt: str) -> Tuple[Any, int]:
    """Return ``(numpy dtype spec, byte size)`` for one NECSTDB column format."""

    size = struct.calcsize("<" + fmt)
    match = _SINGLE_FIELD.match(fmt)
    if match is None:
        # e.g. repeated strings "5s5s5s" or exotic formats: keep raw bytes.
        return (f"V{size}" if size > 0 else None), size
    count_text, code = match.groups()
    count = int(count_text) if count_text else 1
    if size == 0:
        return None, 0
    if code == "s":
        return f"S{count}", size
    base = _NUMPY_CODES[code]
    if count == 1:
        return base, size
    return (base, (count,)), size


def table_dtype(header: Dict[str, Any]) -> Tuple[np.dtype, int]:
    """Build a packed structured dtype from a NECSTDB header."""

    names: List[str] = []
    formats: List[Any] = []
    offsets: List[int] = []
    offset = 0
    seen: Dict[str, int] = {}
    for column in header.get("data", []):
        key = str(column["key"])
        dtype, size = _field_dtype(str(column["format"]))
        if dtype is not None:
            if key in seen:
                seen[key] += 1
                key = f"{key}__{seen[key]}"
            else:
                seen[key] = 0
            names.append(key)
            formats.append(dtype)
            offsets.append(offset)
        offset += size
    dtype = np.dtype(
        {"names": names, "formats": formats, "offsets": offsets, "itemsize": offset}
    )
    return dtype, offset


def decode_text(value: Any) -> str:
    """Decode a fixed-size NECSTDB string column (space or NUL padded)."""

    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    return str(value).replace("\x00", "").strip()


@dataclass
class TailState:
    """Cursor of one table. Persisted in ``producer_status.json``."""

    records_read: int = 0
    inode: int = -1
    resets: int = 0


class NECSTDBTableTail:
    """Follow one NECSTDB table and yield newly completed records."""

    def __init__(self, db_dir: os.PathLike, table_name: str) -> None:
        self.db_dir = Path(db_dir)
        self.table_name = table_name
        self.data_path = self.db_dir / f"{table_name}.data"
        self.header_path = self.db_dir / f"{table_name}.header"
        with self.header_path.open("r") as f:
            self.header: Dict[str, Any] = json.load(f)
        self.dtype, self.record_size = table_dtype(self.header)
        self.state = TailState()
        self.incomplete_tail_bytes = 0

    @property
    def columns(self) -> List[str]:
        return list(self.dtype.names or ())

    def available_records(self) -> int:
        try:
            stat = self.data_path.stat()
        except FileNotFoundError:
            return 0
        if self.record_size <= 0:
            return 0
        self.incomplete_tail_bytes = stat.st_size % self.record_size
        return stat.st_size // self.record_size

    def poll(self, max_records: Optional[int] = None) -> np.ndarray:
        """Read records appended since the last call.

        File shrink or inode change (rotation / re-creation) resets the cursor so
        that the caller sees the data again from the beginning; ``state.resets``
        is incremented so that the caller can discard derived state.
        """

        try:
            stat = self.data_path.stat()
        except FileNotFoundError:
            return np.zeros(0, dtype=self.dtype)
        if self.record_size <= 0:
            return np.zeros(0, dtype=self.dtype)
        complete = stat.st_size // self.record_size
        self.incomplete_tail_bytes = stat.st_size % self.record_size
        inode = int(getattr(stat, "st_ino", -1))
        if self.state.inode not in (-1, inode) or complete < self.state.records_read:
            self.state.records_read = 0
            self.state.resets += 1
        self.state.inode = inode
        start = self.state.records_read
        count = complete - start
        if max_records is not None:
            count = min(count, max(0, int(max_records)))
        if count <= 0:
            return np.zeros(0, dtype=self.dtype)
        with self.data_path.open("rb") as f:
            f.seek(start * self.record_size)
            raw = f.read(count * self.record_size)
        count = len(raw) // self.record_size
        records = np.frombuffer(raw[: count * self.record_size], dtype=self.dtype)
        self.state.records_read = start + count
        return records

    @property
    def backlog(self) -> int:
        return max(0, self.available_records() - self.state.records_read)


def list_tables(db_dir: os.PathLike) -> List[str]:
    """Return table names that have both ``.data`` and ``.header`` files."""

    path = Path(db_dir)
    if not path.is_dir():
        return []
    data = {p.stem for p in path.glob("*.data")}
    header = {p.stem for p in path.glob("*.header")}
    return sorted(data & header)
