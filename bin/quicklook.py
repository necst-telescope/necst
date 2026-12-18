#!/usr/bin/env python3
"""``necst quicklook {producer,mirror,viewer,demo}`` (spectral quicklook)."""

import sys
from pathlib import Path

try:
    from necst.quicklook.cli import main
except ImportError:
    # Analysis PCs without ROS: import the stdlib/NumPy-only subpackage directly.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "necst"))
    from quicklook.cli import main  # type: ignore[no-redef]

if __name__ == "__main__":
    raise SystemExit(main())
