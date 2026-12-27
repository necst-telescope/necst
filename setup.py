from pathlib import Path
from typing import List

from setuptools import find_packages, setup

package_name = "necst"


def get_executor_entrypoints() -> List[str]:
    """Get entrypoint expression for every executor-definition files found.

    This function should never be executed in ``setuptools.setup``, as the function may
    be executed in different directory, causing incorrect ``__file__``.

    """
    root = Path(__file__).parent / package_name / "executors"
    exec_files = root.glob("**/*.py")

    def _parse(path: Path) -> str:
        cmd = path.stem
        path_with_no_extension = path.with_suffix("")
        dot_separated_path = str(path_with_no_extension).replace("/", ".")
        return f"{cmd}={package_name}.executors.{dot_separated_path}:main"

    paths_in_pkg = [f.relative_to(root) for f in exec_files]
    return [_parse(p) for p in paths_in_pkg]


executor_entrypoints = get_executor_entrypoints()


def get_web_static_files() -> List[str]:
    """List bundled web GUI assets (Web Awesome, NECST theme) for package_data."""
    root = Path(__file__).parent / package_name / "web"
    return [
        str(p.relative_to(root)) for p in (root / "static").rglob("*") if p.is_file()
    ]


setup(
    name=package_name,
    version="4.0.20",
    packages=find_packages(),
    package_data={f"{package_name}.web": get_web_static_files()},
    data_files=[
        ("share/ament_index/resource_index/packages", ["resource/" + package_name]),
        ("share/" + package_name, ["package.xml"]),
    ],
    install_requires=["setuptools"],
    extras_require={
        "progress": ["panel>=1.8,<2"],
        "ui-demo": ["panel>=1.8,<2", "nicegui>=3,<4"],
    },
    zip_safe=True,
    maintainer="Kaoru Nishikawa",
    maintainer_email="k.nishikawa@a.phys.nagoya-u.ac.jp",
    description="NEw Control System for Telescope",
    license="MIT",
    tests_require=["pytest"],
    entry_points={
        "console_scripts": executor_entrypoints
        + [
            "necst=necst.cli:main",
            "necst-console=necst.web.console_entry:main",
            "necst-console-log=necst.web.console_log_cli:main",
            "necst-spectral-resolve=necst.rx.spectral_recording_setup:main_resolve",
            "necst-spectral-validate=necst.rx.spectral_recording_setup:main_validate",
            "necst-lo-profile=necst.rx.spectral_recording_sg:main_lo_profile",
            "necst-antenna-az-unwrap-state=necst.ctrl.antenna.az_unwrap:main",
        ],
    },
)
