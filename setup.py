"""Package the repository root for both wheels and Git submodules."""

from __future__ import annotations

from ionbus_build.version import get_version
from setuptools import setup

setup(
    script_name="setup.py",
    version=get_version(),
    include_package_data=False,
    packages=["ionbus_fast_persist"],
    package_dir={"ionbus_fast_persist": "."},
    package_data={"ionbus_fast_persist": ["*.md", "images/*.png"]},
)
