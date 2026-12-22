"""Package the repository root for both wheels and Git submodules."""

from __future__ import annotations

from ionbus_build.files import package_options
from ionbus_build.version import get_version
from setuptools import setup

setup(
    script_name="setup.py",
    version=get_version(),
    **package_options("ionbus_fast_persist"),
)
