"""`--version`, which the trevrpc CLI runs to check an installed plugin against the version a
project pins."""

from __future__ import annotations

import importlib.metadata
import re
import subprocess
import sys
import tomllib
from pathlib import Path


def test_version_prints_the_package_version_without_reading_stdin() -> None:
    # Stdin stays open and empty until the plugin exits: reading it would block until the wait
    # times out.
    with subprocess.Popen(
        [sys.executable, "-c", "from protoc_gen_trevrpc_py import main; main()", "--version"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as plugin:
        assert plugin.wait(timeout=30) == 0
        assert plugin.stdout is not None
        output = plugin.stdout.read().decode()

    assert re.fullmatch(r"protoc-gen-trevrpc-\S+ \S+\n", output)
    version = importlib.metadata.version("protoc-gen-trevrpc-py")
    assert output == f"protoc-gen-trevrpc-py {version}\n"
    pyproject = tomllib.loads((Path(__file__).parent.parent / "pyproject.toml").read_text())
    assert version == pyproject["project"]["version"]
