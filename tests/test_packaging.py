"""Packaging metadata is part of the release contract.

These checks are static on purpose: they run without a build backend, a network or a
second interpreter. CI additionally builds a wheel, installs it into a clean virtual
environment and runs ``dip selftest`` from the wheel; that catches what static checks
cannot. What is asserted here is what must never drift - the version, the entry point,
the "no third-party runtime dependency" claim, and that every module imports.
"""

from __future__ import annotations

import importlib
import tomllib
from pathlib import Path

from conftest import ROOT
from dip import __version__

PYPROJECT = ROOT / "pyproject.toml"
SRC = ROOT / "src" / "dip"


def metadata() -> dict:
    return tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))


def test_the_declared_version_matches_the_package() -> None:
    project = metadata()["project"]
    assert project["version"] == __version__


def test_the_supported_python_range_matches_the_code() -> None:
    project = metadata()["project"]
    assert project["requires-python"] == ">=3.11"
    assert (SRC / ".." / ".." / "README.md").exists()


def test_there_are_no_third_party_runtime_dependencies() -> None:
    assert metadata()["project"]["dependencies"] == []


def test_the_console_script_points_at_the_cli() -> None:
    scripts = metadata()["project"]["scripts"]
    assert scripts == {"dip": "dip.cli:main"}
    assert callable(importlib.import_module("dip.cli").main)


def test_the_package_layout_is_declared_for_src_layouts() -> None:
    find = metadata()["tool"]["setuptools"]["packages"]["find"]
    assert find["where"] == ["src"]


def test_every_module_imports() -> None:
    names = sorted(path.stem for path in SRC.glob("*.py") if path.stem != "__main__")
    for name in names:
        module = importlib.import_module(f"dip.{name}")
        assert module.__doc__, f"dip.{name} has no module docstring"


def test_the_module_list_is_the_documented_one() -> None:
    modules = {path.stem for path in SRC.glob("*.py")}
    assert {
        "backup",
        "checkpoint",
        "chaos",
        "cli",
        "db",
        "entities",
        "extract",
        "load",
        "models",
        "pipeline",
        "quarantine",
        "reconcile",
        "repair",
        "runlog",
        "schema",
        "selftest",
        "synth",
        "timeutil",
        "transform",
        "validate",
        "verify",
    } <= modules


def test_the_readme_documents_every_command() -> None:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    for command in ("generate", "run", "verify", "reconcile", "backup", "restore", "selftest"):
        assert f"dip {command}" in readme or f"python -m dip {command}" in readme, command
    assert Path(ROOT / "docs" / "release.md").exists()
