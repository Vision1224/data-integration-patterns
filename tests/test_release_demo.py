"""The release demonstration is a test, not a script that merely prints.

``examples/release_demo.py`` kills a real process with ``SIGKILL`` and then asserts what
recovery produced, so running it here is the strongest single regression check in the
suite. It is kept to one test to keep the suite fast; the assertions live in the demo and
in the focused tests for each mechanism.
"""

from __future__ import annotations

import importlib.util
import json

from conftest import ROOT


def load_demo():
    path = ROOT / "examples" / "release_demo.py"
    spec = importlib.util.spec_from_file_location("release_demo", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_release_demonstration_passes_end_to_end(tmp_path, capsys) -> None:
    demo = load_demo()
    workdir = tmp_path / "release"

    exit_code = demo.main(["--workdir", str(workdir), "--batch-size", "20"])
    output = capsys.readouterr().out

    assert exit_code == 0, output
    assert "DEMONSTRATION PASSED" in output
    assert "[FAIL]" not in output

    evidence = json.loads((workdir / "evidence.json").read_text(encoding="utf-8"))
    assert evidence["ok"] is True
    assert evidence["format"] == "dip-release-demo/1"
    assert evidence["seed"] == 42
    stages = {stage["name"]: stage for stage in evidence["stages"]}
    assert list(stages) == [
        "feed v1",
        "SIGKILL mid-batch",
        "recovery run",
        "repeated execution",
        "verification and reconciliation",
        "snapshot",
        "feed v2",
        "restore",
        "restart from the restore",
    ]
    assert stages["SIGKILL mid-batch"]["facts"]["exit_code"] in (-9, 137)
    assert all(
        check["ok"] for stage in evidence["stages"] for check in stage["checks"]
    ), evidence["failures"]
