"""Reproduce a wrong-winner regression without changing the checked-out code."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from proof.stress import PROJECT, save


def run() -> dict:
    with tempfile.TemporaryDirectory(prefix="replayforge-negative-") as tmp:
        root = Path(tmp).resolve()
        for name in ("proof", "replayforge"):
            (root / name).mkdir()
            for source in (PROJECT / name).glob("*.py"):
                shutil.copyfile(source, root / name / source.name)
        core = root / "replayforge/core.py"
        original = core.read_text(encoding="utf-8")
        rule = "                        latest = event\n"
        if original.count(rule) != 1:
            raise RuntimeError("winner assignment changed, review the negative control")
        broken = original.replace(rule, "                        latest = latest or event\n")
        arguments = ["-m", "proof.stress", "--rows", "2048", "--entities", "16",
                     "--run-mib", "1", "--hot-percent", "90", "--output", "experiment.json"]
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        env.pop("PYTHONPATH", None)

        def invoke(source: str):
            core.write_text(source, encoding="utf-8")
            return subprocess.run([sys.executable, *arguments], cwd=root, env=env,
                                  capture_output=True, text=True, timeout=60)

        bad = invoke(broken)
        if bad.returncode == 0 or "RuntimeError: snapshot disagreement:" not in bad.stderr:
            raise RuntimeError(f"mutation did not expose wrong winners\n{bad.stderr}")
        good = invoke(original)
        if good.returncode != 0:
            raise RuntimeError(good.stderr)
        result = json.loads(good.stdout)
        if result["status"] != "passed" or result["expected_snapshot_sha256"] not in bad.stderr:
            raise RuntimeError("oracle result drifted between mutated and restored trials")
        return {"status": "passed", "mutation": "keep first valid identity per entity",
                "arguments": arguments, "failure_trace": bad.stderr.replace(str(root), "<isolated-copy>"),
                "mutated_exit": bad.returncode, "restored_exit": good.returncode,
                "mutated_core_sha256": hashlib.sha256(broken.encode()).hexdigest(),
                "restored_core_sha256": hashlib.sha256(original.encode()).hexdigest(),
                "verified_snapshot_sha256": result["observed_snapshot_sha256"]}


if __name__ == "__main__":
    report = run()
    save(Path("results/local/winner-negative.json"), report)
    print(json.dumps(report, indent=2))
