"""Prove that a regression in the completion fence is visible to the test suite."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def run():
    with tempfile.TemporaryDirectory(prefix="generation-control-") as temp:
        copy = Path(temp).resolve()
        for name in ("leasequeue", "tests"):
            (copy / name).mkdir()
            for path in (ROOT / name).glob("*.py"):
                shutil.copyfile(path, copy / name / path.name)
        core = copy / "leasequeue/core.py"
        source = core.read_text()
        # Keep the placeholder and the epoch fence. Only the generation check changes.
        condition = "WHERE job_id=? AND epoch=? AND generation=?"
        start, end = source.index("    def complete("), source.index("    def fail(")
        complete = source[start:end]
        if complete.count(condition) != 1:
            raise RuntimeError("review the current completion query before mutating")
        mutant = source[:start] + complete.replace(condition, "WHERE job_id=? AND epoch=? AND ? IS NOT NULL") + source[end:]
        command = ["-m", "unittest", "discover", "-s", "tests", "-p", "test_core.py",
                   "-k", "test_expired_lease_fences_old_generation", "-v"]
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        for key in ("PYTHONPATH", "LEASEQUEUE_FAULT"):
            env.pop(key, None)

        def test(code):
            core.write_text(code)
            return subprocess.run([sys.executable, *command], cwd=copy, env=env,
                                  text=True, capture_output=True, timeout=20)

        bad = test(mutant)
        good = test(source)
        if not (bad.returncode == 1 and "AssertionError: True is not false" in bad.stderr
                and "queue.complete(old" in bad.stderr and good.returncode == 0
                and "Ran 1 test" in good.stderr):
            raise RuntimeError(f"unexpected control outcome\n{bad.stderr}\n{good.stderr}")
        return {"status": "passed", "mutation": "ignore completion generation, retain epoch",
                "arguments": command, "mutated_exit": bad.returncode, "restored_exit": good.returncode,
                "failure_trace": bad.stderr.replace(str(copy), "<isolated-copy>"),
                "restored_trace": good.stderr.replace(str(copy), "<isolated-copy>"),
                "mutated_core_sha256": hashlib.sha256(mutant.encode()).hexdigest(),
                "restored_core_sha256": hashlib.sha256(source.encode()).hexdigest()}


if __name__ == "__main__":
    output = Path("results/local/fencing-negative.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    result = run()
    output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
