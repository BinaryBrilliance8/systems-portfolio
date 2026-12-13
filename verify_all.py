"""Verify the three independent projects sequentially, then run the combined demo."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parent
QUICK = {
    "leasequeue": ["--jobs", "64", "--repeats", "1", "--stress-jobs", "1000",
                   "--service-jobs", "20", "--service-repeats", "1"],
    "replayforge": ["--rows", "1000", "--repeats", "1"],
    "artifactgraph": ["--rows", "100", "--repeats", "1"],
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tcp", action="store_true", help="Also run the live HTTP tests and service load")
    parser.add_argument("--quick", action="store_true", help="Use smaller workloads and omit million-event stress")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Verification requires Python assertions. Remove -O and PYTHONOPTIMIZE.")
    if sys.version_info < (3, 11):
        parser.error("Python 3.11+ required")
    environment = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", PYTHONHASHSEED="0")
    for key in ("LEASEQUEUE_FAULT", "ARTIFACTGRAPH_FAULT", "REPLAYFORGE_FAULT"):
        environment.pop(key, None)
    passed = skipped = 0
    for name, small in QUICK.items():
        command = [sys.executable, "verify.py"]
        if args.quick:
            command.extend(small)
        if name == "leasequeue" and not args.tcp:
            command.append("--offline")
        print(f"\n--- {name} ---", flush=True)
        repo = ROOT / name
        subprocess.run(command, cwd=repo, check=True, env=environment)
        proof = repo / "results/local"
        if json.loads((proof / "verification.json").read_bytes())["status"] != "passed":
            raise SystemExit(f"{name} did not report a pass")
        tests = (proof / "tests.log").read_text(encoding="utf-8")
        count = re.search(r"Ran (\d+) tests?", tests)
        summary = re.search(r"^OK(?: \(skipped=(\d+)\))?$", tests, flags=re.MULTILINE)
        if not count or not summary:
            raise SystemExit(f"Could not verify test counts for {name}")
        omitted = int(summary.group(1) or 0)
        passed += int(count.group(1)) - omitted
        skipped += omitted
        if name == "replayforge" and not args.quick:
            subprocess.run([sys.executable, "-m", "proof.stress"], cwd=repo, env=environment, check=True)
    print("\n--- Integrated workflow ---", flush=True)
    subprocess.run([sys.executable, "-S", "showcase.py"], cwd=ROOT, env=environment, check=True)
    print(f"PASS  {passed} tests passed, {skipped} skipped. See each project's results/local directory.")


if __name__ == "__main__":
    main()
