#!/usr/bin/env python3
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time


def main():
    parser=argparse.ArgumentParser(description="Run correctness, publication crash tests and paired real measurements")
    parser.add_argument("--rows",type=int,default=100000)
    parser.add_argument("--repeats",type=int,default=3)
    parser.add_argument("--output",type=Path,default=Path("results/local"))
    args=parser.parse_args()
    root=Path(__file__).resolve().parent
    output=args.output.resolve(); output.mkdir(parents=True,exist_ok=True)
    env=dict(os.environ); env.pop("REPLAYFORGE_FAULT",None); env["PYTHONDONTWRITEBYTECODE"]="1"
    commands=[("tests",["-m","unittest","discover","-s","tests","-v"]),
              ("benchmark",["-m","proof.benchmark","--rows",str(args.rows),"--repeats",str(args.repeats),"--output",str(output/"benchmark.json")])]
    steps=[]
    sources = [root / "verify.py"]
    for directory in ("replayforge", "proof", "tests"):
        sources.extend(sorted((root / directory).rglob("*.py")))
    report={"status":"running","steps":steps,"source_sha256":{str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sources}}
    (output/"verification.json").write_text(json.dumps(report,indent=2)+"\n")
    for name,command in commands:
        start=time.perf_counter()
        try:
            run=subprocess.run([sys.executable,*command],cwd=root,env=env,capture_output=True,text=True,timeout=300)
        except subprocess.TimeoutExpired:
            run=subprocess.CompletedProcess(command,124,"",f"{name} exceeded its 300-second deadline\n")
        (output/f"{name}.log").write_text(run.stdout+run.stderr)
        steps.append({"name":name,"returncode":run.returncode,"seconds":time.perf_counter()-start})
        if run.returncode:
            report["status"]="failed"
            (output/"verification.json").write_text(json.dumps(report,indent=2)+"\n")
            print(run.stdout+run.stderr,file=sys.stderr)
            raise SystemExit(run.returncode)
        print(f"{name}: passed")
    report["status"]="passed"
    (output/"verification.json").write_text(json.dumps(report,indent=2)+"\n")
    print(f"Evidence: {output}")


if __name__=="__main__":
    main()
