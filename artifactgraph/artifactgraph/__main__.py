import argparse
import json
import os
from pathlib import Path
import sys
import tempfile

from .engine import PipelineError, _decode, _portable, _tasks, run_pipeline


def _write_report(path, encoded):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".report-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(encoded + "\n")
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def _check_report(args):
    if args.report.is_symlink():
        raise PipelineError("symlink report path is unsupported")
    report = _portable(args.report.resolve())
    if any(report.is_relative_to(_portable(root.resolve())) for root in (args.cache, args.output)):
        raise PipelineError("execution report must be outside the output and cache roots")
    if args.manifest.stat().st_size > 1024 * 1024:
        raise PipelineError("manifest exceeds 1 MiB")
    tasks, _, _ = _tasks(_decode(args.manifest.read_bytes()))
    if report == _portable(args.manifest.resolve()) or any(
            report == _portable((args.workspace / source).resolve())
            for task in tasks.values() for source in task.inputs):
        raise PipelineError("execution report collides with a manifest or source file")


def main():
    parser = argparse.ArgumentParser(description="Execute a bounded, content-addressed file pipeline")
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--workspace", type=Path, default=Path("."))
    parser.add_argument("--output", type=Path, default=Path("work/output"))
    parser.add_argument("--cache", type=Path, default=Path("work/cache"))
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--no-cache", action="store_true")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    try:
        if args.report:
            _check_report(args)
        report = run_pipeline(args.manifest, workspace=args.workspace, output=args.output,
                              cache=args.cache, workers=args.workers, no_cache=args.no_cache)
        encoded = json.dumps(report, indent=2, sort_keys=True)
        if args.report:
            _write_report(args.report, encoded)
    except (PipelineError, OSError) as exc:
        print(json.dumps({"status": "failed", "error": str(exc)}), file=sys.stderr)
        return 1
    print(encoded)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
