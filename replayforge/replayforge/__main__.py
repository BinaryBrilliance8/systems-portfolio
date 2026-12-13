import argparse
import json
from .core import PublicationUncertain, compile_snapshot


def main():
    parser = argparse.ArgumentParser(description="Compile dirty JSONL event logs into an atomic entity snapshot")
    parser.add_argument("input")
    parser.add_argument("--output", required=True)
    parser.add_argument("--chunk-records", type=int, default=1000)
    parser.add_argument("--run-bytes", type=int, default=8 * 1024 * 1024)
    parser.add_argument("--fan-in", type=int, default=16)
    parser.add_argument("--max-record-bytes", type=int, default=65536)
    parser.add_argument("--disk-budget-bytes", type=int, default=256 * 1024 * 1024)
    args = parser.parse_args()
    try:
        result = compile_snapshot(args.input, args.output, chunk_records=args.chunk_records,
             run_bytes=args.run_bytes, fan_in=args.fan_in, max_record_bytes=args.max_record_bytes,
             disk_budget_bytes=args.disk_budget_bytes)
    except PublicationUncertain as exc:
        parser.exit(2, f"ReplayForge publication outcome requires inspection: {exc}\n")
    except (ValueError, RuntimeError, OSError) as exc:
        parser.exit(1, f"ReplayForge failed: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
