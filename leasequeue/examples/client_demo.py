import argparse
import json
import os
from pathlib import Path
from leasequeue.client import Client


def main():
    parser = argparse.ArgumentParser(description="Submit dirty records, wait for profiling, print persisted results")
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--token-file", type=Path, default=Path("work/jobs.sqlite.token"))
    args = parser.parse_args()
    token = os.environ.get("LEASEQUEUE_TOKEN") or args.token_file.read_text().strip()
    client = Client(args.url, token)
    payload = {"task": "profile_records", "records": [
        {"id": 1, "age": 24, "country": "IN"},
        {"id": 2, "age": None},
        {"id": 3, "age": "unknown", "country": "US"}]}
    client.submit("example-profile-v1", payload)
    job = client.wait("example-profile-v1")
    print(json.dumps(job, indent=2))
    if job["status"] != "done":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
