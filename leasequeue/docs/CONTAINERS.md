# Running LeaseQueue in Docker

Run commands from the directory containing this project's Dockerfile. The
`runtime` stage is the default. The `test` stage includes the verification harness
and regression tests. Both run as UID 10001. A build requires access to the
Python base image and, for LeaseQueue, Python packages. The base image uses a
version tag. Save its digest when comparing machines.

## Verify the test image

```sh
docker build --target test --tag leasequeue:test .
docker run --rm --init --network none --memory 768m --pids-limit 128 leasequeue:test
```

This runs `python verify.py` with default workloads. The isolated network namespace
retains loopback. The init process reaps children during intentional crash tests.
For a run with retained logs, use this second command sequence after the build.

```sh
(
  set -eu
  dest=$(mktemp -d)
  echo "Proof directory $dest"
  cid=$(docker create --init --network none --memory 768m --pids-limit 128 leasequeue:test)
  trap 'docker rm --force "$cid" >/dev/null' EXIT
  status=0
  docker start --attach "$cid" || status=$?
  docker cp "$cid:/app/results/local/." "$dest/"
  test "$status" = 0
  test "$(docker inspect -f '{{.State.ExitCode}}' "$cid")" = 0
  grep -Fx OK "$dest/tests.log"
)
```

Inspect `verification.json`, individual step logs and benchmark JSON together.
An unqualified `OK` line rejects skipped tests. A container benchmark measures
the Docker filesystem and configured cgroup limits. Keep these results separate
from measurements on the host.

## Check the HTTP service

The test image exercises real TCP, the two-server redirect regression and
process-group restart recovery. To run the separate 20,000-job experiment per
batch size, use the test image and allow enough time for SQLite durability
operations. The command prints a compact summary and removes its temporary
container on exit.

```sh
docker run --rm --init --network none --memory 768m --pids-limit 128 leasequeue:test python -m proof.tcp --jobs 20000 --clients 8 --workers 4 --batches 1,8,32
```

To start the runtime image through Compose, run the following in one terminal.
Keep the generated token in that shell and out of version control.

```sh
export LEASEQUEUE_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
docker compose up --build --detach --wait
python3 -m examples.client_demo
docker compose down
unset LEASEQUEUE_TOKEN
```

The named volume retains the database across restarts. The published port is
restricted to host loopback. CI uses an isolated temporary database and an
authenticated client inside the runtime container. It checks readiness,
submission, worker output and duplicate suppression before sending SIGTERM.

## CI scope

The [standalone workflow](../.github/workflows/ci.yml) runs shortened native
benchmarks on Linux and macOS with Python 3.11 and 3.14. The Ubuntu image job
builds both targets, exercises the runtime and runs full default verification
in the test image. Logs are retained for seven days. In the combined repository,
the top-level workflow selects projects through a matrix. Only a completed
workflow run establishes hosted CI status.
