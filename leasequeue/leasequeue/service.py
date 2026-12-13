"""One-process ASGI launcher with one durable owner and spawned job workers."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
import math
import json
import os
from pathlib import Path
import re
import secrets
import socket
import stat
import tempfile


def publish_ready(path: Path, metadata: dict) -> tuple[int, int]:
    """Publish one complete start record without replacing existing user files."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(metadata, stream)
            stream.flush()
            info = os.fstat(stream.fileno())
            os.link(temporary, path)
            return info.st_dev, info.st_ino
        finally:
            temporary.unlink(missing_ok=True)


def token_for(database: Path) -> tuple[str, str]:
    supplied = os.environ.get("LEASEQUEUE_TOKEN")
    location = "LEASEQUEUE_TOKEN environment variable"
    if supplied is None:
        path = Path(str(database) + ".token")
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            pass
        else:
            with os.fdopen(fd, "w") as stream:
                stream.write(secrets.token_urlsafe(32) + "\n")
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(fd, "r") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
                raise ValueError("token file must be a regular file accessible only by its owner (chmod 600)")
            supplied = stream.read(257).strip()
        location = str(path)
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", supplied):
        raise ValueError("token must contain 32..256 URL-safe ASCII characters")
    return supplied, location


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("work/jobs.sqlite"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--workers", type=int, default=2, help="job workers, NOT ASGI processes")
    parser.add_argument("--max-pending", type=int, default=10000)
    parser.add_argument("--max-total-jobs", type=int, default=100000)
    parser.add_argument("--max-attempts", type=int, default=3)
    parser.add_argument("--mailbox-size", type=int, default=128)
    parser.add_argument("--job-timeout", type=float, default=10)
    parser.add_argument("--lease-seconds", type=float, default=30)
    parser.add_argument("--drain-seconds", type=float, default=5,
                        help="grace for accepted work after HTTP shutdown (0..300)")
    parser.add_argument("--ready-file", type=Path, help="write port/PID metadata for automated clients")
    args = parser.parse_args(argv)
    if not 0 <= args.port <= 65535:
        parser.error("port must be 0..65535")
    if not math.isfinite(args.drain_seconds) or not 0 <= args.drain_seconds <= 300:
        parser.error("drain-seconds must be in 0..300")
    from .engine import Broker
    from .api import create_app
    import uvicorn
    database = args.db.resolve()
    token, token_location = token_for(database)
    broker = Broker(database, workers=args.workers, max_pending=args.max_pending,
                    max_total_jobs=args.max_total_jobs, max_attempts=args.max_attempts,
                    mailbox_size=args.mailbox_size, job_timeout=args.job_timeout,
                    lease_seconds=args.lease_seconds)
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    owned_record = None

    def withdraw_ready():
        if owned_record and args.ready_file:
            try:
                record = args.ready_file.lstat()
                if (record.st_dev, record.st_ino) == owned_record:
                    args.ready_file.unlink()
            except FileNotFoundError:
                pass

    @asynccontextmanager
    async def lifespan(app):
        try:
            yield
        finally:
            # Uvicorn can re-raise SIGTERM after its ASGI lifespan completes.
            # A finally block outside Server.run alone can therefore be too late.
            try:
                withdraw_ready()
            finally:
                print(json.dumps({"event": "drain_started", "seconds": args.drain_seconds}), flush=True)
                await asyncio.to_thread(broker.close, grace=args.drain_seconds)
                print(json.dumps({"event": "drain_finished"}), flush=True)

    try:
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((args.host, args.port))
        listener.listen(128)
        broker.start()
        address = listener.getsockname()
        if args.ready_file:
            owned_record = publish_ready(args.ready_file, {"host": args.host, "port": address[1],
                "pid": os.getpid(), "worker_pids": list(broker.worker_pids)})
        print(json.dumps({"event": "service_starting", "url": f"http://{args.host}:{address[1]}",
                          "token_source": token_location, "workers": args.workers}), flush=True)
        config = uvicorn.Config(create_app(broker, token, lifespan=lifespan), lifespan="on",
                                workers=1, loop="asyncio", http="h11",
                                ws="none", access_log=False, server_header=False, proxy_headers=False,
                                limit_concurrency=128, backlog=128, timeout_keep_alive=5,
                                timeout_graceful_shutdown=10, h11_max_incomplete_event_size=16384)
        uvicorn.Server(config).run(sockets=[listener])
    finally:
        broker.close(grace=args.drain_seconds)
        listener.close()
        withdraw_ready()


if __name__ == "__main__":
    main()
