"""Bounded, per-application Prometheus histograms for successful HTTP admissions."""
from bisect import bisect_left
from time import perf_counter_ns


class AckLatency:
    # Integer thresholds avoid ambiguity at exact bucket boundaries.
    limits = tuple(us * 1000 for us in (
        250, 500, 1000, 2000, 3000, 4000, 5000, 7500, 10000, 15000,
        20000, 30000, 50000, 100000, 250000, 500000, 1000000, 2500000, 5000000,
    ))
    name = "leasequeue_admission_seconds"

    def __init__(self):
        self.counts = {kind: [0] * (len(self.limits) + 1) for kind in ("single", "batch")}
        self.totals = {kind: 0 for kind in self.counts}

    def observe(self, kind: str, elapsed_ns: int) -> None:
        # Only accessed by the single ASGI event loop. No await inside an update or read.
        if elapsed_ns < 0:
            raise ValueError("elapsed time cannot be negative")
        self.counts[kind][bisect_left(self.limits, elapsed_ns)] += 1
        self.totals[kind] += elapsed_ns

    def render(self) -> list[str]:
        lines = [f"# HELP {self.name} HTTP entry to successful admission response start in seconds.",
                 f"# TYPE {self.name} histogram"]
        for kind, counts in self.counts.items():
            running = 0
            labels = f'kind="{kind}"'
            for index, count in enumerate(counts):
                running += count
                upper = "+Inf" if index == len(self.limits) else f"{self.limits[index] / 1e9:g}"
                lines.append(f'{self.name}_bucket{{{labels},le="{upper}"}} {running}')
            lines.append(f"{self.name}_sum{{{labels}}} {self.totals[kind] / 1e9:.9f}")
            lines.append(f"{self.name}_count{{{labels}}} {running}")
        return lines


class MeasureAdmission:
    routes = {"/v1/jobs": "single", "/v1/batches": "batch"}

    def __init__(self, app, histogram: AckLatency):
        self.app, self.histogram = app, histogram

    async def __call__(self, scope, receive, send):
        if (scope["type"] != "http" or scope["method"] != "POST"
                or scope["path"] not in self.routes):
            return await self.app(scope, receive, send)
        kind = self.routes[scope["path"]]
        started = perf_counter_ns()

        async def observe_start(message):
            if message["type"] == "http.response.start" and message["status"] in (200, 202):
                self.histogram.observe(kind, perf_counter_ns() - started)
            await send(message)

        return await self.app(scope, receive, observe_start)
