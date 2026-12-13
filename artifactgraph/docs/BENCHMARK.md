# Measuring incremental work across four JSONL partitions

The [raw run](../results/experiments/larger.json) uses seed 42, four partitions
of 10,000 records each, seven actions, two worker threads and five repetitions.
The measurements below came from CPython 3.14.3 on an Apple M5 Pro with 24 GB
of memory running macOS 26.4. Actions normalize each file, merge records and
publish a digest and report.

| Mode | Median ms | Executed | Reused |
|---|---:|---:|---:|
| Uncached | 227.177 | 7 | 0 |
| First cache fill | 232.535 | 7 | 0 |
| Warm cache | 12.382 | 0 | 7 |
| One partition changed | 149.917 | 4 | 3 |
| Changed input, uncached | 226.620 | 7 | 0 |

The changed-input comparison is the useful one for an incremental pipeline.
Changing partition zero forced its normalizer, merge, digest and report to run.
The other three normalization results were verified and reused. All output
hashes had to match an uncached rebuild of the changed fixture. Each mode
checked the merged records against the fixture generator.

Each repetition used fresh directories. Initial cold and uncached runs
alternated order. Each timed interval includes dependency validation, input
captures, hashing, transformations and publication. Fixture creation and oracle
checks are outside the measured interval. A cache hit still reads, checks and
copies bytes. First publication costs extra I/O. Operating system caches were
left intact. This small local pipeline says little about remote builds or
unrelated tools.

From the ArtifactGraph directory, run

```sh
python3 -m proof.benchmark --rows 10000 --repeats 5 --workers 2 --output results/local/larger.json
```

For the smaller default example, use `python3 verify.py`. The engine and
its seven-action benchmark are unchanged. The verification wrapper now
invalidates stale success reports and excludes unrelated virtual environments
from source hashes.
