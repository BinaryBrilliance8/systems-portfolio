# Million-event replay with an independent SQLite check

## Reproduce

From this directory use Python 3.11+ on macOS or Linux with at least 650 MB
available on the system temporary volume. Run these commands sequentially.

```sh
python3 -m proof.stress --rows 1000000 --run-mib 8 --output results/local/stress100x.json
python3 -m proof.stress --rows 1000000 --run-mib 8 --hot-percent 90 --output results/local/stress-hot.json
python3 -m proof.negative
```

## Observations

Each column represents one run on 13 December 2026 under arm64 macOS 26.4,
CPython 3.14.3 and SQLite 3.50.4 with 18 logical CPUs reported. The fixture
contains 1,000,000 descending upserts across 10,000 entities. The uniform
stream gives every key 100 updates. The skewed stream gives one key 900,000
updates, distributing the rest over 9,999 keys. Some hot versions tie and
require an event-ID comparison. Each payload includes a 64-byte tag.

| Measurement | [Uniform](../results/experiments/stress100x.json) | [90% hot key](../results/experiments/stress-hot.json) |
|---|---:|---:|
| Input bytes | 174,788,890 | 178,666,670 |
| Initial runs | 16 | 16 |
| Largest encoded initial run, bytes | 8,388,604 | 8,388,585 |
| Compilation wall time | 9.713 s | 10.261 s |
| Compiler high-water RSS | 55.91 MiB | 57.73 MiB |
| Peak live spill | 177.83 MiB | 185.23 MiB |
| Cumulative spill writes | 241.83 MiB | 249.23 MiB |
| Oracle wall time | 2.734 s | 2.711 s |
| Generation through verification | 14.223 s | 14.832 s |
| Rows processed by SQLite | 1,000,000 | 1,000,000 |
| Published rows | 10,000 | 10,000 |
| Snapshot hash matched SQLite | Yes | Yes |

The inputs differ in size and version distribution. A single observation
per workload cannot establish a speedup, causal skew penalty or latency
distribution. Filesystem caches were left intact. Source hashes and machine
metadata are included in the linked reports.

## Measuring the right resource

The parent streams the fixture to disk, then runs a fresh compiler process.
The child measures wall time around the complete compilation call, including
reads, normalization, sorting, merge passes, reduction, hashing, publication
and scratch cleanup. Peak RSS is the child's resource high-water mark and
includes the interpreter. Fixture generation and SQLite execute in the parent
outside this measurement. Overall wall time includes fixture generation,
subprocess startup, compilation, rereads and independent checks through the
last hash comparison.

The 8 MiB limit covers normalized encoded records including line endings per
initial run. The compiler enforces a second limit of 100,000 records and checks
the actual length of each closed initial file. Both fixtures nearly filled the
byte budget. Intermediate merges can produce larger files because they stream
up to eight inputs. Process memory also includes decoded objects, sort keys,
the interpreter, buffers and the merge heap. Enforcing a process RSS ceiling
would require separate OS or container controls.

Spill counters count logical bytes written to initial runs and intermediate
merge runs. Peak live bytes include the overlap while merged output and its
inputs coexist. Cumulative writes count a record again each time it is copied
into a new run. Neither figure measures physical device I/O, allocated blocks,
source files, SQLite, published files or the filesystem cache. The separate
generated-file budget of 512 MiB also covers snapshot and quarantine bytes.
A four-record regression checks the exact spill high-water mark across two
merge levels, including non-ASCII input and a quarantined line.

## Why a second oracle matters

SQLite independently rereads the generated source and maintains one winner per
entity using SQL upserts, comparing version and event ID. It streams the winners
in entity order and hashes canonical JSONL bytes. The parent compares the digest
against both the published snapshot file and its manifest, checks row counts,
the hot-key share, input digest and empty quarantine. A separate arithmetic
oracle verifies the uniform fixture. These checks cover upserts with unique
identities. Conflicts, deletes and malformed lines are covered by separate
tests and the paired benchmark.

The [negative control](../results/experiments/winner-negative.json) demonstrates
a wrong snapshot whose file digest still matches its own manifest. The SQLite
oracle catches that regression. See the [failure analysis](POSTMORTEM.md).

## Separate paired benchmark

```sh
python3 verify.py --rows 100000 --repeats 3
```

This command runs the correctness suite and generates a smaller out-of-order
fixture with duplicates, conflicts and deletes. It alternates a single large run
and 256-record runs over three pairs in fresh subprocesses, checking each digest
against an independent dictionary reducer. Raw trials and source hashes go to
`results/local/benchmark.json`. Keep these comparisons separate from the two
million-event workloads above.
