# kafka-to-iceberg-ingestion-throughput-bench

[![CI](https://github.com/Keshetti-Nikhil/kafka-to-iceberg-ingestion-throughput-bench/actions/workflows/ci.yml/badge.svg)](https://github.com/Keshetti-Nikhil/kafka-to-iceberg-ingestion-throughput-bench/actions/workflows/ci.yml)
[![Go 1.26](https://img.shields.io/badge/go-1.26-00ADD8.svg)](https://go.dev/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A **Go** discrete-event simulation of a **Kafka → Iceberg** ingestion pipeline at
**4,000,000 events**. Writers consume events, batch them into data files, and commit each
file to a table catalog whose commits are **serialized** — Iceberg's optimistic-concurrency
model, where one commit lands at a time and a commit that has to wait conflicts and retries.
The simulation runs on a virtual clock, so results are exactly reproducible on any machine.
The binary emits `results/summary.json`; a small Python helper renders the charts.

> **Headline finding — batch size is everything, and parallel writers can't beat a
> serialized commit.** Committing one file per event drives throughput to **63 events/sec**
> and produces **4,000,000 tiny files**; batching 100,000 events per commit reaches
> **6,369,427 events/sec** with **40 files** — a **~100,000× throughput swing** from one
> knob. On the other axis, once the serialized catalog commit is the bottleneck, **adding
> writers stops helping**: throughput plateaus at ~1.25M events/sec from just **2 writers**,
> while p99 commit latency climbs from **8 ms to 509 ms (64×)** and the conflict rate sits at
> **~100%** all the way to 32 writers — past 16 writers throughput even regresses. The commit
> path, not CPU parallelism, is the ceiling.

## Batch-size sweep (4 writers)

| Batch | Throughput (events/s) | Files | p99 commit (ms) | Conflicts |
|---|---|---|---|---|
| 1 | 63 | 4,000,000 | 64.0 | 3,999,999 |
| 10 | 625 | 400,000 | 64.0 | 399,999 |
| 100 | 6,250 | 40,000 | 64.0 | 39,999 |
| 1,000 | 62,507 | 4,000 | 63.5 | 3,999 |
| 10,000 | 625,293 | 400 | 59.0 | 399 |
| **100,000** | **6,369,427** | **40** | 40.0 | 3 |

## Writer-count sweep (batch 20,000)

| Writers | Throughput (events/s) | p99 commit (ms) | Conflict rate |
|---|---|---|---|
| 1 | 1,111,111 | 8.0 | **0.0%** |
| 2 | 1,249,219 | 22.0 | 99.5% |
| 4 | 1,249,219 | 54.0 | 99.5% |
| 8 | 1,249,219 | 118.0 | 99.5% |
| 16 | 1,201,201 | 251.0 | 99.5% |
| 32 | 1,115,449 | 509.5 | 99.6% |

## Two levers, two lessons

- **Batch size governs the throughput/small-file trade-off.** Each commit costs a fixed ~8 ms
  of serialized catalog time, so per-event commits spend *all* their time committing — 63
  events/sec — and leave one file per event. Bigger batches amortize the commit cost, scaling
  throughput almost linearly until, around a 100k batch, per-event processing becomes the floor
  instead. The price of a big batch is end-to-end latency (events wait for the batch to fill)
  and is paid up to the point where files become too few to parallelize reads.
- **The serialized commit caps parallelism.** Because commits land one at a time, total commit
  time depends only on the *number* of commits, not the number of writers. Past the writer
  count that saturates the catalog (here, 2), extra writers add no throughput — they only queue
  behind the commit lock, driving p99 latency up 64× and the optimistic-concurrency conflict
  rate to ~100%. A single writer has **zero** conflicts; every writer you add past the
  bottleneck is wasted work plus retries.

## Architecture

```mermaid
flowchart LR
    K[event stream] --> W[W writer goroutines]
    W -->|batch of B| C[catalog commit - serialized]
    C -->|version CAS| C
    W --> M[measure: throughput / files / p99 / conflicts]
    M --> J[results/summary.json]
    J --> V[viz/render_charts.py] --> F[results/figures/*.png]
```

## Charts

| | |
|---|---|
| ![throughput vs batch](results/figures/chart_1.png) | ![files vs batch](results/figures/chart_2.png) |
| ![throughput vs writers](results/figures/chart_3.png) | ![p99 vs writers](results/figures/chart_4.png) |
| ![conflicts vs writers](results/figures/chart_5.png) | ![throughput vs files](results/figures/chart_6.png) |

## Tests

`go test` — **7 tests**: determinism, file count equals commit count, per-event commits
collapse throughput (>100× slower) and explode file count, a single writer never conflicts,
conflict rate rises with writers, **throughput plateaus while p99 worsens under the commit
bottleneck**, and the sweep shapes. `gofmt` and `go vet` clean.

## Quickstart

```bash
go test ./...                         # 7 tests
go run ./cmd/bench 4000000 results    # the 4M-event sweeps -> results/summary.json
python3 viz/render_charts.py results  # 6 charts (pip install -r viz/requirements.txt)
make bench-fast                       # 500k-event run
```

Deterministic virtual-clock simulation — no Kafka, no Iceberg, no cluster required; the
numbers are identical on every machine.

## Report

A deep write-up — the virtual-clock simulation, the commit-serialization model, the
batch/throughput/latency trade-off, and why writer parallelism hits the commit ceiling — is
at [`docs/research_report.pdf`](docs/research_report.pdf).

## License

MIT
