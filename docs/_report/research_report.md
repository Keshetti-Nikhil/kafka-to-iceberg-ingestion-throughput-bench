---
title: "The Commit Is the Ceiling: A 4M-Event Kafka to Iceberg Ingestion Bench"
subtitle: "Why batch size makes a 100,000x difference and parallel writers do not"
author: "Nikhil Keshetti"
date: "2025-07-02"
---

# 1. The premise

Streaming events from Kafka into an Iceberg table is one of the most common modern
data-engineering pipelines, and two knobs dominate its behaviour: how many events you batch
into each data file, and how many writers you run in parallel. Both are easy to get wrong,
and the failure modes — a flood of tiny files, or throughput that refuses to scale with
writers — are widely felt and rarely measured cleanly. This Go benchmark measures them on a
4,000,000-event ingest using a deterministic discrete-event simulation, so the numbers are
exactly reproducible rather than a function of the host machine's cores and disk.

# 2. The model

The simulation advances a virtual clock. Each writer consumes events at a fixed per-event
cost (500 ns: deserialize, validate, dedup), accumulates them into a batch, and commits the
batch as a data file. The commit goes through a single **catalog** that can process only one
commit at a time — Iceberg's table metadata is updated by an atomic compare-and-swap on the
current snapshot, so concurrent commits are serialized and the losers retry. A commit costs a
fixed 8 ms of catalog time; a commit that arrives while the catalog is busy is a **conflict**
that pays an additional 8 ms retry. The whole system is simulated with a priority queue over
writer commit times and a single catalog-availability clock, which makes every reported number
deterministic. `pipeline_test.go` pins the determinism, the file-count arithmetic, and the
qualitative findings.

# 3. Batch size is everything

| Batch | Throughput (events/s) | Files | p99 commit (ms) |
|---|---|---|---|
| 1 | 63 | 4,000,000 | 64.0 |
| 100 | 6,250 | 40,000 | 64.0 |
| 1,000 | 62,507 | 4,000 | 63.5 |
| 10,000 | 625,293 | 400 | 59.0 |
| 100,000 | 6,369,427 | 40 | 40.0 |

Because each commit costs a fixed slice of serialized catalog time, committing one file per
event spends essentially all of its time in the catalog: 63 events per second, and four
million one-row files. Every 10× increase in batch size amortizes the commit cost over 10×
more events and buys very nearly 10× the throughput — a clean linear regime — until, around a
100,000-event batch, the per-event processing cost finally overtakes the commit cost and
becomes the new floor. The span from batch 1 to batch 100,000 is a **~100,000×** difference in
throughput and a **100,000×** difference in file count, from a single configuration value.

![Throughput vs batch](../../results/figures/chart_1.png){width=49%}
![Files vs batch](../../results/figures/chart_2.png){width=49%}

The file count is the other half of the story. The four-million-file extreme is the
small-file problem in its purest form: each file carries its own footer and metadata, and a
downstream query must open and plan over all of them. Batching is the cure, and the only cost
is latency — events wait for the batch to fill — which is why the right batch size is a
business decision about how stale the table may be, not purely a throughput optimization.

# 4. Parallel writers hit the commit ceiling

| Writers | Throughput (events/s) | p99 commit (ms) | Conflict rate |
|---|---|---|---|
| 1 | 1,111,111 | 8.0 | 0.0% |
| 2 | 1,249,219 | 22.0 | 99.5% |
| 4 | 1,249,219 | 54.0 | 99.5% |
| 8 | 1,249,219 | 118.0 | 99.5% |
| 16 | 1,201,201 | 251.0 | 99.5% |
| 32 | 1,115,449 | 509.5 | 99.6% |

The second sweep fixes the batch at 20,000 and varies the writer count, and it is the more
counterintuitive result. Throughput rises from one writer to two and then **flatlines** —
because the total commit time depends only on the number of commits, which the batch size
fixes, not on how many writers produce them. Two writers already saturate the serialized
catalog; a third, fourth, and eighth add no throughput at all. What they add is contention:
p99 commit latency climbs from 8 ms at one writer to **509 ms at thirty-two**, a 64×
degradation, and the optimistic-concurrency conflict rate jumps from zero (a lone writer never
races itself) to **~100%** (almost every commit now waits behind another and retries). Beyond
sixteen writers throughput actually *regresses*, because the retry cost of conflicts outweighs
the vanishing parallel benefit.

![Throughput vs writers](../../results/figures/chart_3.png){width=49%}
![p99 latency vs writers](../../results/figures/chart_4.png){width=49%}

# 5. Why the conflict rate snaps to 100%

The jump from 0% conflicts at one writer to 99.5% at two is not a modelling artifact; it is the
nature of a serialized commit under steady load. With a single writer, the writer is blocked
during its own commit and only requests the next one afterward, so the catalog is never busy
when it arrives — zero conflicts by construction. Add a second writer and the two now produce
commits faster than the catalog can absorb them, so from then on virtually every commit finds
the catalog busy and conflicts. The conflict rate is therefore close to binary: below catalog
saturation it is zero, above it, nearly one. This is exactly the behaviour real Iceberg writers
exhibit when too many of them commit to one table, and the standard mitigations — fewer
writers, larger batches, or partitioned commit paths — all work by keeping the system below
that saturation point.

# 6. Threats to validity

The per-operation costs (500 ns per event, 8 ms per commit) are representative but chosen; the
absolute throughput numbers scale with them, though the *shapes* — linear throughput in batch
size, a throughput plateau and conflict cliff in writer count — do not. The model also assumes
a single catalog serialization point, which is precisely the Iceberg single-table case;
partitioned or multi-table writes relax it, which is the real-world escape hatch the findings
point to. As a virtual-clock simulation it abstracts away real I/O variance, which is the price
of exact reproducibility.

# 7. Takeaways

1. **Tune batch size first.** It moved throughput 100,000× and file count 100,000× here;
   nothing else comes close.
2. **A serialized commit caps writer scaling.** Past the point that saturates the catalog,
   more writers add latency and conflicts, not throughput.
3. **Conflict rate is a cliff, not a slope.** Below catalog saturation it is zero; above it,
   ~100%. Keep the system below the cliff.
4. **The cure for both is the same shape: fewer, larger commits** — and, when you truly need
   more write parallelism, partition the commit path so it is no longer a single
   serialization point.
