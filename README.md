# pg-fk-load-bench

Scripts and raw timings for PostgreSQL foreign-key checks on incremental fact loads, measured on 3 December 2026. This repository is published only after the owner approves.

## Finding

PostgreSQL 19 sped up foreign-key checks, but the new fast path is skipped when the referenced table is partitioned. On a 5 million row `COPY` with a customer-only FK, an 8-partition hash parent took 73.8 seconds on 19.0 (median of 3). A non-partitioned shadow table of the customer keys took 13.6 seconds, in the same band as a plain parent (14.6 seconds). On 18.7 the shadow was already close to the plain parent (23.4 vs 24.6 seconds) and far from the partitioned parent (73.9 seconds): it avoids partition routing. 19 then adds the fast path on top.

Load without the FK and `VALIDATE` after was 3.99 seconds on 19.0, but there is no check during `COPY`.

Release notes: https://www.postgresql.org/docs/release/19.0/

Fast-path commit (skipped for partitioned referenced tables): https://www.postgresql.org/message-id/E1w7R6y-002Fk8-1I@gemulon.postgresql.org

## Headline numbers

Times are medians of 3 unless noted. 5 million rows, customer FK only, except the four-FK rows.

### 19.0 vs 18.7, 5 million rows, 2 million parent keys

| Parent | 18.7 | 19.0 |
| --- | --- | --- |
| Hash, 8 partitions | 73.9 s (72.2-76.3) | 73.8 s (73.0-76.0) |
| Plain | 24.6 s (24.0-25.0) | 14.6 s (14.1-14.6) |
| Shadow keys | 23.4 s (23.1-23.6) | 13.6 s (13.4-14.9) |

The 19.0 8-partition and shadow 5 million row cells come from the earlier same-day `bench_fastpath.py` run, same builds and CSV. The 19.0 plain parent and all 18.7 cells come from the follow-up sweep.

### 19.0 batch size, 8-partition parent vs shadow

| Rows | Partitioned | Shadow | Ratio |
| --- | --- | --- | --- |
| 10,000 | 0.24 s | 0.14 s | 1.7x |
| 100,000 | 1.68 s | 0.43 s | 3.9x |
| 1,000,000 | 15.2 s | 3.06 s | 5.0x |
| 5,000,000 | 73.8 s | 13.6 s | 5.4x |

### 19.0 partition count and range, 5 million rows

| Referenced table | Median | Range |
| --- | --- | --- |
| Hash, 1 partition | 24.4 s | 24.2-25.4 |
| Hash, 8 partitions | 73.8 s | 73.0-76.0 |
| Hash, 64 partitions | 73.2 s | 72.8-74.6 |
| Hash, 256 partitions | 75.2 s | 75.2-75.7 |
| Range, 8 partitions | 78.0 s | 74.8-78.8 |

A single hash partition is still a partitioned table. It was much cheaper than 8 partitions and still slower than a plain parent.

### 19.0, 200,000-key dim, 5 million fact rows

Partitioned 8-hash 68.7 s, plain 11.7 s, shadow 11.2 s.

### Four-FK star (date, store, product, customer), 5 million rows

| Customer parent | 18.7 | 19.0 |
| --- | --- | --- |
| Hash, 8 partitions | not re-run in the sweep | 99.4 s (99.2-99.7) |
| Plain | 76.8 s (76.5-77.3) | 37.8 s (37.4-38.7) |
| Shadow | 75.5 s (74.5-76.3) | 37.5 s (37.3-39.7) |

### Other 19.0 methods, 5 million rows, customer FK, 8-partition parent

| Method | Median | Range |
| --- | --- | --- |
| FK `NOT VALID` during `COPY` | 73.7 s | 72.6-74.7 |
| Input pre-sorted by `customer_key` | 67.4 s | 66.7-67.9 |
| Sort cost (once) | 2.02 s | |
| `COPY` no FK, `ADD FK NOT VALID`, `VALIDATE` | 3.99 s | 3.90-4.01 |
| Shadow backfill, 2 million keys | 2.52 s | |
| 100,000 dim inserts with sync trigger | 418 ms | vs 118 ms without |

## Correctness and concurrent writes

A 1,000-row orphan batch was rejected during `COPY` by the partitioned FK, the shadow FK, and a `NOT VALID` FK. For load-then-VALIDATE, the orphans landed, `ADD FK NOT VALID` succeeded, and `VALIDATE` rejected them.

Two sessions inserting 100,000 distinct dim keys each, with triggers on, finished in 648 ms. Both succeeded. Dim and shadow both reached 2.2 million keys, with no drift. A 20,000-row fact `COPY` against the shadow, run at the same time as a 50,000-row dim insert, also succeeded, with zero orphans and no drift.

A dim delete of a key still referenced by the fact failed, because the trigger could not remove it from the shadow. A mid-load delete of 200 dim keys deadlocked; the delete failed, the `COPY` finished, and no orphan landed. If the trigger is missing, that protection is gone.

A 200,000-row dim delete with the per-row shadow trigger still on was cancelled after nine minutes. Cleanup by disabling the triggers, deleting the keys, and rebuilding the shadow took a few seconds. Do not maintain the shadow with per-row triggers on large deletes.

## What was not measured

A 20 million row load was skipped. After the slow trigger-backed delete it was not cheap, and the 10k-to-5M sweep already showed the ratio growing with batch size. The full cross of every factor (version x batch x partition count x dim size x strategy) was not run. Priority went to 19.0 mechanism, partition count, dim size, four-FK, 18.7 key cells, and concurrent writes.

## What is in this repo

- `as-run/` is a straight copy of the scripts that produced the numbers, including hard-coded box paths (`B=/workspace/linkedin/bench-2026-12-03`, data under `/tmp/b1203`, ports 54187 and 54190).
  - `bench_fastpath.py` and `bench_fastpath_correct.py`: 19.0 methods A-D, shadow costs, orphan and delete tests.
  - `bench_article.py` and `bench_article_rest.py`: batch-size, partition-count, range, 200k-dim, four-FK, concurrent writes (fast cleanup), 18.7 key cells. The rest script exists because a 200k trigger-backed delete in the first script was cancelled after nine minutes.
- `results/`: raw `jsonl`, including `runs_fastpath.jsonl` and `runs_article.jsonl`.
- `HARDWARE.md`: machine and build pins.
- `reproduce-notes.md`: cluster init, reconstructed from the measurement clusters.

The compiled PostgreSQL trees and source tarballs are not in this repo. Download the official tarballs and check the hashes in `HARDWARE.md`.

## Data shape

- `dim_date`: 3,653 rows
- `dim_store`: 1,000 rows
- `dim_product`: 100,000 rows
- `dim_customer`: 2,000,000 rows, also copied into `dim_customer_p` (`PARTITION BY HASH (customer_key)`, 8 partitions), plus extra hash (1/64/256) and range (8) parents in the follow-up sweep
- fact / staging CSV: 5,000,000 rows, `setseed(0.42)`, all keys valid

SHA-256 of `sales.csv`:

```
1a8c70e8f87329660cb1abc2c0cfb04ae2ee235f329987d70bbb6068dd71909a
```

The 200,000-key dim used a second 5 million row file (`setseed(0.43)`), keys in 1..200000.

## Limitations

Single node, 8 vCPU, 15 GiB RAM, no swap, KVM, official 18.7 and 19.0, synthetic uniform keys, autovacuum off, dims prewarmed. n=3 per load cell.
