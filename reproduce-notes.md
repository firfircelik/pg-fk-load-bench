# Reconstructing the clusters

There was no checked-in init script at measurement time. The steps below match the clusters that produced `results/*.jsonl`: the `postgresql.conf` overrides, ports, extension, and paths found on those data directories.

1. Download `postgresql-18.7.tar.bz2` and `postgresql-19.0.tar.bz2` from https://www.postgresql.org/ftp/source/ and verify the SHA-256 sums in `HARDWARE.md`.
2. Build each tree as in `as-run/build.sh`, adjusting `B` to your prefix. The original prefix was `/workspace/linkedin/bench-2026-12-03/pg-18.7` and `.../pg-19.0`.
3. For each version, `initdb` a data directory, append the settings in `HARDWARE.md`, start the server, `createdb bench`, and `CREATE EXTENSION pg_prewarm`.
4. Generate the CSV with `as-run/gen.sql` (the original output path was `/tmp/b1203/data/sales.csv`). Verify the SHA-256 in `results/sales.csv.sha256`.
5. Load dims and stage with `as-run/schema.sql`. That script also expects the CSV at `/tmp/b1203/data/sales.csv`.
6. Run `bench.py`, then `bench_validate.py`, then `bench_single.py`, then `bench_pattern.py`, one at a time. They append to `logs/runs*.jsonl` and start and stop the servers themselves.

The Python scripts hard-code the original box paths. Point `B` and `D` at your prefix and data root before running, or keep the original layout.

The 18.7 customer-only partitioned-parent rerun is `as-run/bench_single_rerun.py`. It was not part of the first pass.

## Follow-up sweep

See `as-run/bench_article.py` and `as-run/bench_article_rest.py`. Extra parents (`dim_h1`, `dim_h64`, `dim_h256`, `dim_r8`, `dim_c200k` / `dim_c200k_p`) are created by those scripts. 20M was skipped.

## Statement-level triggers and concurrent ETL

`as-run/bench_triggers_etl.py` ran against the existing 19.0 cluster on port 54190, data under `/tmp/b1203`. It installed statement-level transition-table triggers on `dim_customer_p`, compared them with per-row triggers, and ran 24 batches of 100k-row `COPY` per parent (shadow vs `dim_customer_p`) with a second session changing unused dim keys. SQL as run is in `as-run/sql_triggers_etl/`. Raw timings are in `results/runs_triggers_etl.jsonl`.

`as-run/bench_etl_rerun.py` is the clean concurrent-ETL rerun: disjoint key ranges per dim cycle, the safer "only move keys that changed" update function, and a non-key update of an in-use dim row. Raw timings are in `results/runs_etl_rerun.jsonl`. The safer function SQL is `as-run/sql_triggers_etl/06_safer_upd_stmt.sql`.
