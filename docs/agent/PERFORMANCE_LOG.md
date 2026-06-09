# Performance Log

Perf-relevant decisions and measurements. This repo isn't perf-critical, but the
tools scan whole Lake Databases, so scan cost matters. Format:
`P<n> — <date> — <decision>` + rationale. Label numbers **measured** vs
**estimated**; Synapse runtime is unmeasurable in the dev env.

## P1 — 2026-05-29 — db_search: one scan per table, no separate `count()`

Collect matched rows once (`limit(N+1).toPandas()`) and derive the count from the
result rather than a second `count()` pass. One Spark action per table.
(Structural; Synapse runtime unmeasured.)

## P2 — 2026-05-29 — db_search: `spark.table()` over DESCRIBE + parquet re-inference

Read through the catalog (`spark.table`) to reuse the metastore schema — no
per-table `DESCRIBE FORMATTED`, no parquet schema/partition re-inference before
the scan. Also Delta-correct and covers views.

## P3 — 2026-05-29 — db_search: prunable date filter

Compare the ingestion column **bare** against an exclusive `< end+1day` bound so
partition pruning / predicate pushdown still apply. Wrapping the column in a
function (`year(col)`, `cast`) would defeat pruning.

## P4 — 2026-06-09 — clean_success / db_search: concurrent `ls`/`rm`

Directory walks and deletes fan out over a `ThreadPoolExecutor` — the `ls`/`rm`
calls are IO-bound, so concurrency is the main lever. `clean_success` walks
level-by-level with `pool.map` (deadlock-safe: the driver is the only submitter).
(Structural; Synapse runtime unmeasured.)
