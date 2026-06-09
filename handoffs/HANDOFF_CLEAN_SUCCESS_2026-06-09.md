Status: ACTIVE

# Handoff: clean_success — delete _SUCCESS markers from parquet dirs — 2026-06-09

## Read first

- `AGENTS.md` — honesty rules (no unverified "works" claims).
- `tools/clean_success.py` — the tool (its `.ipynb` is generated from it).
- `tools/db_search.py` — sibling paste-in it mirrors (params/library/run,
  jupytext-paired, concurrent fan-out).

## What it does

Recursively walks every abfss path in `CONTAINER_PATHS`, finds Spark `_SUCCESS`
marker files, and deletes the ones in a parquet output — a directory whose
**subtree** contains `.parquet` (so a partitioned write, marker at the root and
`part-*.parquet` under `dt=…/` children, is matched). Dry-run by default; the
walk and the deletes both use `concurrent.futures`, and deletion is
`mssparkutils.fs.rm(path, False)`.

Shape: four small functions — `list_dir` (one `ls`, classify), `walk`
(level-by-level concurrent BFS via `pool.map`), `subtree_has_parquet` (path-
prefix test over the collected parquet dirs), `clean` (select + concurrent
delete, dry-run aware).

## What I did this session

- Added `tools/clean_success.{py,ipynb}`; wired `tools/clean_success.py` into the
  `jupytext --sync` list in `scripts/build_notebooks.sh`.
- Documented it in `README.md` (Workspace utilities + Project layout) and
  `CLAUDE.md` (Workspace utilities).

## Verified (locally, out-of-repo)

`py_compile` clean; second `jupytext --sync` reports `Unchanged` (churn-free). A
stdlib-only harness exec'd the **real** library portion against a synthetic
abfss tree with a fake `mssparkutils` and confirmed:

- non-partitioned, partitioned, and deeply-nested parquet `_SUCCESS` are all
  selected; csv-only and empty (no-parquet) `_SUCCESS` are skipped under
  `PARQUET_ONLY`;
- `PARQUET_ONLY=False` selects every marker;
- `fs.rm` is called only on a real run, never on a dry run, and with exactly the
  selected paths;
- an `ls` error on one directory is logged and tolerated (walk continues).

## What's owed

1. **Confirm in Synapse against real container paths.** Set `CONTAINER_PATHS`,
   Run All (dry run), review the `[DRY RUN] would delete:` log, then set
   `DRY_RUN = False` and re-run. Unverified locally: the actual `mssparkutils.fs`
   `ls`/`rm` behavior on abfss.
2. **Marker variants.** Only exact `_SUCCESS` (configurable via `MARKER_NAMES`).
   If you also need committer markers like `_committed_*` / `_started_*`, those
   are prefix-style and would need a small change — left out on purpose.

## Guardrails

- **Deletion is irreversible.** `DRY_RUN=True` is the default for a reason; keep
  it until the dry-run list looks right.
- **Never claim it "works" from this env.** abfss `ls`/`rm` are unverifiable
  locally; the harness covers only the pure walk/selection/delete wiring.
- `mssparkutils` is a Synapse-injected global (imported in the Run cell);
  pyright flags `notebookutils` as unresolved — expected, same as the other
  tools. Don't "fix" it.
- Keep the walk subtree-aware — a same-directory-only parquet check would miss
  every partitioned table.

## Likely verification commands

```sh
python -m py_compile tools/db.py tools/db_search.py tools/clean_success.py
bash scripts/build_notebooks.sh   # run twice; second build byte-identical
git status --short
```
