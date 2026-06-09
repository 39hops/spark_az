# CLAUDE.md — Project Operating Doc

> Read `AGENTS.md` first. It is the honesty contract. This file is the
> project-specific operating guide — tech stack, build/run commands, style
> choices, current state. Where this file and `AGENTS.md` agree on honesty,
> `AGENTS.md` is canonical. The operator's latest instruction outranks both.

## What this project is

`spark_az` is a toolbox of **Azure Synapse notebooks and paste-in tools**, plus
the coding conventions and a reference cheat sheet to build more of them. The
flagship is `lgr` — a Synapse notebook (with a Python library behind it under
`src/spark_az/`) that orchestrates child notebooks via
`mssparkutils.notebook.run`, captures exit values and exceptions, and writes one
queryable Delta row per child to a managed log table. Alongside it live
standalone `tools/` (lake-database audit and search, Excel repair, `_SUCCESS`
cleanup) and a comprehensive Synapse + PySpark cheat sheet under `docs/guides/`.

`src/spark_az/` is both the source-of-truth for the `lgr` notebook (inlined by
`scripts/inline_lgr_notebook.py`) and the canonical code-style reference the
tools follow — typed, Google-docstringed, no inline comments.

The style and conventions mirror the author's companion library
[`github.com/39hops/spark_lib`](https://github.com/39hops/spark_lib).

## What this project is NOT

- **Not a replacement for Synapse pipeline JSON.** The whole point is to
  let one Synapse Notebook activity drive many child notebooks
  sequentially, so the pipeline JSON layer can stay trivial. A future
  spec may add a Python builder for the JSON layer, but it isn't in
  scope here.
- **Not a parallel orchestrator (yet).** `mssparkutils.notebook.run` is
  blocking and v1 is sequential by design. A `run_pipeline_parallel`
  over a thread pool with FAIR-pool support is a v2 follow-on.
- **Not a step-grained logger inside children.** v1 logs one row per
  child notebook, not one per phase inside a child. The
  `pipeline_run_id` propagation contract is designed so a future
  `step()` helper can join into the same table.

## Build / Run

```sh
# Setup — editable install of test + dev extras into the active venv
scripts/setup.sh

# Test — 34 tests, ~10 s after first Spark startup
scripts/test.sh

# Build — produces dist/spark_az-0.1.0-py3-none-any.whl
scripts/build.sh

# Notebook build — sync notebooks/ + tools/ .ipynb from their .py sources
scripts/build_notebooks.sh
```

## Workspace utilities

Standalone Synapse paste-in tools under `tools/`, independent of the
orchestrator and of any install:

- `tools/db.py` — audits every database for column names with characters
  outside `[a-zA-Z0-9_-]` (the ones that block Lake Database publish).
- `tools/db_search.{py,ipynb}` — searches every table for `SEARCH_WORDS`
  (type-aware per column; `OR`/`AND`), optionally scoped by `SEARCH_DBS` and
  an ingestion `DATE_RANGE`, writing matched rows to an abfss container as one
  Excel sheet per table. Needs `pandas` + `openpyxl` on the pool.
  `db_search.py` is jupytext-paired and built by `scripts/build_notebooks.sh`;
  `db.py` is a plain script.
- `tools/xlsx_repair.{py,ipynb}` — repairs an `.xlsx` that openpyxl/pandas
  reject with `expected datetime.datetime`: pulls it from abfss, strips the
  malformed date-typed `docProps/*` document properties (sheet data untouched),
  and reads it back, optionally writing the repaired copy to abfss. Jupytext-
  paired and built by `scripts/build_notebooks.sh`; pure-stdlib repair, with
  `pandas` + `openpyxl` for the read-back.
- `tools/clean_success.{py,ipynb}` — recursively walks a `List[str]` of abfss
  container paths and deletes Spark `_SUCCESS` markers from parquet output dirs
  (subtree-aware, so partitioned outputs match). Dry-run by default; concurrent
  walk + delete via `mssparkutils.fs.rm`. Jupytext-paired and built by
  `scripts/build_notebooks.sh`.

## Tech stack

- **Language:** Python 3.9+ (Synapse Spark runtimes pin older Python; the
  `typing` module is used everywhere — never PEP 585 builtin generics).
- **Runtime:** PySpark + delta-spark in Synapse. The package imports
  cleanly without pyspark installed (`TYPE_CHECKING`-only imports).
- **Test:** pytest with a local Delta-enabled `SparkSession` fixture
  (`configure_spark_with_delta_pip`) and a `fake_mssparkutils` fixture
  that lets unit tests run without Synapse.
- **Notebooks:** one all-in-one notebook at `notebooks/lgr.{py,ipynb}`.
  The `.py` is auto-generated from `src/spark_az/` by
  `scripts/inline_lgr_notebook.py`; the `.ipynb` is generated from
  the `.py` by jupytext. Both committed.
- **Type checker:** pyright via `pyrightconfig.json` (points at `.venv/`
  for import resolution). `[tool.pyright]` in `pyproject.toml` is the
  fallback for builds without the dedicated file.
- **Key dependencies:** all optional, behind extras. The package itself
  has `dependencies = []`. Extras: `spark` (pyspark + delta-spark),
  `test` (adds pytest), `dev` (jupytext).

## Style

- **Imports:** `from __future__ import annotations` at top of every
  non-trivial `.py`. Imports from the `typing` module only
  (`List`, `Dict`, `Optional`, `Iterable`, `TypedDict`, `TYPE_CHECKING`,
  `Tuple`, `Any`). PySpark imports under `TYPE_CHECKING` at module
  level; real imports inside function bodies.
- **Docs in code:** Google-style docstrings with `Args:`, `Returns:`,
  `Raises:`, `Examples:` sections. **No** inline `#` comments in `.py`
  files. Shebangs in `.sh` and jupytext cell markers
  (`# %%`, `# %% tags=["parameters"]`) are the only exceptions.
- **Naming:** `snake_case` for functions and variables, `PascalCase`
  for classes and TypedDicts, leading underscore for module-private.
- **File size:** keep `src/spark_az/` files under ~500 lines each;
  `lgr.py` is intentionally a single module per the design
  spec (Approach A — refactor into submodules if it grows past ~700).
- **Tests:** `tests/test_<module>.py` for unit, `tests/test_<module>_delta.py`
  for integration tests that need a local SparkSession.

## Current state

| Phase | Scope | Status |
|---|---|---|
| 0 | Scaffolding | **COMPLETED 2026-05-21 — 87d8762** |
| 1 | `spark_az` library + inline notebook (v1) | **COMPLETED 2026-05-21 — e87778a** |
| 2 | JSON logging, App Insights helper, `step()`, `PipelineParams`, pipeline JSON template, `pipeline_run_id` injection (v2) | **COMPLETED 2026-05-21 — 80405c7** |
| 2.5 | Rename to `lgr` + default DB `_meta` + auto-`CREATE DATABASE` | **COMPLETED 2026-05-21 — 1c38666** |
| 2.6 | Single all-in-one notebook at `notebooks/lgr.{py,ipynb}`; auto-inlining build step; concise notebook MD | **COMPLETED 2026-05-21 — pending PR merge** |
| 3 | Step-grained logging persisted to its own Delta table | NOT STARTED |
| 4 | Parallel orchestration (`run_pipeline_parallel`) | NOT STARTED |
| 5 | Python builder for Synapse pipeline JSON | NOT STARTED |

## Docs

- `AGENTS.md` — honesty contract (read first).
- `README.md` — toolbox catalog, quickstart, and the `lgr` orchestration story.
- `docs/guides/SYNAPSE_SPARK_CHEATSHEET.md` — comprehensive Synapse + PySpark reference.
- `docs/guides/CAPABILITIES.md` — honest can/cannot.
- `docs/guides/ARCHITECTURE.md` — design and interfaces.
- `docs/guides/ROADMAP.md` — future, separated from implemented.
- `docs/agent/` — how agents work here: WORKFLOW, VERIFICATION_CHECKLIST,
  REVIEWER, SUBAGENT, LEARNINGS, PERFORMANCE_LOG, COMMIT_CONVENTIONS.
- `docs/superpowers/specs/2026-05-21-pipeline-logger-design.md` — locked
  design decisions for the v1 surface.
- `docs/superpowers/plans/2026-05-21-pipeline-logger.md` — task-by-task
  implementation plan that produced the v1 surface.
- `handoffs/` — session-to-session notes (none yet).

## Handoffs convention

`handoffs/` holds session-to-session notes. Each file starts with a single-line
`Status:` marker:

- `Status: ACTIVE` — work in this handoff is still owed. A new session reads
  the file and executes it (or pushes back if the plan is wrong).
- `Status: COMPLETED <date> — <commit-sha>` — the recommended work shipped in
  that commit. The file is preserved as historical context only.

When you finish work a handoff describes, update its status line to COMPLETED
with the closing commit's SHA. Don't delete old handoffs — the historical
record is the point.

## Specs and plans convention

- `docs/superpowers/specs/YYYY-MM-DD-<topic>-design.md` — brainstormed design,
  one per feature, locked-decisions table at top, scope boundary at bottom.
- `docs/superpowers/plans/YYYY-MM-DD-<topic>-plan.md` — task-by-task
  implementation plan an engineer or agent can execute. References its spec.
