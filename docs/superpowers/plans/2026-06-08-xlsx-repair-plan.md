# xlsx_repair — Implementation Plan

**Date:** 2026-06-08
**Status:** COMPLETE (pending Synapse confirmation — see handoff)
**Executes:** `docs/superpowers/specs/2026-06-08-xlsx-repair-design.md`

## Goal

Ship a paste-in Synapse tool that makes an `.xlsx` openpyxl rejects with the
document-property-date error readable again, by stripping the bad metadata date
and copying everything else byte-for-byte.

## Architecture summary

A `.xlsx` is a zip; the failure lives in `docProps/*`, upstream of the worksheet
parser. The tool downloads the workbook from abfss, regex-deletes the date-typed
document properties, rebuilds the zip with every other part unchanged, and reads
it back with `pandas` + `openpyxl` (optionally persisting the repaired copy to
abfss). Repair is pure standard library; only the read-back needs the pool's
Excel deps.

## Prerequisite reading

- The spec (above).
- `tools/db_search.py` — sibling paste-in: params cell, `mssparkutils.fs.cp`
  abfss transfer, jupytext pairing, `LOGGER` pattern.
- `scripts/build_notebooks.sh` — the `jupytext --sync` build.

## File structure

| File | Action | Responsibility |
| --- | --- | --- |
| `tools/xlsx_repair.py` | create | jupytext source: Parameters / Library / Run cells. |
| `tools/xlsx_repair.ipynb` | create (generated) | paired notebook for Synapse import. |
| `scripts/build_notebooks.sh` | modify | add `tools/xlsx_repair.py` to the `--sync` list. |
| `docs/superpowers/specs/2026-06-08-xlsx-repair-design.md` | create | locked design. |
| `docs/superpowers/plans/2026-06-08-xlsx-repair-plan.md` | create | this plan. |
| `handoffs/HANDOFF_XLSX_REPAIR_2026-06-08.md` | create | what's owed (Synapse confirm). |
| `README.md` | modify | Workspace utilities + Project layout entries. |
| `CLAUDE.md` | modify | Workspace utilities entry. |

## Tasks

### T1 — Write the tool

`tools/xlsx_repair.py`, three cells in the `db_search` shape:

- **Parameters** (`# %% tags=["parameters"]`): `XLSX_IN`, `XLSX_OUT=""`,
  `READ_AFTER=True`, `PREVIEW_ROWS=5`, `LOCAL_DIR="/tmp/xlsx_repair"`. Leads with
  `from __future__ import annotations`.
- **Library**: module-level `import logging, re, zipfile`, `from pathlib import
  Path`, `from typing import TYPE_CHECKING, Dict, List, Tuple`, `if
  TYPE_CHECKING: import pandas as pd`. Precompiled `_CORE_DATE_RE` /
  `_CUSTOM_DATE_RE`, `_DOC_PROP_PARTS`. Functions: `_local_path`, `download`,
  `upload`, `read_doc_props`, `date_fragments`, `strip_doc_dates`,
  `read_workbook`, `_repair_local`, `repair`, `repair_and_read`, `preview`.
  Google docstrings, no inline comments, `import pandas` inside function bodies.
- **Run**: branch on `READ_AFTER` — `repair_and_read` + per-sheet shape log +
  `preview`, else `repair` + path log.

### T2 — Wire the build and generate the notebook

```sh
# build_notebooks.sh line: append tools/xlsx_repair.py to the --sync list
python -m py_compile tools/xlsx_repair.py            # compiles
jupytext --sync tools/xlsx_repair.py                 # writes tools/xlsx_repair.ipynb
jupytext --sync tools/xlsx_repair.py                 # second run: "Unchanged" (churn-free)
```

### T3 — Prove the repair (out-of-repo, real shipped code)

This env has no `openpyxl`/`pandas`; a throwaway venv carries them. The harness
exec's the library portion of `tools/xlsx_repair.py` (everything before the Run
cell) so the genuine `strip_doc_dates` is exercised — not a copy — without firing
the `mssparkutils` Run cell.

```sh
python3 -m venv /tmp/xlsx_proof/venv
/tmp/xlsx_proof/venv/bin/pip install openpyxl pandas
/tmp/xlsx_proof/venv/bin/python /tmp/xlsx_proof/harness.py   # PROOF PASSED
# repeat with openpyxl==3.0.10 to reproduce the raw pool-era datetime error
```

Harness asserts: valid load OK → corrupt `core.xml` date fails the load (on
3.0.10 and 3.1.5) → `strip_doc_dates` makes it load → `pandas` reads all sheets →
sheet values byte-identical. All passed.

### T4 — Docs

Spec, plan, handoff, README ("Workspace utilities" + "Project layout"), CLAUDE
("Workspace utilities"). Keep the notebook MD usage-focused; the prose "what /
why" lives in the spec and README (house convention).

## Done definition

- `python -m py_compile tools/db.py tools/db_search.py tools/xlsx_repair.py`
  exits clean.
- `bash scripts/build_notebooks.sh` run twice — the second run reports every
  notebook `Unchanged` (byte-identical, no jupytext churn).
- `git status --short` shows only the intended new/modified files.
- The openpyxl round-trip proof passes on openpyxl 3.0.10 and 3.1.5.
- README + CLAUDE list `xlsx_repair` alongside `db` / `db_search`.
- Honesty: the abfss transfer and the pool's exact openpyxl build are labelled
  Synapse-unverified until Artin runs the tool on the real file (handoff).
