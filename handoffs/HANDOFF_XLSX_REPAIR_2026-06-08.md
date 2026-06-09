Status: ACTIVE

# Handoff: xlsx_repair — read .xlsx files openpyxl rejects — 2026-06-08

## Read first

- `AGENTS.md` — honesty rules (no unverified "works" claims).
- `docs/superpowers/specs/2026-06-08-xlsx-repair-design.md` — the design.
- `docs/superpowers/plans/2026-06-08-xlsx-repair-plan.md` — what was built.
- `tools/xlsx_repair.py` — the tool (its `.ipynb` is generated from it).
- `tools/db_search.py` — sibling paste-in it mirrors.

## What this solves

`pd.read_excel` / `openpyxl.load_workbook` failing with
`TypeError: expected <class 'datetime.datetime'>` (raised from
`openpyxl/descriptors/base.py`). Cause: a malformed date in the workbook's
**document properties** (`docProps/core.xml` created/modified/lastPrinted, or a
`vt:filetime` custom property), which openpyxl validates eagerly before reading
any sheet. The data is fine; the metadata date kills the load. The pool has only
`pandas` + `openpyxl` (no calamine), so the file has to be repaired, not
re-read with a different engine.

## What I did this session

- Added `tools/xlsx_repair.{py,ipynb}`: download from abfss → strip the
  date-typed document properties (delete, don't patch) → rebuild the OOXML zip
  with every other part (all `xl/worksheets/*`) copied byte-for-byte → read back
  with `pandas`+`openpyxl`, optionally upload the repaired copy to abfss.
- Added `tools/xlsx_repair.py` to the `jupytext --sync` list in
  `scripts/build_notebooks.sh`; verified the second build is byte-identical.
- Documented it in `README.md` (Workspace utilities + Project layout) and
  `CLAUDE.md` (Workspace utilities).
- Spec + this plan under `docs/superpowers/`.

## Verified (locally, out-of-repo)

A throwaway venv (`/tmp/xlsx_proof`, openpyxl 3.0.10 **and** 3.1.5, pandas
3.0.3) ran a harness that exec's the **real** library portion of
`tools/xlsx_repair.py` and: built a workbook, corrupted its `core.xml` date,
confirmed `openpyxl.load_workbook` fails (raw datetime error on 3.0.10; wrapped
"could not read properties" on 3.1.5), then confirmed `strip_doc_dates` makes it
load, `pandas` reads every sheet, and sheet values are byte-identical. PROOF
PASSED on both versions.

## What's owed

1. **Confirm in Synapse against the real failing file.** Set `XLSX_IN` to the
   abfss path and Run All. Unverified locally: the `mssparkutils.fs.cp` abfss
   transfer and the pool's exact openpyxl build. The driver log prints the
   offending date fragments per `docProps` part (`date_fragments`), so if the
   read still fails the unhandled part is named.
2. **If a date hides in a part beyond core/custom** (the log will show it),
   widen `_DOC_PROP_PARTS` / the strip. Bias: only widen against a real file.

## Guardrails

- **Never claim it "works" from this env.** abfss + the pool's openpyxl are
  unverifiable locally; the round-trip proof covers only the pure-Python repair.
- `mssparkutils` / `display` are Synapse-injected globals (pyright flags them
  undefined — expected, same as `db.py` / `db_search.py`). Don't "fix" them.
- The `else` branch of `if READ_AFTER:` reads as unreachable to pyright because
  the parameter default is the literal `True`; at runtime Synapse replaces the
  parameter cell. Expected — don't restructure to silence it.
- Keep the repair pure stdlib (`zipfile`, `re`); only `read_workbook` may import
  `pandas`. Pool deps: `pandas`, `openpyxl`.
- Repair only ever rewrites `docProps/*`. Never touch `xl/worksheets/*`.

## Likely verification commands

```sh
python -m py_compile tools/db.py tools/db_search.py tools/xlsx_repair.py
bash scripts/build_notebooks.sh   # run twice; second build byte-identical
git status --short
```
