# xlsx_repair — Design Spec

**Date:** 2026-06-08
**Status:** APPROVED-DESIGN
**Author:** Artin (with Claude)
**Builds on:** the `tools/` paste-in convention established by
`tools/db_search.{py,ipynb}` (see `handoffs/HANDOFF_DB_SEARCH_2026-05-29.md`).

## Prerequisite reading

- `AGENTS.md` — honesty contract (no unverified "works" claims).
- `CLAUDE.md` — "Workspace utilities" section and project style.
- `tools/db_search.py` — the sibling paste-in this tool mirrors (params cell,
  abfss transfer via `mssparkutils.fs.cp`, jupytext pairing, `pandas`+`openpyxl`
  pool deps).

## Motivation

Excel files written by non-Microsoft tooling (Java/Apache POI, JasperReports,
SAP exports, some BI engines) regularly carry a **malformed date in their
document properties** — `docProps/core.xml` (`created` / `modified` /
`lastPrinted`) or a `vt:filetime` custom property in `docProps/custom.xml`.

openpyxl validates those properties **eagerly**, in `ExcelReader.read()`, before
it parses a single worksheet. The bad date is rejected by the `DateTime`
descriptor in `openpyxl/descriptors/base.py`, which aborts the entire load. The
surface message varies by openpyxl version:

- openpyxl 3.0.x (the Synapse pool era): the raw
  `TypeError: expected <class 'datetime.datetime'>` /
  `ValueError: Value must be ISO datetime format` propagates.
- openpyxl 3.1.x: wrapped as
  `ValueError: ... could not read properties ... invalid XML`.

`pandas.read_excel` delegates to openpyxl for `.xlsx`, so it reports the same
failure. The data is never the problem — it is upstream of the worksheet
parser — but the file is unreadable until the metadata date is removed.

The pool has only `pandas` + `openpyxl` for Excel (no `python-calamine`, which
would otherwise side-step openpyxl's eager validation), so an engine swap is not
an option. The fix has to repair the file.

## Locked decisions

| Decision | Choice |
| --- | --- |
| Deliverable | **`tools/xlsx_repair.{py,ipynb}`** — jupytext-paired paste-in, built by `scripts/build_notebooks.sh`, mirroring `db_search`. Edit Parameters, Run All. |
| Repair strategy | **Delete, don't patch.** Strip the date-typed document properties entirely and rebuild the OOXML zip. Absent is a legal state (`DateTime(allow_none=True)`); a patched-but-imperfect value re-triggers the same error. |
| Parts handled | `docProps/core.xml` (`created`/`modified`/`lastPrinted`) and `docProps/custom.xml` (`vt:filetime`-valued properties). `docProps/app.xml` is inspected and logged but not stripped — it holds no `DateTime`-descriptor fields. |
| Data safety | `xl/worksheets/*` (and every non-`docProps` part) is copied **byte-for-byte**. The repair only ever edits `docProps/*`. |
| Dependencies | Repair = **standard library only** (`zipfile`, `re`). Read-back = `pandas` + `openpyxl` — the only Excel readers on the pool. |
| abfss | Source and optional destination are abfss; transfer via `mssparkutils.fs.cp`. `XLSX_OUT=""` = read-through (local temp only); set it to persist a repaired copy back to abfss. |
| Tests | **Not added to the pytest suite** — consistent with `tools/db.py` / `tools/db_search.py`, which are standalone paste-ins. Verified instead by `py_compile`, a churn-free notebook build, and an out-of-repo openpyxl round-trip proof (below). |

## Architecture

### Data flow

```
XLSX_IN (abfss) --download--> /tmp/<name>          (mssparkutils.fs.cp)
                  read_doc_props + date_fragments   (log what was wrong)
                  strip_doc_dates --> /tmp/fixed_<name>
   if XLSX_OUT:  upload /tmp/fixed_<name> --> XLSX_OUT (abfss)
   if READ_AFTER: read_workbook(/tmp/fixed_<name>)  (pandas + openpyxl)
```

### Functions (in `tools/xlsx_repair.py`)

- `strip_doc_dates(src_local, dst_local) -> str` — the core repair. Reads the
  zip, regex-deletes the date elements from `core.xml` / `custom.xml`, writes a
  new zip with every part preserved in original order. Pure stdlib. Raises
  `zipfile.BadZipFile` on a non-OOXML input (`.xls` / corrupt).
- `read_doc_props(local) -> Dict[str, str]` and `date_fragments(xml) -> str` —
  inspection: surface the exact offending date in the driver log, so a file
  that *isn't* fixed by the strip (date in an unhandled part) is diagnosable
  rather than silent.
- `download` / `upload` — abfss ⇄ local via `mssparkutils.fs.cp`.
- `read_workbook(local) -> Dict[str, pd.DataFrame]` — `pd.read_excel(...,
  sheet_name=None, engine="openpyxl")`.
- `repair(src_abfss, dst_abfss="", local_dir) -> str` and
  `repair_and_read(...) -> Dict[str, pd.DataFrame]` — the two top-level entries,
  sharing a private `_repair_local`.
- `preview(frame, rows)` — render via Synapse `display` when present, else
  `print(...).to_string()`.

### Repair regexes

```python
_CORE_DATE_RE   = r"<(dcterms:created|dcterms:modified|cp:lastPrinted)\b[^>]*>.*?</\1>"
_CUSTOM_DATE_RE = r"<property\b[^>]*>\s*<vt:filetime>.*?</vt:filetime>\s*</property>"
```

Custom-property removal drops the whole `<property>` block (a custom property has
one value child), leaving string/number custom properties intact. `pid` gaps are
irrelevant on read.

## Verification

Proven out-of-repo (this dev env has no Synapse/Spark; the venv carries no
`openpyxl`/`pandas`), exercising the **real** shipped `strip_doc_dates` by
exec'ing the library portion of the tool:

- A valid workbook is built, its `core.xml` `created` corrupted, and
  `openpyxl.load_workbook` confirmed to fail — on **openpyxl 3.0.10** (raw
  datetime error) and **openpyxl 3.1.5** (wrapped "could not read properties").
- `strip_doc_dates` then makes both load cleanly; `pandas` (3.0.3) reads every
  sheet; sheet values are byte-identical to the original.

**Unverified, Synapse-only:** the abfss `mssparkutils.fs.cp` transfer and the
read on the pool's specific openpyxl build. Honesty contract: those are not
claimed to work until Artin runs the tool against the real failing file.

## Scope boundary

**In v1:**

- The malformed-document-property-date failure for `.xlsx`, on abfss, read back
  with `pandas` + `openpyxl`.
- `tools/xlsx_repair.{py,ipynb}`, build wiring, README/CLAUDE entries.

**Explicitly out of v1:**

- **General workbook repair.** Corrupt sheet XML, broken shared strings, bad
  styles/number formats are different failures and out of scope.
- **Legacy `.xls`.** BIFF is not a zip; `strip_doc_dates` surfaces a clear
  `BadZipFile`. Converting `.xls` is a separate concern.
- **Worksheet-cell date repair.** A cell holding an out-of-range serial fails
  through a different code path (`from_excel`, not the property descriptor);
  not handled here.
- **calamine engine fallback.** The pool has only `pandas` + `openpyxl`.
- **pytest suite membership.** Paste-in tool, like `db_search`.

## Open questions

- **`XLSX_OUT` overwrite semantics.** `mssparkutils.fs.cp` is used as-is; the
  guidance is to pick a fresh destination path. If overwrite is wanted, an
  explicit `fs.rm`-then-`cp` could be added — deferred until a real need.
- **Widening stripped parts.** If a real file surfaces a date in a `docProps`
  part beyond `core`/`custom`, `date_fragments`/`read_doc_props` will name it and
  the strip can widen. Deferred until such a file appears — bias to shipping v1.
