# Learnings

Non-obvious things discovered while working in this repo. Append; don't rewrite.
Format: `L<n> — <date> — <one-line lesson>`, then a short body. Ids are stable
once assigned (commits reference them — see `COMMIT_CONVENTIONS.md`).

## L1 — 2026-06-08 — openpyxl rejects a whole .xlsx for one bad docProps date

`pd.read_excel` / `openpyxl.load_workbook` raise `TypeError: expected
<class 'datetime.datetime'>` (from `openpyxl/descriptors/base.py`) when a
**document-property** date is malformed — `docProps/core.xml`
created/modified/lastPrinted, or a `vt:filetime` custom property — because
openpyxl validates those eagerly, before reading any sheet. The cell data is
fine. Fix: strip the date-typed `docProps` and rebuild the zip
(`tools/xlsx_repair`). Message wording is version-dependent (openpyxl 3.1.x wraps
it as "could not read properties"); diagnose by the **frame**
(`descriptors/base.py`), not the message.

## L2 — 2026-06-09 — a partitioned output's `_SUCCESS` has no sibling parquet

For a partitioned write, `_SUCCESS` sits at the dataset root while the
`part-*.parquet` live under `dt=…/` children. A "delete `_SUCCESS` only if a
parquet is in the same directory" check misses every partitioned table. Use a
**subtree** test (`tools/clean_success`).

## L3 — 2026-06-09 — Synapse trigger system variables differ from ADF

In Synapse, storage/custom-event triggers use `@trigger().outputs.body.fileName`
/ `.folderPath` / `.event`, NOT ADF's `@triggerBody().*`. The wrong one silently
yields null. Notebook activity exit value (always):
`@activity('<name>').output.status.Output.result.exitValue`.

## L4 — 2026-06-09 — iCloud corrupts `.git` refs

This repo lives under `~/Documents`, which iCloud syncs. iCloud duplicated a ref
file (`refs/remotes/origin/HEAD` → `HEAD 2`), which aborted every `git fetch`
("bad object refs/remotes/origin/HEAD 2") and left `origin/main` unfetched. Fix:
`rm ".git/refs/remotes/origin/HEAD 2"`, then `git fetch`. Prevention: keep the
repo outside iCloud-synced Documents, or exclude `.git` from sync.

## L5 — 2026-06-08 — mssparkutils exact signatures (verified against MS Learn)

`fs.cp(from, to, recurse=False)`, `fs.mv(src, dest, create_path=False,
overwrite=False)`, `fs.put(file, contents, overwrite=False)`,
`fs.rm(dir, recurse=False)`, `fs.head(file, maxBytes=102400)`;
`notebook.run(path, timeoutSeconds, arguments)`, `notebook.exit(value)` — **value
is a string only**, JSON-encode structured data;
`credentials.getSecret(akvName, secret, linkedService)`. Import via
`from notebookutils import mssparkutils`.
