Status: ACTIVE

# Handoff: pdf_decode — pure-stdlib PDF text extraction → Spark DataFrame — 2026-06-29

## Read first

- `AGENTS.md` — honesty rules (no unverified "works"/"faster" claims).
- `CLAUDE.md` — project state + the "Workspace utilities" section.
- `tools/pdf_decode.py` — the tool (its `.ipynb` is generated from it).
- `tools/xlsx_repair.py` / `tools/db_search.py` — sibling paste-in tools whose
  structure (Parameters → Library → Run, abfss via `mssparkutils.fs.cp`) this
  mirrors.
- `docs/SYNAPSE_SPARK_CHEATSHEET.md` §12 (pandas UDFs), §5 (read/write).

## What this is

A paste-in Synapse tool that reads a parquet/Delta `BinaryType` column (a SQL
`BLOB`/`VARBINARY` export, one PDF per row) and returns a **Spark DataFrame** of
extracted text + per-row diagnostics. The parse is distributed across executors
with a struct-returning `pandas_udf`.

**Hard constraint honored: no external libraries.** PDF parsing is pure standard
library (`zlib`, `base64`, `binascii`, `re`). `pandas` + `pyarrow` are used only
to move the `pandas_udf` batches — both are default Synapse libraries, nothing to
`%pip install`.

Entry point: `decode_source(spark, SOURCE, BLOB_COL, KEEP_COLS)` → flat Spark
DataFrame with `ok, n_pages, n_chars, n_text_streams, filters, text, error`.

## What I did this session

- Wrote `tools/pdf_decode.{py,ipynb}`. Started from a `pypdf` draft, then
  **rewrote the parser to pure stdlib** when the no-external-libs constraint was
  set. Pipeline: `normalize_to_pdf_bytes` (unwrap raw/base64/hex blob encodings)
  → `_iter_streams` (linear `obj … stream … endstream` scan, no xref needed,
  `(?<!end)` lookbehind) → `_decode_stream` (Flate/ASCII85/ASCIIHex/RunLength) →
  `_content_to_text` (tokenize `Tj`/`TJ`/`'`/`"`, literal+hex strings, TJ word-gap
  spacing, newline on `Td`/`TD`/`T*`) → `extract_pdf` (schema-shaped, never
  raises). Spark layer: `result_schema`, `decode_udf`, `read_source`,
  `decode_pdf_column`, `flatten_result`, `decode_source`, `decode_pdfs_local`,
  `write_output`, `preview`.
- Added `tools/pdf_decode.py` to the `jupytext --sync` list in
  `scripts/build_notebooks.sh`; the `.ipynb` builds byte-identically on a second
  run (no cell-id churn).

## What's verified (real evidence, this dev env)

- `python -m py_compile tools/pdf_decode.py` — clean.
- **Pure-stdlib round-trip, 0 failures:** generated PDFs with the stdlib alone and
  extracted them back — uncompressed + FlateDecode + ASCII85Decode +
  ASCIIHexDecode + RunLengthDecode all return the exact text; literal-string
  escapes (`\(` `\)` `\\`, octal `\101`→`A`), hex strings `<48656C6C6F>`→`Hello`,
  TJ word-gap → spaces, and all failure modes (LZW unsupported, image-only/DCT,
  null, non-PDF, empty) behave as designed.
- **Local Spark end-to-end (real JVM, Temurin 17, pyspark 4.1.1, pyarrow 24):**
  `spark.createDataFrame(... BinaryType ...)` → `decode_pdf_column` →
  `flatten_result` returns a real **DataFrame** with the right schema; FlateDecode
  and uncompressed rows decode to correct text, bad/null rows come back
  `ok=false` with an `error`. The struct `pandas_udf` survives Arrow
  serialization.
  - Note: `from __future__ import annotations` stringizes the UDF's hints, which
    breaks PySpark's signature inference; fixed by setting
    `_decode.__annotations__ = {"blobs": pd.Series, "return": pd.DataFrame}` with
    the real classes. **Do not** revert this to inline string hints — it
    re-breaks the UDF.

## What's owed / NOT verified

1. **Run it in real Synapse.** Never executed on a pool: `mssparkutils`, abfss
   read/write, the catalog-table path. Ask Artin to point `SOURCE` at the real
   BLOB table and confirm.
2. **Confirm the blob encoding.** `normalize_to_pdf_bytes` auto-detects
   raw/base64/`0x`-hex. If the real column is wrapped differently (length prefix,
   gzip, DB envelope), that function is the one place to adapt. Get a sample:
   `df.select(BLOB_COL).head()` — first ~40 bytes settle it.
3. **Real-world PDFs will expose the capability boundary.** Works on text PDFs
   with standard/WinAnsi fonts. Returns `ok=false` (with `filters` /
   `n_text_streams` showing why) for: scanned/image-only PDFs (need OCR —
   impossible in stdlib), `LZWDecode`/image streams, and **subsetted/CID fonts**
   (text may be garbled because `/ToUnicode` is not parsed). Triage with
   `decoded.filter("not ok").select("filters","n_text_streams","error")`.

### Enhancement backlog (in rough value order)

- **`/ToUnicode` CMap support** — the big one for modern/exported PDFs with
  subsetted fonts. Parse each font's `/ToUnicode` stream (`beginbfchar`/`bfrange`)
  and map show-text codes through it. Biggest correctness lever; non-trivial.
- **`LZWDecode`** — ~40-line variable-width LZW (early-change). Rare vs Flate.
- **FlateDecode `/Predictor`** — PNG/TIFF predictor un-filtering for the few
  content streams that use it.

## Guardrails

- **Never claim it "works" in Synapse from this env** — runtime is unverifiable
  locally; label Synapse behavior unverified until Artin runs it.
- `spark` / `display` / `mssparkutils` are Synapse-injected globals (pyright flags
  them undefined — expected, identical to the sibling tools). The
  `pandas_udf(StructType)` pyright "no overload" warning is also a false positive;
  the call is valid and verified to run. Don't "fix" these.
- **No external PDF libs.** `pypdf`/PyMuPDF are off the table — keep the parser
  pure stdlib. `pandas`/`pyarrow` are fine (Synapse defaults).
- Style: `tools/pdf_decode.py` is jupytext-paired and built by
  `scripts/build_notebooks.sh`; edit the `.py`, never the `.ipynb` by hand.
- `pyarrow` was `pip install`ed into the local pyenv (3.14.4) for the Spark test;
  it is a dev-env change only, not a package dependency (`dependencies = []`
  stays).

## Likely verification commands

```sh
python -m py_compile tools/pdf_decode.py
bash scripts/build_notebooks.sh        # run twice; second build byte-identical
git status --short                     # expect clean after commit
# Local Spark e2e needs a real JDK + pyarrow:
#   export JAVA_HOME=$(/usr/libexec/java_home -v 17)
#   python -m pip install pyarrow
```
