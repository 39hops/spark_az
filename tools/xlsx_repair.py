# ---
# jupyter:
#   jupytext:
#     formats: py:percent,ipynb
#     text_representation:
#       extension: .py
#       format_name: percent
#       format_version: '1.3'
#       jupytext_version: 1.19.3
#   kernelspec:
#     display_name: Python 3
#     language: python
#     name: python3
# ---

# %% [markdown]
# # xlsx_repair — read .xlsx files openpyxl rejects
#
# When `pd.read_excel` / `openpyxl.load_workbook` fail with
# `TypeError: expected <class 'datetime.datetime'>` (raised from
# `openpyxl/descriptors/base.py`), the workbook carries a malformed date in
# its document properties — not in any sheet. openpyxl validates those
# properties eagerly, before it reads a single cell, so one bad metadata date
# aborts the whole load even though the data is intact.
#
# Edit the Parameters cell and Run All. The bad workbook is pulled from abfss,
# its date-typed document properties are stripped, and the repaired copy is
# read back (and optionally written back to abfss). Sheet data is copied
# byte-for-byte and never touched. Needs `pandas` + `openpyxl` on the pool.

# %% [markdown]
# ## Parameters
#
# - `XLSX_IN` — abfss path to the unreadable workbook, e.g.
#   `abfss://container@account.dfs.core.windows.net/path/bad.xlsx`.
# - `XLSX_OUT` — abfss path to write the repaired workbook, or `""` to keep
#   the result local only (read-through). Choose a path that does not already
#   exist; the copy does not force-overwrite.
# - `READ_AFTER` — read the repaired workbook into pandas and preview it.
# - `PREVIEW_ROWS` — rows of the first sheet to show when `READ_AFTER`.
# - `LOCAL_DIR` — driver-local working directory for the download and rewrite.

# %% tags=["parameters"]
from __future__ import annotations

XLSX_IN: str = "abfss://container@account.dfs.core.windows.net/path/bad.xlsx"
XLSX_OUT: str = ""
READ_AFTER: bool = True
PREVIEW_ROWS: int = 5
LOCAL_DIR: str = "/tmp/xlsx_repair"

# %% [markdown]
# ## Library
# The repair is pure standard library: an `.xlsx` is a zip, so the date-typed
# `docProps/*` parts are rewritten and every other part — including all sheet
# XML — is copied through unchanged. abfss transfer uses `mssparkutils.fs.cp`;
# the read-back uses `pandas` + `openpyxl`.

# %%
import logging
import re
import zipfile
from pathlib import Path
from typing import TYPE_CHECKING, Dict, List, Tuple

if TYPE_CHECKING:
    import pandas as pd

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER: logging.Logger = logging.getLogger("xlsx_repair")

_CORE_DATE_RE: "re.Pattern[str]" = re.compile(
    r"<(dcterms:created|dcterms:modified|cp:lastPrinted)\b[^>]*>.*?</\1>",
    re.DOTALL,
)
_CUSTOM_DATE_RE: "re.Pattern[str]" = re.compile(
    r"<property\b[^>]*>\s*<vt:filetime>.*?</vt:filetime>\s*</property>",
    re.DOTALL,
)
_DOC_PROP_PARTS: Tuple[str, ...] = (
    "docProps/core.xml",
    "docProps/custom.xml",
    "docProps/app.xml",
)


def _local_path(local_dir: str, name: str) -> str:
    """Return ``local_dir/name``, creating ``local_dir`` if it is absent.

    Args:
        local_dir: Driver-local working directory.
        name: File name to place inside it.

    Returns:
        The joined path as a string.
    """
    directory: Path = Path(local_dir)
    directory.mkdir(parents=True, exist_ok=True)
    return str(directory / name)


def download(src_abfss: str, local_path: str) -> str:
    """Copy a workbook from abfss to the driver's local filesystem.

    Args:
        src_abfss: Source abfss path.
        local_path: Destination on the local filesystem; replaced if present.

    Returns:
        ``local_path``.
    """
    target: Path = Path(local_path)
    if target.exists():
        target.unlink()
    mssparkutils.fs.cp(src_abfss, f"file:{local_path}")
    return local_path


def upload(local_path: str, dst_abfss: str) -> str:
    """Copy a repaired workbook from local back to abfss.

    Args:
        local_path: Source on the local filesystem.
        dst_abfss: Destination abfss path. Choose one that does not already
            exist; this does not force-overwrite.

    Returns:
        ``dst_abfss``.
    """
    mssparkutils.fs.cp(f"file:{local_path}", dst_abfss)
    return dst_abfss


def read_doc_props(local_path: str) -> "Dict[str, str]":
    """Return the document-property XML parts of a workbook, for inspection.

    These ``docProps/*`` parts are where openpyxl's descriptor layer reads the
    workbook dates that, when malformed, raise ``TypeError: expected <class
    'datetime.datetime'>`` from ``openpyxl/descriptors/base.py`` before any
    sheet is parsed.

    Args:
        local_path: Path to the workbook on the local filesystem.

    Returns:
        A mapping of part name to decoded XML for each present part of
        ``docProps/core.xml``, ``docProps/custom.xml`` and
        ``docProps/app.xml``.

    Raises:
        zipfile.BadZipFile: ``local_path`` is not an OOXML (zip) workbook —
            e.g. a legacy ``.xls`` or a truncated file.
    """
    found: "Dict[str, str]" = {}
    with zipfile.ZipFile(local_path) as archive:
        names: List[str] = archive.namelist()
        for part in _DOC_PROP_PARTS:
            if part in names:
                found[part] = archive.read(part).decode("utf-8", "replace")
    return found


def date_fragments(xml: str) -> str:
    """Return the date-bearing fragments of a ``docProps`` XML, for logging.

    Args:
        xml: The decoded XML of a ``docProps/*`` part.

    Returns:
        The matched ``created`` / ``modified`` / ``lastPrinted`` / ``filetime``
        fragments joined by ``" | "``, or ``"(no date fields)"`` when none are
        present.
    """
    fragments: List[str] = [m.group(0) for m in _CORE_DATE_RE.finditer(xml)]
    fragments += [m.group(0) for m in _CUSTOM_DATE_RE.finditer(xml)]
    return " | ".join(fragments) if fragments else "(no date fields)"


def strip_doc_dates(src_local: str, dst_local: str) -> str:
    """Rewrite a workbook with its date-typed document properties removed.

    Deletes ``created`` / ``modified`` / ``lastPrinted`` from
    ``docProps/core.xml`` and any ``vt:filetime``-valued property from
    ``docProps/custom.xml``. Every other part — including all of
    ``xl/worksheets/*`` — is copied byte-for-byte, so no cell data changes.
    This is the minimum that lets openpyxl's eager property validation pass;
    those properties default to "absent", which is a legal state, whereas a
    patched-but-still-imperfect value would re-trigger the same error.

    Args:
        src_local: Path to the unreadable workbook on the local filesystem.
        dst_local: Path to write the repaired workbook.

    Returns:
        ``dst_local``.

    Raises:
        zipfile.BadZipFile: ``src_local`` is not an OOXML (zip) workbook.
    """
    with zipfile.ZipFile(src_local) as archive:
        names: List[str] = archive.namelist()
        payload: "Dict[str, bytes]" = {n: archive.read(n) for n in names}

    core: str = "docProps/core.xml"
    if core in payload:
        core_xml: str = payload[core].decode("utf-8")
        payload[core] = _CORE_DATE_RE.sub("", core_xml).encode("utf-8")

    custom: str = "docProps/custom.xml"
    if custom in payload:
        custom_xml: str = payload[custom].decode("utf-8")
        payload[custom] = _CUSTOM_DATE_RE.sub("", custom_xml).encode("utf-8")

    with zipfile.ZipFile(dst_local, "w", zipfile.ZIP_DEFLATED) as out:
        for name in names:
            out.writestr(name, payload[name])
    return dst_local


def read_workbook(local_path: str) -> "Dict[str, pd.DataFrame]":
    """Read every sheet of a workbook with pandas + openpyxl.

    Args:
        local_path: Path to a readable workbook on the local filesystem.

    Returns:
        A mapping of sheet name to its DataFrame.
    """
    import pandas as pd

    return pd.read_excel(local_path, sheet_name=None, engine="openpyxl")


def _repair_local(src_abfss: str, local_dir: str) -> str:
    """Download a workbook, log its date properties, and strip them locally.

    Args:
        src_abfss: abfss path to the unreadable workbook.
        local_dir: Driver-local working directory.

    Returns:
        The local path to the repaired workbook.
    """
    name: str = src_abfss.rstrip("/").rsplit("/", 1)[-1]
    raw: str = _local_path(local_dir, name)
    fixed: str = _local_path(local_dir, f"fixed_{name}")

    download(src_abfss, raw)
    props: "Dict[str, str]" = read_doc_props(raw)
    LOGGER.info("inspecting %d docProps part(s) in %s", len(props), name)
    for part, xml in props.items():
        LOGGER.info("  %s -> %s", part, date_fragments(xml))

    strip_doc_dates(raw, fixed)
    LOGGER.info("stripped date properties -> %s", fixed)
    return fixed


def repair(src_abfss: str, dst_abfss: str = "", local_dir: str = LOCAL_DIR) -> str:
    """Repair a broken workbook and optionally persist it back to abfss.

    Args:
        src_abfss: abfss path to the unreadable workbook.
        dst_abfss: abfss path to write the repaired workbook, or ``""`` to keep
            the result on the local filesystem only.
        local_dir: Driver-local working directory.

    Returns:
        ``dst_abfss`` when given, else the local path to the repaired workbook.

    Raises:
        zipfile.BadZipFile: the source is not an OOXML (zip) workbook.
    """
    fixed: str = _repair_local(src_abfss, local_dir)
    if dst_abfss:
        upload(fixed, dst_abfss)
        LOGGER.info("wrote repaired workbook to %s", dst_abfss)
        return dst_abfss
    return fixed


def repair_and_read(
    src_abfss: str,
    dst_abfss: str = "",
    local_dir: str = LOCAL_DIR,
) -> "Dict[str, pd.DataFrame]":
    """Repair a broken workbook and return its sheets as DataFrames.

    A convenience wrapper over :func:`repair` and :func:`read_workbook` for the
    common "I just need to read this file" case; when ``dst_abfss`` is given the
    repaired copy is also persisted back to abfss.

    Args:
        src_abfss: abfss path to the unreadable workbook.
        dst_abfss: Optional abfss path to persist the repaired workbook.
        local_dir: Driver-local working directory.

    Returns:
        A mapping of sheet name to DataFrame, read from the repaired workbook.

    Raises:
        zipfile.BadZipFile: the source is not an OOXML (zip) workbook.
    """
    fixed: str = _repair_local(src_abfss, local_dir)
    if dst_abfss:
        upload(fixed, dst_abfss)
        LOGGER.info("wrote repaired workbook to %s", dst_abfss)
    return read_workbook(fixed)


def preview(frame: "pd.DataFrame", rows: int) -> None:
    """Render the first ``rows`` of a frame, preferring Synapse ``display``.

    Args:
        frame: The DataFrame to show.
        rows: Number of leading rows to render.
    """
    try:
        display(frame.head(rows))
    except NameError:
        print(frame.head(rows).to_string())


# %% [markdown]
# ## Run
# `mssparkutils` is provided by Synapse; on some runtimes it must be imported
# first with `from notebookutils import mssparkutils`. If the read still fails
# after the strip, the bad date lives in a `docProps` part not covered here —
# the inspection logged above shows which one.

# %%
if READ_AFTER:
    sheets: "Dict[str, pd.DataFrame]" = repair_and_read(XLSX_IN, XLSX_OUT)
    for sheet_name, sheet_frame in sheets.items():
        LOGGER.info(
            "sheet %r: %d rows x %d cols",
            sheet_name,
            len(sheet_frame),
            sheet_frame.shape[1],
        )
    if sheets:
        preview(sheets[next(iter(sheets))], PREVIEW_ROWS)
else:
    out_path: str = repair(XLSX_IN, XLSX_OUT)
    LOGGER.info("repaired workbook at %s", out_path)
