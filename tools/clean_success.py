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
# # clean_success — remove `_SUCCESS` markers from parquet output dirs
#
# Recursively walks every path in `CONTAINER_PATHS`, finds Spark `_SUCCESS`
# marker files, and deletes the ones that belong to a parquet output — a
# directory whose subtree contains `.parquet` (so a partitioned write, whose
# `_SUCCESS` sits at the root while the `part-*.parquet` live under `dt=…/`
# children, is matched correctly).
#
# **Dry run by default**: the first Run lists what it would delete and changes
# nothing. Set `DRY_RUN = False` and re-run to actually remove the files —
# deletion on abfss is irreversible.

# %% [markdown]
# ## Parameters
#
# - `CONTAINER_PATHS` — abfss roots to walk, e.g.
#   `abfss://container@account.dfs.core.windows.net/curated`.
# - `PARQUET_ONLY` — when `True`, only delete a `_SUCCESS` whose directory
#   subtree contains `.parquet` (skips markers over csv/json/other output).
#   When `False`, delete every marker found.
# - `MARKER_NAMES` — exact file names treated as markers (default `_SUCCESS`).
# - `DRY_RUN` — `True` lists what would be deleted and deletes nothing; set
#   `False` to actually remove the files.
# - `MAX_WORKERS` — thread-pool size for the concurrent walk and deletes.

# %% tags=["parameters"]
from __future__ import annotations

from typing import List

CONTAINER_PATHS: List[str] = [
    "abfss://container@account.dfs.core.windows.net/path/one",
    "abfss://container@account.dfs.core.windows.net/path/two",
]
PARQUET_ONLY: bool = True
MARKER_NAMES: List[str] = ["_SUCCESS"]
DRY_RUN: bool = True
MAX_WORKERS: int = 16

# %% [markdown]
# ## Library
# A concurrent, level-by-level walk over `mssparkutils.fs.ls` collects the
# markers and the dirs that hold parquet; the markers whose subtree has parquet
# are then deleted in parallel with `mssparkutils.fs.rm`.

# %%
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Optional, Set, Tuple

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER: logging.Logger = logging.getLogger("clean_success")


def list_dir(path: str) -> Tuple[str, Optional[str], bool, List[str]]:
    """List one directory and classify its entries.

    Args:
        path: The directory to list.

    Returns:
        ``(path, marker_path, has_parquet, subdirs)`` — ``marker_path`` is the
        full path of a marker file in this directory or ``None``;
        ``has_parquet`` is whether the directory directly holds a ``.parquet``
        file. On an ``ls`` error a warning is logged and an empty result
        returned, so one bad directory never aborts the walk.
    """
    try:
        entries = mssparkutils.fs.ls(path)
    except Exception as exc:
        LOGGER.warning("ls failed for %s: %s", path, exc)
        return path, None, False, []

    marker: Optional[str] = None
    has_parquet: bool = False
    subdirs: List[str] = []
    for entry in entries:
        if entry.isDir:
            subdirs.append(entry.path.rstrip("/"))
        elif entry.name in MARKER_NAMES:
            marker = entry.path
        elif entry.name.lower().endswith(".parquet"):
            has_parquet = True
    return path, marker, has_parquet, subdirs


def walk(roots: List[str]) -> Tuple[List[Tuple[str, str]], Set[str]]:
    """Concurrently walk every directory under ``roots``, one BFS level at a time.

    Args:
        roots: Directory roots to walk.

    Returns:
        ``(markers, parquet_dirs)`` — ``markers`` is a list of
        ``(directory, marker_path)`` pairs; ``parquet_dirs`` is the set of
        directories that directly contain a ``.parquet`` file.
    """
    markers: List[Tuple[str, str]] = []
    parquet_dirs: Set[str] = set()
    frontier: List[str] = [root.rstrip("/") for root in roots]
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        while frontier:
            next_frontier: List[str] = []
            for path, marker, has_parquet, subdirs in pool.map(list_dir, frontier):
                if marker is not None:
                    markers.append((path, marker))
                if has_parquet:
                    parquet_dirs.add(path)
                next_frontier.extend(subdirs)
            frontier = next_frontier
    return markers, parquet_dirs


def subtree_has_parquet(directory: str, parquet_dirs: Set[str]) -> bool:
    """Whether any parquet file lives in ``directory`` or below it.

    Args:
        directory: A directory holding a ``_SUCCESS`` marker.
        parquet_dirs: Directories that directly contain parquet.

    Returns:
        ``True`` if ``directory`` itself or any descendant holds parquet, so a
        partitioned output (marker at the root, parquet in ``dt=…/`` children)
        is matched.
    """
    return any(d == directory or d.startswith(directory + "/") for d in parquet_dirs)


def clean(paths: List[str]) -> List[str]:
    """Walk ``paths`` and remove parquet ``_SUCCESS`` markers.

    Selects the markers (only those whose subtree has parquet when
    ``PARQUET_ONLY``) and deletes them concurrently with ``mssparkutils.fs.rm``
    — unless ``DRY_RUN``, which only logs what it would delete.

    Args:
        paths: abfss roots to walk.

    Returns:
        The marker paths deleted (or, under a dry run, that would be deleted),
        sorted.
    """
    markers, parquet_dirs = walk(paths)
    to_delete: List[str] = sorted(
        marker
        for directory, marker in markers
        if not PARQUET_ONLY or subtree_has_parquet(directory, parquet_dirs)
    )
    LOGGER.info(
        "%d marker(s) found, %d selected%s",
        len(markers),
        len(to_delete),
        " (DRY RUN)" if DRY_RUN else "",
    )

    if DRY_RUN:
        for path in to_delete:
            LOGGER.info("[DRY RUN] would delete: %s", path)
        return to_delete

    deleted: List[str] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(mssparkutils.fs.rm, path, False): path for path in to_delete}
        for future in as_completed(futures):
            path = futures[future]
            try:
                future.result()
                deleted.append(path)
                LOGGER.info("deleted: %s", path)
            except Exception as exc:
                LOGGER.warning("delete failed for %s: %s", path, exc)
    LOGGER.info("deleted %d/%d marker(s)", len(deleted), len(to_delete))
    return sorted(deleted)


# %% [markdown]
# ## Run
# `mssparkutils` is provided by Synapse; on some runtimes import it first with
# `from notebookutils import mssparkutils`. Review the dry-run output, then set
# `DRY_RUN = False` and re-run to delete.

# %%
from notebookutils import mssparkutils

removed = clean(CONTAINER_PATHS)
print(f"{'would delete' if DRY_RUN else 'deleted'} {len(removed)} marker(s)")
