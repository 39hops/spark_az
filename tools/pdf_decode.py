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
# # pdf_decode — extract text from PDF bytes in a Binary column (pure stdlib)
#
# A SQL `BLOB` / `VARBINARY` exported to `.parquet` lands as a Spark
# `BinaryType` column: a column of raw `bytes`, one PDF per row. This tool
# parses each blob into text + a little metadata and returns a **Spark
# DataFrame**, distributing the CPU-bound parse across the pool's executors with
# a vectorized `pandas_udf`.
#
# **No external libraries.** Parsing is pure standard library (`zlib`, `base64`,
# `binascii`, `re`) — nothing to `%pip install` on the pool. `pandas` (a default
# Synapse library) is used only inside the UDF batch.
#
# **What it can and cannot do (be honest about this):**
# - **Handles:** text-based PDFs whose content streams use `FlateDecode`,
#   `ASCII85Decode`, `ASCIIHexDecode`, or `RunLengthDecode`, with standard /
#   WinAnsi font encodings.
# - **Does not:** scanned / image-only PDFs (no text to extract — needs OCR),
#   `LZWDecode` / image streams (`DCTDecode` etc.), or subsetted / CID fonts that
#   require a `/ToUnicode` map (text may come back garbled). These surface as
#   `ok = false` with the `filters` / `n_text_streams` columns showing why, not
#   as silent garbage.

# %% [markdown]
# ## Parameters
#
# - `SOURCE` — the parquet/Delta source. An `abfss://…` (or `wasbs://` / `file:`)
#   path is read with `spark.read.parquet`; anything else is treated as a
#   catalog table name and read with `spark.table`.
# - `BLOB_COL` — the `BinaryType` column holding the PDF bytes.
# - `KEEP_COLS` — identifier columns to carry through next to the decoded text
#   (e.g. a primary key); `[]` keeps every column of the source.
# - `OUTPUT` — abfss path or table name to write the decoded rows to, or `""`
#   to decode in-session only. The heavy `BLOB_COL` is dropped before writing.
# - `WRITE_FORMAT` — `"delta"` or `"parquet"` for the write.
# - `PREVIEW_ROWS` — rows to preview after decoding.

# %% tags=["parameters"]
from __future__ import annotations

from typing import List

SOURCE: str = "abfss://container@account.dfs.core.windows.net/path/pdf_table"
BLOB_COL: str = "content"
KEEP_COLS: List[str] = []
OUTPUT: str = ""
WRITE_FORMAT: str = "delta"
PREVIEW_ROWS: int = 5

# %% [markdown]
# ## Library
# The parse is a pure function on `bytes` (`extract_pdf`), wrapped in a
# `pandas_udf` so it runs on the executors over Arrow batches and the result is
# a Spark DataFrame. PySpark is imported inside the functions, so this module
# imports cleanly without Spark.

# %%
import base64
import binascii
import logging
import re
import zlib
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set, Tuple

if TYPE_CHECKING:
    import pandas as pd
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
LOGGER: logging.Logger = logging.getLogger("pdf_decode")

_PDF_MAGIC: bytes = b"%PDF-"
_SNIFF_BYTES: int = 2048

WORD_GAP_THRESHOLD: float = 100.0

RESULT_FIELDS: List[str] = [
    "ok",
    "n_pages",
    "n_chars",
    "n_text_streams",
    "filters",
    "text",
    "error",
]

_WS: bytes = b" \t\r\n\f\x00"
_DELIM: bytes = b"()<>[]{}/%"
_NUM_CHARS: bytes = b"+-.0123456789eE"
_HEX_DIGITS: bytes = b"0123456789abcdefABCDEF"
_OCTAL_LO: int = 0x30
_OCTAL_HI: int = 0x37

_BACKSLASH: int = 0x5C
_LPAREN: int = 0x28
_RPAREN: int = 0x29
_LT: int = 0x3C
_LBRACKET: int = 0x5B
_RBRACKET: int = 0x5D
_SLASH: int = 0x2F
_PERCENT: int = 0x25
_NEWLINE: int = 0x0A
_CARRIAGE: int = 0x0D

_LIT_ESCAPES: "Dict[int, int]" = {
    0x6E: 0x0A,
    0x72: 0x0D,
    0x74: 0x09,
    0x62: 0x08,
    0x66: 0x0C,
    0x28: 0x28,
    0x29: 0x29,
    0x5C: 0x5C,
}

_FILTER_RE: "re.Pattern[bytes]" = re.compile(
    rb"/(FlateDecode|LZWDecode|ASCII85Decode|ASCIIHexDecode|RunLengthDecode"
    rb"|DCTDecode|CCITTFaxDecode|JBIG2Decode|JPXDecode)\b"
)
_IMAGE_RE: "re.Pattern[bytes]" = re.compile(rb"/Subtype\s*/Image\b")
_STREAM_RE: "re.Pattern[bytes]" = re.compile(rb"(?<!end)stream(?:\r\n|\r|\n)")
_PAGE_RE: "re.Pattern[bytes]" = re.compile(rb"/Type\s*/Page(?![a-zA-Z])")
_CTRL_RE: "re.Pattern[str]" = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")
_TRAILSPACE_RE: "re.Pattern[str]" = re.compile(r"[ \t]+\n")
_MULTINEWLINE_RE: "re.Pattern[str]" = re.compile(r"\n{3,}")


def _coerce_bytes(value: Any) -> Optional[bytes]:
    """Return ``value`` as ``bytes`` regardless of the binary container.

    Arrow hands a ``BinaryType`` column to pandas as ``bytes``, but a column
    built locally (or via the RDD path) may arrive as ``bytearray`` or
    ``memoryview``. ``None`` and empty payloads return ``None``.

    Args:
        value: One cell of the binary column.

    Returns:
        The payload as ``bytes``, or ``None`` if it is null/empty.
    """
    if value is None:
        return None
    if isinstance(value, bytes):
        data = value
    elif isinstance(value, (bytearray, memoryview)):
        data = bytes(value)
    else:
        return None
    return data or None


def normalize_to_pdf_bytes(raw: Any) -> Optional[bytes]:
    """Return the raw PDF bytes from a blob, unwrapping common encodings.

    A ``BLOB`` reaches a parquet ``BinaryType`` column intact in the common
    case, so the bytes already start with the ``%PDF-`` header (possibly after
    a few bytes of leading junk, which is stripped). But some ingestion
    pipelines store the PDF *encoded* — base64 text cast to binary, or a
    ``0x…`` hex string — and this normalizes those back to the real PDF bytes
    by sniffing for the header after each candidate decode.

    This is the one step that depends on how *your* pipeline produced the
    column. The three paths below (raw / base64 / hex) cover what is normally
    seen; if your blobs are wrapped differently, this is the function to adapt.

    Args:
        raw: One cell of the binary column.

    Returns:
        Bytes beginning at the ``%PDF-`` header, or ``None`` when no PDF can be
        recovered (caller records that as a per-row failure).
    """
    data: Optional[bytes] = _coerce_bytes(raw)
    if data is None:
        return None

    head: int = data[:_SNIFF_BYTES].find(_PDF_MAGIC)
    if head != -1:
        return data[head:]

    stripped: bytes = data.strip()
    try:
        decoded: bytes = base64.b64decode(stripped, validate=True)
    except (binascii.Error, ValueError):
        decoded = b""
    if decoded[:_SNIFF_BYTES].find(_PDF_MAGIC) != -1:
        return decoded[decoded.find(_PDF_MAGIC):]

    hex_src: bytes = stripped[2:] if stripped[:2] in (b"0x", b"0X") else stripped
    try:
        unhexed: bytes = binascii.unhexlify(hex_src)
    except (binascii.Error, ValueError):
        unhexed = b""
    if unhexed[:_SNIFF_BYTES].find(_PDF_MAGIC) != -1:
        return unhexed[unhexed.find(_PDF_MAGIC):]

    return None


def _flate(data: bytes) -> Optional[bytes]:
    """Inflate a ``/FlateDecode`` stream with stdlib ``zlib``.

    Tries zlib-wrapped, raw-deflate, and auto-detected windows so a stream
    missing its zlib header still inflates.

    Args:
        data: The raw stream bytes.

    Returns:
        The inflated bytes, or ``None`` if none of the window sizes work.
    """
    for wbits in (15, -15, 47):
        try:
            return zlib.decompress(data, wbits)
        except Exception:
            continue
    return None


def _ascii85(data: bytes) -> Optional[bytes]:
    """Decode a ``/ASCII85Decode`` stream with stdlib ``base64``.

    Args:
        data: The raw stream bytes (optionally ``<~``-framed, ``~>``-terminated).

    Returns:
        The decoded bytes, or ``None`` on malformed input.
    """
    body: bytes = data.strip()
    if body.startswith(b"<~"):
        body = body[2:]
    end: int = body.find(b"~>")
    if end != -1:
        body = body[:end]
    try:
        return base64.a85decode(body, adobe=False)
    except Exception:
        return None


def _asciihex(data: bytes) -> Optional[bytes]:
    """Decode a ``/ASCIIHexDecode`` stream with stdlib ``binascii``.

    Args:
        data: The raw stream bytes (``>``-terminated, whitespace allowed).

    Returns:
        The decoded bytes, or ``None`` on malformed input.
    """
    end: int = data.find(b">")
    body: bytes = data if end == -1 else data[:end]
    return _hex_to_bytes(body)


def _runlength(data: bytes) -> bytes:
    """Decode a ``/RunLengthDecode`` stream (PDF spec 7.4.5).

    Args:
        data: The raw stream bytes.

    Returns:
        The decoded bytes (stops at the EOD length byte ``128``).
    """
    out = bytearray()
    i: int = 0
    n: int = len(data)
    while i < n:
        length: int = data[i]
        i += 1
        if length == 128:
            break
        if length < 128:
            out += data[i:i + length + 1]
            i += length + 1
        else:
            if i < n:
                out += bytes([data[i]]) * (257 - length)
                i += 1
    return bytes(out)


_FILTER_FUNCS = {
    "FlateDecode": _flate,
    "ASCII85Decode": _ascii85,
    "ASCIIHexDecode": _asciihex,
    "RunLengthDecode": _runlength,
}
SUPPORTED_FILTERS: "Set[str]" = set(_FILTER_FUNCS)


def _decode_stream(data: bytes, filters: "List[str]") -> Optional[bytes]:
    """Apply a stream's filter chain in order, using only stdlib decoders.

    Args:
        data: The raw stream bytes.
        filters: Filter names in application order (from ``/Filter``).

    Returns:
        The fully decoded bytes, or ``None`` if any filter is unsupported
        (e.g. ``LZWDecode``, image codecs) or fails — the caller skips it and
        the unsupported name is still reported in the diagnostics.
    """
    try:
        for name in filters:
            func = _FILTER_FUNCS.get(name)
            if func is None:
                return None
            result = func(data)
            if result is None:
                return None
            data = result
        return data
    except Exception:
        return None


def _iter_streams(pdf: bytes) -> "List[Tuple[bytes, List[str], bool]]":
    """Scan a PDF for every ``stream … endstream`` object, linearly.

    Does not parse the cross-reference table, so it also handles PDFs whose
    xref is broken. For each stream it reads the ``/Filter`` order and whether
    the object is an image from the bytes between ``obj`` and ``stream``.

    Args:
        pdf: The whole PDF byte string.

    Returns:
        One ``(raw_stream, filters, is_image)`` tuple per stream object.
    """
    streams: "List[Tuple[bytes, List[str], bool]]" = []
    for match in _STREAM_RE.finditer(pdf):
        start: int = match.end()
        end: int = pdf.find(b"endstream", start)
        if end == -1:
            continue
        data: bytes = pdf[start:end]
        if data.endswith(b"\r\n"):
            data = data[:-2]
        elif data[-1:] in (b"\n", b"\r"):
            data = data[:-1]

        obj_start: int = pdf.rfind(b"obj", 0, match.start())
        window: bytes = (
            pdf[obj_start:match.start()]
            if obj_start != -1
            else pdf[max(0, match.start() - 800):match.start()]
        )
        filters: "List[str]" = [f.decode("ascii") for f in _FILTER_RE.findall(window)]
        is_image: bool = _IMAGE_RE.search(window) is not None
        streams.append((data, filters, is_image))
    return streams


def _read_literal_string(data: bytes, i: int) -> "Tuple[bytes, int]":
    """Read a PDF literal string body starting just after the opening ``(``.

    Handles nested parentheses, the standard backslash escapes, octal escapes,
    and line-continuation backslashes.

    Args:
        data: The content-stream bytes.
        i: Index of the first byte after ``(``.

    Returns:
        The decoded string bytes and the index just past the closing ``)``.
    """
    out = bytearray()
    depth: int = 1
    n: int = len(data)
    while i < n:
        c: int = data[i]
        if c == _BACKSLASH:
            i += 1
            if i >= n:
                break
            nxt: int = data[i]
            if _OCTAL_LO <= nxt <= _OCTAL_HI:
                digits = bytearray()
                while i < n and len(digits) < 3 and _OCTAL_LO <= data[i] <= _OCTAL_HI:
                    digits.append(data[i])
                    i += 1
                out.append(int(bytes(digits), 8) & 0xFF)
            elif nxt in _LIT_ESCAPES:
                out.append(_LIT_ESCAPES[nxt])
                i += 1
            elif nxt == _NEWLINE:
                i += 1
            elif nxt == _CARRIAGE:
                i += 1
                if i < n and data[i] == _NEWLINE:
                    i += 1
            else:
                out.append(nxt)
                i += 1
        elif c == _LPAREN:
            depth += 1
            out.append(c)
            i += 1
        elif c == _RPAREN:
            depth -= 1
            if depth == 0:
                return bytes(out), i + 1
            out.append(c)
            i += 1
        else:
            out.append(c)
            i += 1
    return bytes(out), i


def _hex_to_bytes(body: bytes) -> bytes:
    """Decode a hex string body, ignoring whitespace and padding odd length.

    Args:
        body: The bytes between ``<`` and ``>`` (or an ASCIIHex stream body).

    Returns:
        The decoded bytes (empty on malformed input).
    """
    hexed = bytes(b for b in body if b in _HEX_DIGITS)
    if len(hexed) % 2 == 1:
        hexed += b"0"
    try:
        return binascii.unhexlify(hexed)
    except (binascii.Error, ValueError):
        return b""


def _skip_dict(data: bytes, i: int) -> int:
    """Return the index just past the ``>>`` matching the ``<<`` at ``i``.

    Used to step over inline dictionaries (e.g. ``BDC`` property lists) in a
    content stream without treating their contents as text.

    Args:
        data: The content-stream bytes.
        i: Index of the first ``<`` of ``<<``.

    Returns:
        The index after the matching ``>>``, or ``len(data)`` if unbalanced.
    """
    depth: int = 0
    n: int = len(data)
    while i < n - 1:
        pair = data[i:i + 2]
        if pair == b"<<":
            depth += 1
            i += 2
        elif pair == b">>":
            depth -= 1
            i += 2
            if depth == 0:
                return i
        else:
            i += 1
    return n


def _read_array(data: bytes, i: int) -> "Tuple[List[Tuple[str, Any]], int]":
    """Read a ``[ … ]`` array of strings and numbers (the operand of ``TJ``).

    Args:
        data: The content-stream bytes.
        i: Index of the first byte after ``[``.

    Returns:
        A list of ``("s", bytes)`` / ``("f", num_bytes)`` items and the index
        just past the closing ``]``.
    """
    items: "List[Tuple[str, Any]]" = []
    n: int = len(data)
    while i < n:
        c: int = data[i]
        if c in _WS:
            i += 1
        elif c == _LPAREN:
            s, i = _read_literal_string(data, i + 1)
            items.append(("s", s))
        elif c == _LT:
            j = data.find(b">", i + 1)
            if j == -1:
                break
            items.append(("s", _hex_to_bytes(data[i + 1:j])))
            i = j + 1
        elif c == _RBRACKET:
            return items, i + 1
        elif c in _NUM_CHARS:
            j = i
            while j < n and data[j] in _NUM_CHARS:
                j += 1
            items.append(("f", data[i:j]))
            i = j
        else:
            i += 1
    return items, i


def _decode_pdf_bytes(raw: bytes) -> str:
    """Decode show-text bytes to a string (best effort for standard fonts).

    Latin-1 maps every byte to a code point without error and is correct for
    the ASCII range of WinAnsi / Standard encodings. Subsetted or CID fonts
    that need a ``/ToUnicode`` map are not resolved here.

    Args:
        raw: The raw bytes of one PDF string operand.

    Returns:
        The decoded text.
    """
    return raw.decode("latin-1", "replace")


def _tj_to_text(items: "List[Tuple[str, Any]]", gap: float) -> str:
    """Join a ``TJ`` array's strings, inserting spaces at wide negative gaps.

    In a ``TJ`` array a number shifts the next glyph; a sufficiently large
    negative shift is the inter-word space the PDF omitted from the string.

    Args:
        items: The array items from :func:`_read_array`.
        gap: Minimum negative shift (thousandths of text space) that counts as
            a word space; tune via :data:`WORD_GAP_THRESHOLD`.

    Returns:
        The reconstructed text for the array.
    """
    parts: "List[str]" = []
    for kind, val in items:
        if kind == "s":
            parts.append(_decode_pdf_bytes(val))
        else:
            try:
                num = float(val)
            except (ValueError, TypeError):
                num = 0.0
            if num <= -gap:
                parts.append(" ")
    return "".join(parts)


def _last(operands: "List[Tuple[str, Any]]", kind: str) -> Any:
    """Return the most recent operand of a given kind, or ``None``."""
    for k, v in reversed(operands):
        if k == kind:
            return v
    return None


def _apply_text_operator(
    op: bytes,
    operands: "List[Tuple[str, Any]]",
    out: "List[str]",
    gap: float,
) -> None:
    """Emit text for a show-text operator, or a newline for a line move.

    Args:
        op: The operator token.
        operands: The operands accumulated since the previous operator.
        out: The output text fragments, appended to in place.
        gap: Word-gap threshold passed through to :func:`_tj_to_text`.
    """
    if op == b"Tj":
        s = _last(operands, "s")
        if s is not None:
            out.append(_decode_pdf_bytes(s))
    elif op == b"TJ":
        items = _last(operands, "a")
        if items is not None:
            out.append(_tj_to_text(items, gap))
    elif op in (b"'", b'"'):
        out.append("\n")
        s = _last(operands, "s")
        if s is not None:
            out.append(_decode_pdf_bytes(s))
    elif op in (b"Td", b"TD", b"T*"):
        out.append("\n")


def _content_to_text(content: bytes, gap: float = WORD_GAP_THRESHOLD) -> str:
    """Walk a decoded content stream and pull out the shown text.

    A single-pass tokenizer: it recognizes literal/hex strings, arrays,
    names, numbers, inline dictionaries, and comments, accumulating operands
    until an operator fires. ``Tj`` / ``TJ`` / ``'`` / ``"`` emit text;
    ``Td`` / ``TD`` / ``T*`` emit a newline.

    Args:
        content: The decoded content-stream bytes.
        gap: Word-gap threshold for ``TJ`` arrays.

    Returns:
        The cleaned extracted text for this stream.
    """
    out: "List[str]" = []
    operands: "List[Tuple[str, Any]]" = []
    i: int = 0
    n: int = len(content)
    while i < n:
        c: int = content[i]
        if c in _WS:
            i += 1
            continue
        if c == _LPAREN:
            s, i = _read_literal_string(content, i + 1)
            operands.append(("s", s))
            continue
        if c == _LT:
            if content[i + 1:i + 2] == b"<":
                i = _skip_dict(content, i)
                operands = []
                continue
            j = content.find(b">", i + 1)
            if j == -1:
                break
            operands.append(("s", _hex_to_bytes(content[i + 1:j])))
            i = j + 1
            continue
        if c == _LBRACKET:
            items, i = _read_array(content, i + 1)
            operands.append(("a", items))
            continue
        if c == _RBRACKET:
            i += 1
            continue
        if c == _PERCENT:
            eol = content.find(b"\n", i)
            i = eol + 1 if eol != -1 else n
            continue
        if c == _SLASH:
            j = i + 1
            while j < n and content[j] not in _WS and content[j] not in _DELIM:
                j += 1
            operands.append(("n", content[i:j]))
            i = j
            continue
        if c in _NUM_CHARS:
            j = i
            while j < n and content[j] in _NUM_CHARS:
                j += 1
            operands.append(("f", content[i:j]))
            i = j
            continue
        j = i
        while j < n and content[j] not in _WS and content[j] not in _DELIM:
            j += 1
        op = content[i:j]
        i = j if j > i else i + 1
        _apply_text_operator(op, operands, out, gap)
        operands = []
    return _cleanup_text("".join(out))


def _cleanup_text(text: str) -> str:
    """Normalize whitespace and strip control characters from extracted text.

    Args:
        text: Raw concatenated text.

    Returns:
        Text with normalized newlines, no control bytes, trimmed line-trailing
        whitespace, and runs of blank lines collapsed.
    """
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = _CTRL_RE.sub("", text)
    text = _TRAILSPACE_RE.sub("\n", text)
    text = _MULTINEWLINE_RE.sub("\n\n", text)
    return text.strip()


def pdf_to_text(data: bytes) -> "Dict[str, Any]":
    """Extract text and diagnostics from PDF bytes using only the stdlib.

    Decodes every non-image stream whose filters are supported, keeps those
    that contain text operators, and concatenates their extracted text.

    Args:
        data: The PDF bytes (already past the ``%PDF-`` header).

    Returns:
        A dict with ``text`` (str), ``n_pages`` (int, counted from
        ``/Type /Page``), ``n_text_streams`` (int), and ``filters`` (sorted
        list of every filter name seen, supported or not).
    """
    chunks: "List[str]" = []
    filters_seen: "Set[str]" = set()
    n_text: int = 0
    for raw, filters, is_image in _iter_streams(data):
        filters_seen.update(filters)
        if is_image:
            continue
        decoded = _decode_stream(raw, filters)
        if decoded is None:
            continue
        if b"Tj" in decoded or b"TJ" in decoded or b"BT" in decoded:
            n_text += 1
            chunks.append(_content_to_text(decoded))
    text: str = _cleanup_text("\n".join(chunk for chunk in chunks if chunk))
    n_pages: int = len(_PAGE_RE.findall(data))
    return {
        "text": text,
        "n_pages": n_pages,
        "n_text_streams": n_text,
        "filters": sorted(filters_seen),
    }


def _empty_result() -> "Dict[str, Any]":
    """Return a result dict with every field at its failure default."""
    return {
        "ok": False,
        "n_pages": 0,
        "n_chars": 0,
        "n_text_streams": 0,
        "filters": "",
        "text": None,
        "error": "",
    }


def extract_pdf(raw: Any) -> "Dict[str, Any]":
    """Parse one PDF blob into text + diagnostics, pure stdlib, never raising.

    Normalizes the bytes, runs :func:`pdf_to_text`, and shapes the result to
    :data:`RESULT_FIELDS`. Every failure mode — null cell, unrecognized bytes,
    unsupported filter, image-only/scanned page, corrupt PDF — returns
    ``ok=False`` with a populated ``error`` rather than raising, so a single
    bad row never fails the whole Spark task.

    Args:
        raw: One cell of the binary column (``bytes``/``bytearray``/``None``).

    Returns:
        A dict with keys :data:`RESULT_FIELDS`: ``ok`` (bool), ``n_pages``
        (int), ``n_chars`` (int), ``n_text_streams`` (int), ``filters`` (str),
        ``text`` (str|None), ``error`` (str).
    """
    result: "Dict[str, Any]" = _empty_result()

    data: Optional[bytes] = normalize_to_pdf_bytes(raw)
    if data is None:
        result["error"] = "null or no %PDF- header (not a PDF, or unknown encoding)"
        return result

    try:
        info = pdf_to_text(data)
        text: str = info["text"]
        result["n_pages"] = int(info["n_pages"])
        result["n_text_streams"] = int(info["n_text_streams"])
        result["filters"] = ",".join(info["filters"])
        result["text"] = text
        result["n_chars"] = len(text)
        result["ok"] = info["n_text_streams"] > 0 and len(text.strip()) > 0
        if not result["ok"] and not result["error"]:
            result["error"] = (
                "no extractable text (image-only/scanned, unsupported filter "
                "such as LZW/DCT, or non-standard font encoding)"
            )
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"

    return result


def result_schema() -> "StructType":
    """Return the Spark ``StructType`` produced by :func:`extract_pdf`.

    Returns:
        A ``StructType`` whose field order matches :data:`RESULT_FIELDS`.
    """
    from pyspark.sql.types import (
        BooleanType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("ok", BooleanType(), False),
            StructField("n_pages", IntegerType(), False),
            StructField("n_chars", IntegerType(), False),
            StructField("n_text_streams", IntegerType(), False),
            StructField("filters", StringType(), True),
            StructField("text", StringType(), True),
            StructField("error", StringType(), True),
        ]
    )


def decode_udf() -> Any:
    """Build the vectorized UDF that decodes a binary column to a struct.

    A scalar ``pandas_udf`` (Series of ``bytes`` to a struct DataFrame) so the
    parse runs distributed on the executors, not on the driver, and the result
    is a Spark struct column.

    Returns:
        A ``pandas_udf`` callable; apply it to the binary column.
    """
    import pandas as pd
    from pyspark.sql.functions import pandas_udf

    schema: "StructType" = result_schema()

    def _decode(blobs):
        records: "List[Dict[str, Any]]" = [extract_pdf(blob) for blob in blobs]
        return pd.DataFrame(records, columns=RESULT_FIELDS)

    _decode.__annotations__ = {"blobs": pd.Series, "return": pd.DataFrame}
    return pandas_udf(schema)(_decode)


def read_source(
    spark: "SparkSession",
    source: str,
    blob_col: str,
    keep_cols: "List[str]",
) -> "DataFrame":
    """Read the parquet/Delta source and project to the columns of interest.

    Args:
        spark: Active SparkSession.
        source: An ``abfss``/``wasbs``/``file`` path (read as parquet) or a
            catalog table name (read with ``spark.table``).
        blob_col: The binary column; always retained.
        keep_cols: Identifier columns to keep alongside it; empty keeps all.

    Returns:
        The source DataFrame, projected when ``keep_cols`` is given.

    Raises:
        ValueError: ``blob_col`` (or a name in ``keep_cols``) is not present.
    """
    schemes = ("abfss://", "wasbs://", "wasb://", "file:", "/")
    if source.startswith(schemes):
        df = spark.read.parquet(source)
    else:
        df = spark.table(source)

    if blob_col not in df.columns:
        raise ValueError(f"{blob_col!r} not in source columns: {df.columns}")

    if keep_cols:
        missing = [c for c in keep_cols if c not in df.columns]
        if missing:
            raise ValueError(f"KEEP_COLS not in source: {missing}")
        df = df.select(*keep_cols, blob_col)
    return df


def decode_pdf_column(
    df: "DataFrame",
    blob_col: str = BLOB_COL,
    out_col: str = "pdf",
) -> "DataFrame":
    """Attach a decoded struct column produced from the binary column.

    Adds one struct column ``out_col`` with the fields of :func:`extract_pdf`.
    The original frame (including ``blob_col``) is untouched; flatten with
    :func:`flatten_result` or ``df.select("pdf.*")`` when you want flat columns.

    Args:
        df: The source DataFrame.
        blob_col: The binary column to decode.
        out_col: Name for the added struct column.

    Returns:
        ``df`` with the added struct column.
    """
    from pyspark.sql import functions as F

    return df.withColumn(out_col, decode_udf()(F.col(blob_col)))


def flatten_result(
    df: "DataFrame",
    out_col: str = "pdf",
    drop_cols: "Optional[List[str]]" = None,
) -> "DataFrame":
    """Lift the decoded struct's fields to top-level columns.

    Args:
        df: Output of :func:`decode_pdf_column`.
        out_col: The struct column to flatten.
        drop_cols: Columns to drop from the result (typically the heavy binary
            column), in addition to the struct column itself.

    Returns:
        A flat DataFrame: the kept input columns plus :data:`RESULT_FIELDS`.
    """
    from pyspark.sql import functions as F

    drop: "List[str]" = list(drop_cols or [])
    base = [c for c in df.columns if c not in drop and c != out_col]
    fields = [F.col(f"{out_col}.{name}").alias(name) for name in RESULT_FIELDS]
    return df.select(*[F.col(c) for c in base], *fields)


def decode_source(
    spark: "SparkSession",
    source: str = SOURCE,
    blob_col: str = BLOB_COL,
    keep_cols: "List[str]" = KEEP_COLS,
) -> "DataFrame":
    """Read a source and return its rows with decoded PDF columns, flattened.

    The end-to-end one-liner: read the parquet/Delta source, decode every PDF
    blob on the executors, and return a flat **Spark DataFrame** of the kept
    columns plus :data:`RESULT_FIELDS`. The binary column is dropped.

    Args:
        spark: Active SparkSession.
        source: Parquet/Delta path or catalog table name.
        blob_col: The binary column holding the PDF bytes.
        keep_cols: Identifier columns to carry through; empty keeps all.

    Returns:
        The flattened decoded Spark DataFrame.
    """
    df = read_source(spark, source, blob_col, keep_cols)
    decoded = decode_pdf_column(df, blob_col=blob_col, out_col="pdf")
    return flatten_result(decoded, out_col="pdf", drop_cols=[blob_col])


def decode_pdfs_local(
    df: "DataFrame",
    blob_col: str = BLOB_COL,
    limit: int = 20,
) -> "pd.DataFrame":
    """Decode a small sample on the driver — a quick check, not a batch path.

    Pulls up to ``limit`` blobs to the driver and parses them in-process. Use
    it to sanity-check a few rows; for the full table use :func:`decode_source`
    so the parse stays distributed.

    Args:
        df: A DataFrame with the binary column.
        blob_col: The binary column to decode.
        limit: Maximum number of rows to pull.

    Returns:
        A pandas DataFrame with columns :data:`RESULT_FIELDS`.
    """
    import pandas as pd

    sample = df.select(blob_col).limit(limit).toPandas()
    records = [extract_pdf(blob) for blob in sample[blob_col]]
    return pd.DataFrame(records, columns=RESULT_FIELDS)


def write_output(df: "DataFrame", output: str, write_format: str) -> str:
    """Write the decoded rows to abfss or a catalog table.

    Args:
        df: The flattened decoded DataFrame.
        output: An ``abfss``/``wasbs``/``file`` path (saved by path) or a
            catalog table name (``saveAsTable``).
        write_format: ``"delta"`` or ``"parquet"``.

    Returns:
        ``output``.
    """
    writer = df.write.format(write_format).mode("overwrite")
    schemes = ("abfss://", "wasbs://", "wasb://", "file:", "/")
    if output.startswith(schemes):
        writer.save(output)
    else:
        writer.saveAsTable(output)
    LOGGER.info("wrote decoded rows to %s (%s)", output, write_format)
    return output


def preview(df: "DataFrame", rows: int) -> None:
    """Render the first ``rows``, preferring Synapse ``display``.

    Args:
        df: The DataFrame to show.
        rows: Number of leading rows to render.
    """
    try:
        display(df.limit(rows))
    except NameError:
        df.show(rows, truncate=120)


# %% [markdown]
# ## Run
# `spark` is provided by Synapse. No `%pip install` is needed — the parser is
# pure standard library. Arrow speeds the executor↔Python transfer of the
# binary input and the struct output. Triage failures with the diagnostics:
# `decoded.filter("not ok").select("filters", "n_text_streams", "error")`.

# %%
spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
spark.conf.set("spark.sql.execution.arrow.pyspark.fallback.enabled", "true")

decoded: "DataFrame" = decode_source(spark, SOURCE, BLOB_COL, KEEP_COLS)

if OUTPUT:
    write_output(decoded, OUTPUT, WRITE_FORMAT)

preview(decoded, PREVIEW_ROWS)
