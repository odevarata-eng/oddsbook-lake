"""Lake storage: one path builder, atomic writers, and ``_SUCCESS`` completion markers.

Every data path must be built by :func:`partition_path` so a remote (S3/fsspec) backend can be
slotted in later by changing this module only.

Layout::

    <root>/<layer>/<dataset>/<k1>=<v1>/<k2>=<v2>/<filename>
    <root>/<layer>/<dataset>/<k1>=<v1>/<k2>=<v2>/_SUCCESS.<filename>.json   (marker)

The marker starts with ``_`` (ignored by Hive-style dataset readers) and does not end in the
data file's extension, so ``**/*.parquet`` globs never pick it up. One marker per data file
lets several files share a partition directory.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path
from typing import IO, Any, Literal

import polars as pl

from lakekit.conventions import LAYERS

WriteStatus = Literal["written", "skipped"]

MARKER_PREFIX = "_SUCCESS."
MARKER_SUFFIX = ".json"


def _check_segment(kind: str, value: str) -> str:
    if not value or value in (".", "..") or "/" in value or "\\" in value or "\x00" in value:
        raise ValueError(f"invalid {kind} path segment: {value!r}")
    return value


def partition_path(
    root: str | os.PathLike[str],
    layer: str,
    dataset: str,
    /,
    filename: str | None = None,
    **parts: object,
) -> Path:
    """Build ``root/layer/dataset/k=v/.../[filename]`` (Hive-style partitions, in kwarg order).

    ``dataset`` may contain ``/`` to nest (e.g. ``"source/table"``); every segment is validated
    so no path can escape ``root``. ``filename`` cannot be used as a partition key.
    """
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}; expected one of {LAYERS}")
    path = Path(root) / layer
    for seg in dataset.split("/"):
        path = path / _check_segment("dataset", seg)
    for key, value in parts.items():
        if value is None:
            raise ValueError(f"partition {key!r} is None")
        _check_segment("partition key", key)
        if "=" in key:
            raise ValueError(f"partition key may not contain '=': {key!r}")
        path = path / _check_segment("partition", f"{key}={value}")
    if filename is not None:
        path = path / _check_segment("filename", filename)
    return path


def marker_path(path: str | os.PathLike[str]) -> Path:
    """Return the ``_SUCCESS`` marker path for data file ``path``."""
    p = Path(path)
    return p.with_name(f"{MARKER_PREFIX}{p.name}{MARKER_SUFFIX}")


def read_marker(path: str | os.PathLike[str]) -> dict[str, Any] | None:
    """Return the marker payload for ``path``, or ``None`` if absent or unreadable."""
    try:
        payload = json.loads(marker_path(path).read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError, UnicodeDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def is_done(path: str | os.PathLike[str]) -> bool:
    """True if data file ``path`` exists and has a valid completion marker."""
    payload = read_marker(path)
    return payload is not None and "row_count" in payload and Path(path).is_file()


def _atomic_write(path: Path, writer: Callable[[IO[bytes], Path], None]) -> None:
    """Write via a temp file in the same directory, fsync, then atomically rename over ``path``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as fh:
            writer(fh, tmp)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def _write_marker(path: Path, row_count: int, ingested_at_ns: int) -> None:
    payload = {"row_count": int(row_count), "ingested_at_ns": int(ingested_at_ns)}
    data = json.dumps(payload, sort_keys=True).encode("utf-8")
    _atomic_write(marker_path(path), lambda fh, _tmp: fh.write(data))


def _prepare(path: Path, overwrite: bool) -> bool:
    """Return True if the write should proceed; invalidate any old marker first."""
    if is_done(path) and not overwrite:
        return False
    # Remove the marker before touching data so a crash mid-write never looks complete.
    marker_path(path).unlink(missing_ok=True)
    return True


def write_raw_json(
    records: Any,
    path: str | os.PathLike[str],
    *,
    overwrite: bool = False,
    ingested_at_ns: int | None = None,
) -> WriteStatus:
    """Atomically write JSON-serialisable ``records`` to ``path`` and mark it complete.

    ``row_count`` in the marker is ``len(records)`` for a list, else 1.
    Returns ``"skipped"`` if already done and ``overwrite`` is False, else ``"written"``.
    """
    p = Path(path)
    if not _prepare(p, overwrite):
        return "skipped"
    data = json.dumps(records, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    _atomic_write(p, lambda fh, _tmp: fh.write(data))
    row_count = len(records) if isinstance(records, list) else 1
    _write_marker(p, row_count, ingested_at_ns if ingested_at_ns is not None else time.time_ns())
    return "written"


def read_raw_json(path: str | os.PathLike[str]) -> Any:
    """Read a JSON file written by :func:`write_raw_json`."""
    return json.loads(Path(path).read_text(encoding="utf-8"))


def delete_file(path: str | os.PathLike[str]) -> bool:
    """Remove data file ``path`` and its marker (marker first). True if anything was removed."""
    p = Path(path)
    m = marker_path(p)
    had = m.exists() or p.exists()
    m.unlink(missing_ok=True)
    p.unlink(missing_ok=True)
    return had


def parse_partitions(path: str | os.PathLike[str], base: str | os.PathLike[str]) -> dict[str, str]:
    """Hive ``k=v`` directory segments between ``base`` and ``path``'s file name, in order."""
    rel = Path(path).relative_to(base)
    parts: dict[str, str] = {}
    for seg in rel.parts[:-1]:
        if "=" not in seg:
            raise ValueError(f"{path}: path segment {seg!r} is not a k=v partition")
        k, v = seg.split("=", 1)
        parts[k] = v
    return parts


def iter_done(
    root: str | os.PathLike[str], layer: str, dataset: str, filename: str
) -> Iterator[tuple[Path, dict[str, str]]]:
    """Yield ``(path, partitions)`` for every *completed* ``filename`` under a dataset.

    Files without a valid ``_SUCCESS`` marker (in progress, or crashed mid-write) are skipped,
    so this is safe to call while another process is still writing the dataset. Ordered by path.
    """
    base = partition_path(root, layer, dataset)
    if not base.is_dir():
        return
    for p in sorted(base.rglob(filename)):
        if p.is_file() and is_done(p):
            yield p, parse_partitions(p, base)


def read_parquet_dataset(
    root: str | os.PathLike[str],
    layer: str,
    dataset: str,
    filename: str,
    *,
    partition_types: Mapping[str, pl.DataType | type[pl.DataType]] | None = None,
) -> pl.DataFrame | None:
    """Concatenate every completed ``filename`` under a dataset; ``None`` if there is none.

    Hive partition values become columns when the file does not already contain them, cast to
    ``partition_types[key]`` (default: string).
    """
    types = dict(partition_types or {})
    frames = []
    for path, parts in iter_done(root, layer, dataset, filename):
        df = pl.read_parquet(path)
        extra = [
            pl.lit(v).cast(types.get(k, pl.String), strict=True).alias(k)
            for k, v in parts.items()
            if k not in df.columns
        ]
        frames.append(df.with_columns(extra) if extra else df)
    if not frames:
        return None
    return pl.concat(frames, how="vertical")


def write_parquet(
    df: pl.DataFrame,
    path: str | os.PathLike[str],
    sort_by: str | Sequence[str] | None = None,
    *,
    overwrite: bool = False,
    ingested_at_ns: int | None = None,
    compression: Literal["zstd", "snappy", "lz4", "gzip", "uncompressed"] = "zstd",
) -> WriteStatus:
    """Atomically write ``df`` (optionally sorted by ``sort_by``) to Parquet and mark complete.

    Returns ``"skipped"`` if already done and ``overwrite`` is False, else ``"written"``.
    """
    p = Path(path)
    if not _prepare(p, overwrite):
        return "skipped"
    out = df.sort(sort_by, maintain_order=True) if sort_by else df

    def _writer(fh: IO[bytes], _tmp: Path) -> None:
        out.write_parquet(fh, compression=compression, statistics=True)

    _atomic_write(p, _writer)
    _write_marker(p, out.height, ingested_at_ns if ingested_at_ns is not None else time.time_ns())
    return "written"
