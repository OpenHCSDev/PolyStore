"""Shared Java Bio-Formats bridge for metadata discovery and plane loading."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass, field
import os
from pathlib import Path
from threading import Lock
from typing import Any

import numpy as np

from polystore.backend_registry import register_cleanup_callback
from polystore.base import (
    ImageSamplingRequest,
    ImageSamplingResult,
    ImageSamplingStatisticsScope,
)
from polystore.imagej_runtime import FIJI_IMAGEJ_RUNTIME
from polystore.formats import FileFormatDependency


class BioFormatsJavaUnavailableError(RuntimeError):
    """Raised when the Java Bio-Formats runtime cannot be initialized."""


@dataclass(frozen=True, slots=True)
class _BioFormatsContainerKey:
    """On-disk container identity used to reuse and invalidate idle Java readers."""

    resolved_path: Path
    mtime_ns: int
    size: int

    @classmethod
    def for_path(cls, source_path: str | Path) -> _BioFormatsContainerKey | None:
        resolved = Path(source_path).resolve()
        try:
            stat = os.stat(resolved)
        except OSError:
            return None
        return cls(resolved_path=resolved, mtime_ns=stat.st_mtime_ns, size=stat.st_size)


@dataclass(frozen=True, slots=True)
class _PooledReaderEntry:
    """One idle Java reader and its parsed OME metadata store."""

    reader: Any
    metadata: Any


class _BioFormatsReaderPool:
    """Bounded, thread-safe LRU pool of idle Bio-Formats readers per container stamp."""

    def __init__(self, *, max_idle: int = 8) -> None:
        self._lock = Lock()
        self._max_idle = max_idle
        self._idle: OrderedDict[_BioFormatsContainerKey, list[_PooledReaderEntry]] = (
            OrderedDict()
        )
        self._idle_count = 0

    def acquire(self, key: _BioFormatsContainerKey) -> _PooledReaderEntry | None:
        stale: list[_PooledReaderEntry] = []
        with self._lock:
            stale.extend(self._pop_stale_locked(key))
            bucket = self._idle.get(key)
            if not bucket:
                entry = None
            else:
                entry = bucket.pop()
                self._idle_count -= 1
                if bucket:
                    self._idle.move_to_end(key)
                else:
                    del self._idle[key]
        for obsolete in stale:
            obsolete.reader.close()
        return entry

    def release(
        self,
        key: _BioFormatsContainerKey,
        entry: _PooledReaderEntry,
    ) -> list[_PooledReaderEntry]:
        evicted: list[_PooledReaderEntry] = []
        with self._lock:
            evicted.extend(self._pop_stale_locked(key))
            bucket = self._idle.setdefault(key, [])
            bucket.append(entry)
            self._idle_count += 1
            self._idle.move_to_end(key)
            while self._idle_count > self._max_idle and self._idle:
                oldest_key, oldest_bucket = next(iter(self._idle.items()))
                evicted.append(oldest_bucket.pop(0))
                self._idle_count -= 1
                if not oldest_bucket:
                    del self._idle[oldest_key]
        return evicted

    def close_all(self) -> None:
        with self._lock:
            entries = [entry for bucket in self._idle.values() for entry in bucket]
            self._idle.clear()
            self._idle_count = 0
        for entry in entries:
            entry.reader.close()

    def _pop_stale_locked(
        self,
        current_key: _BioFormatsContainerKey,
    ) -> list[_PooledReaderEntry]:
        stale_keys = [
            key
            for key in self._idle
            if key.resolved_path == current_key.resolved_path and key != current_key
        ]
        stale: list[_PooledReaderEntry] = []
        for stale_key in stale_keys:
            bucket = self._idle.pop(stale_key)
            self._idle_count -= len(bucket)
            stale.extend(bucket)
        return stale


@dataclass(slots=True)
class BioFormatsOpenedReader(AbstractContextManager["BioFormatsOpenedReader"]):
    """Lease one container's Java reader, OME metadata, and plane decoding."""

    reader: Any
    metadata: Any
    context: BioFormatsJavaContext
    _release_callback: Callable[[bool], None] = field(repr=False)
    _released: bool = field(default=False, init=False, repr=False)

    def _finish(self, *, discard: bool) -> None:
        if self._released:
            return
        self._released = True
        self._release_callback(discard)

    def close(self) -> None:
        self._finish(discard=False)

    def __exit__(
        self, exception_type: object, exception: object, traceback: object,
    ) -> None:
        self._finish(discard=exception_type is not None)

    def select_series(self, series_index: int) -> None:
        self.reader.setSeries(series_index)
        if self.reader.getRGBChannelCount() != 1:
            raise ValueError(
                "Bio-Formats RGB/interleaved planes are not yet representable as "
                "OpenHCS scalar channel planes."
            )

    @property
    def pixel_dtype(self) -> np.dtype:
        return _bioformats_pixel_dtype(
            self.context.FormatTools,
            pixel_type=int(self.reader.getPixelType()),
            little_endian=bool(self.reader.isLittleEndian()),
        )

    def read_region(
        self, plane_index: int, *, x: int, y: int, width: int, height: int,
    ) -> np.ndarray:
        dtype = self.pixel_dtype
        if height == 0 or width == 0:
            return np.empty((height, width), dtype=dtype)
        raw = bytes(self.reader.openBytes(plane_index, x, y, width, height))
        return np.frombuffer(raw, dtype=dtype).reshape((height, width))

    def read_plane(self, *, series_index: int, plane_index: int) -> np.ndarray:
        self.select_series(series_index)
        self.reader.setResolution(0)
        return self.read_region(
            plane_index, x=0, y=0,
            width=int(self.reader.getSizeX()), height=int(self.reader.getSizeY()),
        )

    def sample_plane(
        self, *, series_index: int, plane_index: int, request: ImageSamplingRequest,
    ) -> ImageSamplingResult:
        self.select_series(series_index)
        resolution_count = int(self.reader.getResolutionCount())
        if resolution_count <= 0:
            raise ValueError("Bio-Formats reader exposed no native resolutions.")
        selected_resolution_index = _select_bioformats_resolution(self.reader, request)
        self.reader.setResolution(0)
        source_shape = (int(self.reader.getSizeY()), int(self.reader.getSizeX()))
        self.reader.setResolution(selected_resolution_index)
        resolution_shape = (int(self.reader.getSizeY()), int(self.reader.getSizeX()))
        y, x = request.origin_yx
        requested_height, requested_width = request.shape_yx
        height = max(0, min(resolution_shape[0], y + requested_height) - y)
        width = max(0, min(resolution_shape[1], x + requested_width) - x)
        array = self.read_region(plane_index, x=x, y=y, width=width, height=height)
        return ImageSamplingResult(
            data=array,
            statistics_data=array,
            source_shape=source_shape,
            resolution_shape=resolution_shape,
            sample_origin_yx=request.origin_yx,
            selected_resolution_index=selected_resolution_index,
            resolution_count=resolution_count,
            downsample_yx=(
                source_shape[0] / resolution_shape[0],
                source_shape[1] / resolution_shape[1],
            ),
            statistics_scope=ImageSamplingStatisticsScope.BOUNDED_SAMPLE,
        )


class BioFormatsJavaContext:
    """Lazy JVM/ImageJ context for Bio-Formats Java access."""

    _lock = Lock()
    _instance: BioFormatsJavaContext | None = None

    def __init__(self, imagej_module: Any, scyjava_module: Any):
        self.imagej = imagej_module
        self.scyjava = scyjava_module
        self._lifecycle_lock = Lock()
        self._reader_pool = _BioFormatsReaderPool()
        self.ij = None
        self.ImageReader = None
        self.MetadataTools = None
        self.FormatTools = None

    @classmethod
    def instance(cls) -> BioFormatsJavaContext:
        with cls._lock:
            if cls._instance is None:
                cls._instance = cls._create()
            return cls._instance

    @classmethod
    def _create(cls) -> BioFormatsJavaContext:
        try:
            imagej = FileFormatDependency.IMAGEJ.load()
            scyjava = FileFormatDependency.SCYJAVA.load()
        except ImportError as exc:
            raise BioFormatsJavaUnavailableError(
                "Bio-Formats support requires the optional bioformats/fiji dependencies."
            ) from exc
        return cls(imagej, scyjava)

    def ensure_initialized(self) -> None:
        with self._lifecycle_lock:
            if self.ij is not None:
                return
            gateway = None
            try:
                gateway = FIJI_IMAGEJ_RUNTIME.initialize(
                    self.imagej,
                    self.scyjava,
                    mode="headless",
                )
                image_reader = self.scyjava.jimport("loci.formats.ImageReader")
                metadata_tools = self.scyjava.jimport("loci.formats.MetadataTools")
                format_tools = self.scyjava.jimport("loci.formats.FormatTools")
            except Exception as exc:
                if gateway is not None:
                    gateway.dispose()
                raise BioFormatsJavaUnavailableError(
                    f"Could not initialize Fiji/Bio-Formats through pyimagej: {exc}"
                ) from exc
            self.ij = gateway
            self.ImageReader = image_reader
            self.MetadataTools = metadata_tools
            self.FormatTools = format_tools

    def dispose(self) -> None:
        """Dispose the current ImageJ gateway while keeping the JVM reusable."""

        with self._lifecycle_lock:
            gateway = self._detach_gateway()
            if gateway is not None:
                gateway.dispose()

    def shutdown(self) -> None:
        """Stop the process-owned ImageJ context and JVM exactly once."""

        with self._lifecycle_lock:
            gateway = self._detach_gateway()
            FIJI_IMAGEJ_RUNTIME.shutdown(gateway, self.scyjava)

    def _detach_gateway(self) -> Any | None:
        """Close pooled readers and clear the currently owned ImageJ gateway."""

        self._reader_pool.close_all()
        gateway = self.ij
        self.ij = None
        self.ImageReader = None
        self.MetadataTools = None
        self.FormatTools = None
        return gateway

    @classmethod
    def dispose_instance(cls) -> None:
        """Dispose the initialized process-wide context without creating it."""

        with cls._lock:
            context = cls._instance
        if context is not None:
            context.dispose()

    @classmethod
    def shutdown_instance(cls) -> None:
        """Stop and release the initialized process-wide context without creating it."""

        with cls._lock:
            context = cls._instance
            cls._instance = None
        if context is not None:
            context.shutdown()

    def _release_opened_reader(
        self,
        expected_gateway: Any,
        key: _BioFormatsContainerKey,
        entry: _PooledReaderEntry,
        discard: bool,
    ) -> None:
        with self._lifecycle_lock:
            if discard or self.ij is not expected_gateway:
                to_close = [entry]
            else:
                to_close = self._reader_pool.release(key, entry)
        for obsolete in to_close:
            obsolete.reader.close()

    def open_reader(self, source_path: str | Path) -> BioFormatsOpenedReader:
        self.ensure_initialized()
        gateway = self.ij
        key = _BioFormatsContainerKey.for_path(source_path)
        entry = self._reader_pool.acquire(key) if key is not None else None
        if entry is None:
            metadata = self.MetadataTools.createOMEXMLMetadata()
            reader = self.ImageReader()
            with ExitStack() as opening:
                opening.callback(reader.close)
                reader.setFlattenedResolutions(False)
                reader.setMetadataStore(metadata)
                reader.setId(str(source_path))
                opening.pop_all()
            entry = _PooledReaderEntry(reader=reader, metadata=metadata)
        release_callback: Callable[[bool], None]
        if key is None:
            release_callback = lambda _discard, r=entry.reader: r.close()
        else:
            release_callback = lambda discard, gw=gateway, k=key, e=entry: (
                self._release_opened_reader(gw, k, e, discard)
            )
        return BioFormatsOpenedReader(
            reader=entry.reader,
            metadata=entry.metadata,
            context=self,
            _release_callback=release_callback,
        )

    def declares_path(self, source_path: str | Path) -> bool:
        """Return whether Bio-Formats positively identifies this source path."""
        with self._probe_reader() as reader:
            return bool(reader.isThisType(str(source_path)))

    def is_single_file(self, source_path: str | Path) -> bool:
        """Ask the decoder whether this source is independent of companion files.

        The format probe does not call setId or initialize OME metadata. Callers
        own selection policy; this context owns Java initialization and lifetime.
        """
        with self._probe_reader() as reader:
            return bool(reader.isSingleFile(str(source_path)))

    @contextmanager
    def _probe_reader(self) -> Iterator[Any]:
        """Own a metadata-free reader for the duration of one format probe."""
        self.ensure_initialized()
        reader = self.ImageReader()
        try:
            yield reader
        finally:
            reader.close()


register_cleanup_callback(BioFormatsJavaContext.shutdown_instance)


def java_int(value: Any) -> int | None:
    """Convert nullable Java primitive wrappers to Python int."""
    return _convert_java_scalar(value, int)


def java_float(value: Any) -> float | None:
    """Convert nullable Java numeric wrappers to Python float."""
    return _convert_java_scalar(value, float)


def java_str(value: Any) -> str | None:
    """Convert nullable Java strings to Python strings."""
    if value is None:
        return None
    return str(value)


def _convert_java_scalar(
    value: Any,
    converter: Callable[[Any], Any],
) -> Any | None:
    """Convert one nullable Java scalar after unwrapping .value()/.getValue()."""
    if value is None:
        return None
    for attr in ("value", "getValue"):
        reader = getattr(value, attr, None)
        if callable(reader):
            return converter(reader())
    return converter(value)


def _select_bioformats_resolution(
    reader: Any,
    request: ImageSamplingRequest,
) -> int:
    """Select one native level from the reader-owned resolution pyramid."""

    resolution_count = int(reader.getResolutionCount())
    requested = request.resolution_index
    if requested is not None:
        if requested >= resolution_count:
            raise ValueError(
                f"resolution_index={requested} is outside the Bio-Formats native "
                f"resolution range 0..{resolution_count - 1}."
            )
        return requested

    selected = resolution_count - 1
    for resolution_index in range(resolution_count):
        reader.setResolution(resolution_index)
        if max(int(reader.getSizeY()), int(reader.getSizeX())) <= (
            request.max_auto_resolution_size
        ):
            selected = resolution_index
            break
    return selected


def _bioformats_pixel_dtype(
    format_tools: Any,
    *,
    pixel_type: int,
    little_endian: bool,
) -> np.dtype:
    """Resolve one Bio-Formats FormatTools pixel type code to a NumPy dtype."""
    specs = {
        int(format_tools.INT8): ("i1", False),
        int(format_tools.UINT8): ("u1", False),
        int(format_tools.INT16): ("i2", True),
        int(format_tools.UINT16): ("u2", True),
        int(format_tools.INT32): ("i4", True),
        int(format_tools.UINT32): ("u4", True),
        int(format_tools.FLOAT): ("f4", True),
        int(format_tools.DOUBLE): ("f8", True),
    }
    try:
        dtype_code, endian_sensitive = specs[pixel_type]
    except KeyError as exc:
        raise ValueError(f"Unsupported Bio-Formats pixel type: {pixel_type}") from exc
    if not endian_sensitive:
        return np.dtype(dtype_code)
    return np.dtype(("<" if little_endian else ">") + dtype_code)
