"""Direct Bio-Formats storage backend with opaque plane addresses."""

from __future__ import annotations

import json
from dataclasses import dataclass, fields, replace
from pathlib import Path
from typing import Any

from polystore.base import (
    ImageSamplingRequest,
    ImageSamplingResult,
    PicklableBackend,
    ReadOnlyBackend,
)
from polystore.bioformats_java import BioFormatsJavaContext
from collections.abc import Sequence
import numpy as np
from polystore.constants import Backend
from polystore.exceptions import StorageResolutionError


@dataclass(frozen=True, slots=True)
class BioFormatsPlaneRef:
    """Backend-owned address of one Bio-Formats image plane."""

    source_path: Path
    series_index: int
    plane_index: int

    def __post_init__(self) -> None:
        source_path = Path(self.source_path)
        if not str(source_path):
            raise ValueError("BioFormatsPlaneRef.source_path cannot be empty.")
        for field_name, value in (
            ("series_index", self.series_index),
            ("plane_index", self.plane_index),
        ):
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise TypeError(f"BioFormatsPlaneRef.{field_name} must be a nonnegative integer.")
        object.__setattr__(self, "source_path", source_path)

    def to_backend_address(self) -> str:
        """Serialize this backend-owned reference as canonical compact JSON."""
        return json.dumps(
            {
                "plane_index": self.plane_index,
                "series_index": self.series_index,
                "source_path": str(self.source_path),
            },
            sort_keys=True,
            separators=(",", ":"),
        )

    @classmethod
    def from_backend_address(cls, backend_address: str) -> BioFormatsPlaneRef:
        """Parse one exact canonical Bio-Formats backend address."""
        if not isinstance(backend_address, str):
            raise TypeError("Bio-Formats backend address must be str.")
        try:
            payload = json.loads(backend_address)
        except json.JSONDecodeError as exc:
            raise ValueError("Invalid Bio-Formats backend address JSON.") from exc
        if not isinstance(payload, dict):
            raise TypeError("Bio-Formats backend address must encode an object.")
        required_fields = {field.name for field in fields(cls)}
        if set(payload) != required_fields:
            raise ValueError(
                "Bio-Formats backend address fields must be exactly "
                f"{tuple(sorted(required_fields))!r}."
            )
        if not isinstance(payload["source_path"], str):
            raise TypeError("Bio-Formats source_path must be str.")
        return cls(
            source_path=Path(payload["source_path"]),
            series_index=payload["series_index"],
            plane_index=payload["plane_index"],
        )


class BioFormatsStorageBackend(ReadOnlyBackend, PicklableBackend):
    """Load planes addressed directly by ``BioFormatsPlaneRef`` values."""

    _backend_type = Backend.BIOFORMATS.value
    requires_context = True

    def source_path(
        self,
        backend_address: str | Path,
        *,
        base_path: Path,
    ) -> Path:
        """Return the container path owned by one exact plane address."""

        return BioFormatsPlaneRef.from_backend_address(
            str(self.resolve_address(backend_address, base_path=base_path))
        ).source_path

    def resolve_address(
        self,
        backend_address: str | Path,
        *,
        base_path: Path,
    ) -> str:
        """Resolve a relative container path against its source collection."""

        ref = BioFormatsPlaneRef.from_backend_address(str(backend_address))
        if ref.source_path.is_absolute():
            return ref.to_backend_address()
        return replace(ref, source_path=Path(base_path) / ref.source_path).to_backend_address()

    def set_connection_params(self, params: dict[str, Any] | None) -> None:
        if params is not None:
            raise ValueError("BioFormatsStorageBackend has no connection parameters.")

    def load(self, file_path: str | Path, **kwargs: object) -> np.ndarray:
        return self.load_batch([file_path], **kwargs)[0]

    def load_batch(
        self, file_paths: Sequence[str | Path], **kwargs: object,
    ) -> list[np.ndarray]:
        """Decode each container once and return planes in the requested order."""
        del kwargs
        requests: dict[Path, list[tuple[int, BioFormatsPlaneRef]]] = {}
        for position, file_path in enumerate(file_paths):
            ref = BioFormatsPlaneRef.from_backend_address(str(file_path))
            requests.setdefault(ref.source_path, []).append((position, ref))

        results: dict[int, np.ndarray] = {}
        for source_path, planes in requests.items():
            with BioFormatsJavaContext.instance().open_reader(source_path) as opened:
                for position, ref in planes:
                    results[position] = opened.read_plane(
                        series_index=ref.series_index, plane_index=ref.plane_index,
                    )
        return [results[position] for position in range(len(file_paths))]

    def sample(
        self,
        file_path: str | Path,
        request: ImageSamplingRequest,
    ) -> ImageSamplingResult:
        ref = BioFormatsPlaneRef.from_backend_address(str(file_path))

        with BioFormatsJavaContext.instance().open_reader(ref.source_path) as opened:
            return opened.sample_plane(
                series_index=ref.series_index,
                plane_index=ref.plane_index, request=request,
            )

    def list_files(
        self,
        directory: str | Path,
        pattern: str | None = None,
        extensions: set[str] | None = None,
        recursive: bool = False,
        **kwargs: Any,
    ) -> list[str]:
        del directory, pattern, extensions, recursive, kwargs
        raise StorageResolutionError(
            "BioFormatsStorageBackend is a direct address reader, not a workspace."
        )

    def exists(self, path: str | Path) -> bool:
        try:
            return BioFormatsPlaneRef.from_backend_address(str(path)).source_path.exists()
        except (TypeError, ValueError):
            return False

    def is_file(self, path: str | Path) -> bool:
        try:
            return BioFormatsPlaneRef.from_backend_address(str(path)).source_path.is_file()
        except (TypeError, ValueError):
            return False

    def list_dir(self, path: str | Path) -> list[str]:
        del path
        raise StorageResolutionError(
            "BioFormatsStorageBackend is a direct address reader, not a directory."
        )
