"""
PolyStore constants and compatibility exports.
"""

from __future__ import annotations

from enum import StrEnum

from arraybridge.types import MemoryType as MemoryType


class Backend(StrEnum):
    """Storage backend type identifiers."""

    AUTO = "auto"
    DISK = "disk"
    MEMORY = "memory"
    ZARR = "zarr"
    GIT = "git"
    GIT_STREAM = "git_stream"
    OME_ZARR = "ome_zarr"
    STREAMING = "streaming"
    NAPARI_STREAM = "napari_stream"
    FIJI_STREAM = "fiji_stream"
    OMERO_LOCAL = "omero_local"
    VIRTUAL_WORKSPACE = "virtual_workspace"
    BIOFORMATS = "bioformats"

    @classmethod
    def normalize_name(cls, value: str | Backend) -> str:
        """Normalize a backend name or enum member to its registry key."""

        return str(value).strip().lower()


# Default backend for operations
DEFAULT_BACKEND = Backend.MEMORY
