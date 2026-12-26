"""
Streaming data type constants for polystore.

Provides type-safe enums for data types and shape types used in streaming
backends and viewer integrations.
"""

from enum import Enum


class StreamingDataType(Enum):
    """Types of data that can be streamed to viewers."""

    _napari_layer_suffix: str

    def __new__(
        cls,
        wire_value: str,
        napari_layer_suffix: str = "",
    ):
        member = object.__new__(cls)
        member._value_ = wire_value
        member._napari_layer_suffix = napari_layer_suffix
        return member

    IMAGE = ("image", "")
    SHAPES = ("shapes", "_shapes")  # Napari shapes layer
    POINTS = ("points", "_points")  # Napari points layer (e.g., skeleton tracings)
    ROIS = ("rois", "")  # Fiji ROI payloads

    @property
    def napari_layer_suffix(self) -> str:
        """Layer-key suffix contributed by this data type."""
        return self._napari_layer_suffix
