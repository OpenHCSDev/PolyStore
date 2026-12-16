"""
Streaming-related enums for polystore.

Provides type-safe enums for data types and shape types used in streaming
backends and viewer integrations.
"""

from enum import Enum


class StreamingDataType(Enum):
    """Types of data that can be streamed to viewers."""

    _uses_napari_vector_payload: bool
    _uses_fiji_roi_payload: bool
    _napari_layer_suffix: str

    def __new__(
        cls,
        wire_value: str,
        uses_napari_vector_payload: bool = False,
        uses_fiji_roi_payload: bool = False,
        napari_layer_suffix: str = "",
    ):
        member = object.__new__(cls)
        member._value_ = wire_value
        member._uses_napari_vector_payload = uses_napari_vector_payload
        member._uses_fiji_roi_payload = uses_fiji_roi_payload
        member._napari_layer_suffix = napari_layer_suffix
        return member

    IMAGE = ("image", False, False, "")
    SHAPES = ("shapes", True, True, "_shapes")  # Napari shapes layer
    POINTS = ("points", True, False, "_points")  # Napari points layer (e.g., skeleton tracings)
    ROIS = ("rois", False, False, "")            # Fiji ROI payloads

    @property
    def uses_napari_vector_payload(self) -> bool:
        """Whether napari should receive this type through vector layer payloads."""
        return self._uses_napari_vector_payload

    @property
    def uses_fiji_roi_payload(self) -> bool:
        """Whether Fiji should receive this type as encoded ROI payloads."""
        return self._uses_fiji_roi_payload

    @property
    def napari_layer_suffix(self) -> str:
        """Layer-key suffix contributed by this data type."""
        return self._napari_layer_suffix
