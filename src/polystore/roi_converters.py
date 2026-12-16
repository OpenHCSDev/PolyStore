"""
ROI conversion utilities for streaming backends and viewer servers.

Provides a single source of truth for converting ROI objects to:
- Napari shapes format
- ImageJ ROI bytes
"""

from __future__ import annotations

import base64
import logging
import os
import tempfile
from dataclasses import dataclass
from typing import Any, Dict, List

from polystore.roi import ROI

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ImageJROIMember:
    """ImageJ ROI archive member with the metadata that must follow it."""

    imagej_roi: Any
    metadata: Dict[str, Any]


def rois_to_napari_shapes(rois: List[ROI]) -> List[Dict[str, Any]]:
    """Convert ROI objects to Napari shapes data."""
    return [
        payload
        for roi in rois
        for shape in roi.shapes
        for payload in shape.to_napari_payloads(roi.metadata)
    ]


class FijiROIConverter:
    """Convert ROI objects to ImageJ ROI bytes."""

    @staticmethod
    def rois_to_imagej_members(
        rois: List[ROI],
        roi_prefix: str = "",
    ) -> List[ImageJROIMember]:
        """Convert ROI objects to ImageJ ROI members with per-member metadata."""
        try:
            import roifile  # noqa: F401
        except ImportError:
            raise ImportError("roifile library required for ImageJ ROI conversion. Install with: pip install roifile")

        members: list[ImageJROIMember] = []
        for roi_index, roi in enumerate(rois, start=1):
            for shape_index, shape in enumerate(roi.shapes, start=1):
                imagej_roi = shape.to_imagej_roi(
                    FijiROIConverter.imagej_roi_name(
                        roi_prefix=roi_prefix,
                        roi_index=roi_index,
                        shape_index=shape_index,
                    )
                )
                members.append(
                    ImageJROIMember(
                        imagej_roi=imagej_roi,
                        metadata=dict(roi.metadata),
                    )
                )
        return members

    @staticmethod
    def imagej_roi_name(
        *,
        roi_prefix: str,
        roi_index: int,
        shape_index: int,
    ) -> str:
        """Return the stable ImageJ ROI name for one projected shape."""
        stem = f"ROI_{roi_index}_{shape_index}"
        if roi_prefix:
            return f"{roi_prefix}_{stem}"
        return stem

    @staticmethod
    def rois_to_imagej_bytes(rois: List[ROI], roi_prefix: str = "") -> List[bytes]:
        """Convert ROI objects to ImageJ ROI bytes."""
        return [
            member.imagej_roi.tobytes()
            for member in FijiROIConverter.rois_to_imagej_members(
                rois,
                roi_prefix=roi_prefix,
            )
        ]

    @staticmethod
    def encode_rois_for_transmission(roi_bytes_list: List[bytes]) -> List[str]:
        """Base64 encode ROI bytes for JSON transmission."""
        return [base64.b64encode(roi_bytes).decode("utf-8") for roi_bytes in roi_bytes_list]

    @staticmethod
    def decode_rois_from_transmission(encoded_rois: List[str]) -> List[bytes]:
        """Decode base64-encoded ROI bytes."""
        return [base64.b64decode(roi_encoded) for roi_encoded in encoded_rois]

    @staticmethod
    def transmission_to_java_rois(
        encoded_rois: List[str],
        scyjava_module,
    ) -> List[Any]:
        """Decode transmitted ImageJ ROI bytes into Java ROI instances."""
        return [
            FijiROIConverter.bytes_to_java_roi(roi_bytes, scyjava_module)
            for roi_bytes in FijiROIConverter.decode_rois_from_transmission(
                encoded_rois
            )
        ]

    @staticmethod
    def bytes_to_java_roi(roi_bytes: bytes, scyjava_module) -> Any:
        """Convert ROI bytes to Java ROI object via temporary file."""
        RoiDecoder = scyjava_module.jimport("ij.io.RoiDecoder")
        with tempfile.NamedTemporaryFile(suffix=".roi", delete=False) as tmp:
            tmp.write(roi_bytes)
            tmp_path = tmp.name

        try:
            roi_decoder = RoiDecoder(tmp_path)
            return roi_decoder.getRoi()
        finally:
            os.unlink(tmp_path)
