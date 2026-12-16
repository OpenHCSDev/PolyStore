"""
ROI conversion utilities for streaming backends and viewer servers.

Provides a single source of truth for converting ROI objects to:
- Napari shapes format
- ImageJ ROI bytes
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Dict, List

import numpy as np
from metaclass_registry import AutoRegisterMeta

from .roi import (
    EllipseShape,
    MaskShape,
    PointShape,
    PolygonShape,
    PolylineShape,
    ROI,
    ROIShape,
    ShapeType,
    ShapeTypeRegistryBase,
)
from .streaming_constants import StreamingDataType

if TYPE_CHECKING:
    from roifile import ImagejRoi, ROI_TYPE

logger = logging.getLogger(__name__)


class UnsupportedImageJROIShapeError(ValueError):
    """Raised when an ROI shape has no ImageJ .roi representation."""


class UnsupportedNapariROIShapeError(ValueError):
    """Raised when an ROI shape has no Napari vector-payload representation."""


@dataclass(frozen=True, slots=True)
class ImageJROIMember:
    """ImageJ ROI archive member with the metadata that must follow it."""

    imagej_roi: Any
    metadata: Dict[str, Any]


class ROIShapeConverterRegistryBase(ShapeTypeRegistryBase):
    """Shared lookup behavior for ROI-shape converter registries."""

    @classmethod
    def for_shape(cls, shape: ROIShape) -> Any:
        return cls.__registry__[shape.shape_type]()


class ROIShapeNapariPayloadConverter(
    ROIShapeConverterRegistryBase,
    ABC,
    metaclass=AutoRegisterMeta,
):
    """Registered projection from ROI shape objects into Napari wire payloads."""

    streaming_data_type: ClassVar[StreamingDataType] = StreamingDataType.SHAPES

    @classmethod
    def streaming_data_type_for_rois(cls, rois: List[ROI]) -> StreamingDataType:
        shape_stream_types = tuple(
            cls.for_shape(shape).streaming_data_type
            for roi in rois
            for shape in roi.shapes
        )
        if shape_stream_types and all(
            stream_type == StreamingDataType.POINTS
            for stream_type in shape_stream_types
        ):
            return StreamingDataType.POINTS
        return StreamingDataType.SHAPES

    @abstractmethod
    def shape_payloads(
        self,
        shape: ROIShape,
        metadata: Dict[str, Any],
    ) -> tuple[Dict[str, Any], ...]:
        """Return one or more Napari shape dictionaries for this ROI shape."""


class CoordinateROIShapeNapariPayloadConverter(ROIShapeNapariPayloadConverter):
    """Shared Napari payload projection for coordinate-list ROI shapes."""

    napari_payload_type: ClassVar[str]

    def shape_payloads(
        self,
        shape: ROIShape,
        metadata: Dict[str, Any],
    ) -> tuple[Dict[str, Any], ...]:
        return (
            {
                "type": self.napari_payload_type,
                "coordinates": self.coordinates_yx(shape).tolist(),
                "metadata": metadata,
            },
        )

    @abstractmethod
    def coordinates_yx(self, shape: ROIShape) -> np.ndarray:
        """Return shape coordinates as an Nx2 YX array."""


class PolygonROIShapeNapariPayloadConverter(CoordinateROIShapeNapariPayloadConverter):
    shape_type = ShapeType.POLYGON
    napari_payload_type = "polygon"

    def coordinates_yx(self, shape: PolygonShape) -> np.ndarray:
        """Remove only geometry-redundant vertices from the Napari projection."""

        coordinates = np.asarray(shape.coordinates)
        if len(coordinates) < 2:
            return coordinates

        distinct_from_previous = np.ones(len(coordinates), dtype=bool)
        distinct_from_previous[1:] = np.any(
            coordinates[1:] != coordinates[:-1],
            axis=1,
        )
        projected = coordinates[distinct_from_previous]
        if len(projected) > 1 and np.array_equal(projected[0], projected[-1]):
            projected = projected[:-1]
        if len(projected) <= 3:
            return projected

        previous = np.roll(projected, 1, axis=0)
        following = np.roll(projected, -1, axis=0)
        incoming = projected - previous
        outgoing = following - projected
        cross_product = (
            incoming[:, 0] * outgoing[:, 1]
            - incoming[:, 1] * outgoing[:, 0]
        )
        lies_between_neighbors = np.sum(
            (projected - previous) * (projected - following),
            axis=1,
        ) <= 0
        retained = projected[
            ~((cross_product == 0) & lies_between_neighbors)
        ]
        return retained if len(retained) >= 3 else projected


class PolylineROIShapeNapariPayloadConverter(CoordinateROIShapeNapariPayloadConverter):
    shape_type = ShapeType.POLYLINE
    napari_payload_type = "path"

    def coordinates_yx(self, shape: PolylineShape) -> np.ndarray:
        return shape.coordinates


class EllipseROIShapeNapariPayloadConverter(
    CoordinateROIShapeNapariPayloadConverter
):
    shape_type = ShapeType.ELLIPSE
    napari_payload_type = "ellipse"

    def coordinates_yx(self, shape: EllipseShape) -> np.ndarray:
        """Return Napari's four-corner ellipse bounding box in YX order."""

        min_y = shape.center_y - shape.radius_y
        max_y = shape.center_y + shape.radius_y
        min_x = shape.center_x - shape.radius_x
        max_x = shape.center_x + shape.radius_x
        return np.asarray(
            (
                (min_y, min_x),
                (min_y, max_x),
                (max_y, max_x),
                (max_y, min_x),
            ),
            dtype=float,
        )


class PointROIShapeNapariPayloadConverter(ROIShapeNapariPayloadConverter):
    shape_type = ShapeType.POINT
    streaming_data_type = StreamingDataType.POINTS

    def shape_payloads(
        self,
        shape: PointShape,
        metadata: Dict[str, Any],
    ) -> tuple[Dict[str, Any], ...]:
        return (
            {
                "type": "points",
                "coordinates": [[shape.y, shape.x]],
                "metadata": metadata,
            },
        )


class MaskROIShapeNapariPayloadConverter(ROIShapeNapariPayloadConverter):
    shape_type = ShapeType.MASK

    def shape_payloads(
        self,
        shape: MaskShape,
        metadata: Dict[str, Any],
    ) -> tuple[Dict[str, Any], ...]:
        raise UnsupportedNapariROIShapeError(
            "MaskShape cannot be represented as a Napari vector ROI payload."
        )


class ImageJROIShapeConverter(
    ROIShapeConverterRegistryBase,
    ABC,
    metaclass=AutoRegisterMeta,
):
    """Registered geometry codec for ROI shapes and native ImageJ records."""

    @classmethod
    def for_imagej_roi(cls, imagej_roi: ImagejRoi) -> ImageJROIShapeConverter:
        """Resolve native geometry from the existing codec declarations."""
        from roifile import ROI_SUBTYPE

        if imagej_roi.subtype != ROI_SUBTYPE.UNDEFINED or imagej_roi.composite:
            raise UnsupportedImageJROIShapeError(
                f"Unsupported ImageJ ROI subtype or composite: {imagej_roi.subtype!r}."
            )
        matches = tuple(
            converter
            for converter in cls.__registry__.values()
            if imagej_roi.roitype in converter.imagej_roi_types()
        )
        if len(matches) != 1:
            raise UnsupportedImageJROIShapeError(
                f"ImageJ ROI type {imagej_roi.roitype!r} has {len(matches)} geometry codecs."
            )
        return matches[0]()

    @classmethod
    @abstractmethod
    def imagej_roi_types(cls) -> tuple[ROI_TYPE, ...]:
        """Native kinds whose geometry this declaration decodes."""

    @staticmethod
    def coordinates_yx(imagej_roi: ImagejRoi) -> np.ndarray:
        """Validate a native coordinate list once and project XY to YX."""
        coordinates = imagej_roi.coordinates()
        if coordinates.ndim != 2 or coordinates.shape[1] != 2 or not len(coordinates):
            raise ValueError("ImageJ ROI must contain a nonempty Nx2 coordinate array.")
        if not np.isfinite(coordinates).all():
            raise ValueError("ImageJ ROI coordinates must be finite.")
        return coordinates[:, [1, 0]]

    @abstractmethod
    def roi_shapes(self, imagej_roi: ImagejRoi) -> tuple[ROIShape, ...]:
        """Decode every native geometry into its nominal ROI shape."""

    @abstractmethod
    def imagej_roi(self, shape: ROIShape, name: str) -> Any:
        """Return a roifile ImagejRoi for this ROI shape."""


class PolygonImageJROIShapeConverter(ImageJROIShapeConverter):
    shape_type = ShapeType.POLYGON

    @classmethod
    def imagej_roi_types(cls) -> tuple[ROI_TYPE, ...]:
        from roifile import ROI_TYPE

        return (ROI_TYPE.POLYGON, ROI_TYPE.FREEHAND, ROI_TYPE.TRACED)

    def roi_shapes(self, imagej_roi: ImagejRoi) -> tuple[PolygonShape, ...]:
        return (PolygonShape(self.coordinates_yx(imagej_roi)),)

    def imagej_roi(self, shape: PolygonShape, name: str) -> Any:
        from roifile import ImagejRoi

        imagej_roi = ImagejRoi.frompoints(shape.coordinates[:, [1, 0]])
        imagej_roi.name = name
        return imagej_roi


class PolylineImageJROIShapeConverter(ImageJROIShapeConverter):
    shape_type = ShapeType.POLYLINE

    @classmethod
    def imagej_roi_types(cls) -> tuple[ROI_TYPE, ...]:
        from roifile import ROI_TYPE

        return (ROI_TYPE.POLYLINE,)

    def roi_shapes(self, imagej_roi: ImagejRoi) -> tuple[PolylineShape, ...]:
        return (PolylineShape(self.coordinates_yx(imagej_roi)),)

    def imagej_roi(self, shape: PolylineShape, name: str) -> Any:
        from roifile import ImagejRoi, ROI_TYPE

        imagej_roi = ImagejRoi.frompoints(shape.coordinates[:, [1, 0]])
        imagej_roi.roitype = ROI_TYPE.POLYLINE
        imagej_roi.name = name
        return imagej_roi


class EllipseImageJROIShapeConverter(ImageJROIShapeConverter):
    shape_type = ShapeType.ELLIPSE

    @classmethod
    def imagej_roi_types(cls) -> tuple[ROI_TYPE, ...]:
        from roifile import ROI_TYPE

        return (ROI_TYPE.OVAL,)

    def roi_shapes(self, imagej_roi: ImagejRoi) -> tuple[EllipseShape, ...]:
        if imagej_roi.subpixelrect:
            left, top = imagej_roi.xd, imagej_roi.yd
            width, height = imagej_roi.widthd, imagej_roi.heightd
        else:
            left, top = imagej_roi.left, imagej_roi.top
            width = imagej_roi.right - left
            height = imagej_roi.bottom - top
        if not np.isfinite((left, top, width, height)).all() or width <= 0 or height <= 0:
            raise ValueError("ImageJ oval must have finite bounds and positive dimensions.")
        return (EllipseShape(top + height / 2, left + width / 2, height / 2, width / 2),)

    def imagej_roi(self, shape: EllipseShape, name: str) -> Any:
        from roifile import ImagejRoi, ROI_OPTIONS, ROI_TYPE

        left = shape.center_x - shape.radius_x
        top = shape.center_y - shape.radius_y
        width = 2 * shape.radius_x
        height = 2 * shape.radius_y
        imagej_roi = ImagejRoi(
            roitype=ROI_TYPE.OVAL,
            options=ROI_OPTIONS.SUB_PIXEL_RESOLUTION,
            left=int(np.floor(left)),
            top=int(np.floor(top)),
            right=int(np.ceil(left + width)),
            bottom=int(np.ceil(top + height)),
            xd=left,
            yd=top,
            widthd=width,
            heightd=height,
            name=name,
        )
        return imagej_roi


class PointImageJROIShapeConverter(ImageJROIShapeConverter):
    shape_type = ShapeType.POINT

    @classmethod
    def imagej_roi_types(cls) -> tuple[ROI_TYPE, ...]:
        from roifile import ROI_TYPE

        return (ROI_TYPE.POINT,)

    def roi_shapes(self, imagej_roi: ImagejRoi) -> tuple[PointShape, ...]:
        return tuple(PointShape(float(y), float(x)) for y, x in self.coordinates_yx(imagej_roi))

    def imagej_roi(self, shape: PointShape, name: str) -> Any:
        from roifile import ImagejRoi, ROI_TYPE

        imagej_roi = ImagejRoi.frompoints(np.array([[shape.x, shape.y]]))
        imagej_roi.roitype = ROI_TYPE.POINT
        imagej_roi.name = name
        return imagej_roi


class MaskImageJROIShapeConverter(ImageJROIShapeConverter):
    shape_type = ShapeType.MASK

    @classmethod
    def imagej_roi_types(cls) -> tuple[ROI_TYPE, ...]:
        return ()

    def roi_shapes(self, imagej_roi: ImagejRoi) -> tuple[ROIShape, ...]:
        raise UnsupportedImageJROIShapeError(
            "MaskShape cannot be represented in ImageJ .roi format."
        )

    def imagej_roi(self, shape: MaskShape, name: str) -> Any:
        raise UnsupportedImageJROIShapeError(
            "MaskShape cannot be represented in ImageJ .roi format."
        )


class NapariROIConverter:
    """Convert ROI objects to Napari shapes format."""

    @staticmethod
    def rois_to_shapes(rois: List[ROI]) -> List[Dict[str, Any]]:
        """Convert ROI objects to Napari shapes data."""
        shapes_data = []
        for roi in rois:
            for shape in roi.shapes:
                shapes_data.extend(
                    ROIShapeNapariPayloadConverter.for_shape(shape).shape_payloads(
                        shape,
                        roi.metadata,
                    )
                )
        return shapes_data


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
                imagej_roi = ImageJROIShapeConverter.for_shape(shape).imagej_roi(
                    shape,
                    FijiROIConverter.imagej_roi_name(
                        roi_prefix=roi_prefix,
                        roi_index=roi_index,
                        shape_index=shape_index,
                    ),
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
        import base64
        return [base64.b64encode(roi_bytes).decode("utf-8") for roi_bytes in roi_bytes_list]

    @staticmethod
    def decode_rois_from_transmission(encoded_rois: List[str]) -> List[bytes]:
        """Decode base64-encoded ROI bytes."""
        import base64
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
        import os
        import tempfile

        RoiDecoder = scyjava_module.jimport("ij.io.RoiDecoder")
        with tempfile.NamedTemporaryFile(suffix=".roi", delete=False) as tmp:
            tmp.write(roi_bytes)
            tmp_path = tmp.name

        try:
            roi_decoder = RoiDecoder(tmp_path)
            return roi_decoder.getRoi()
        finally:
            os.unlink(tmp_path)
