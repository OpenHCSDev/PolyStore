"""
Generic ROI (Region of Interest) system for polystore.

Provides backend-agnostic ROI extraction and representation.
ROIs can be materialized to multiple backends (disk, streaming, OMERO).
"""

import logging
from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass, field, fields as dataclass_fields
from enum import Enum
from pathlib import Path
from typing import Any, ClassVar, Dict, List, Optional, Self, Tuple, Union

import numpy as np
from metaclass_registry import AutoRegisterMeta
from zmqruntime.viewer_protocol import (
    ViewerSourceSpatialDomainPayload,
    ViewerSourceSpatialWireField,
)

from polystore.formats import FileFormat
from polystore.streaming_constants import StreamingDataType

logger = logging.getLogger(__name__)


class UnsupportedImageJROIShapeError(ValueError):
    """Raised when an ROI shape has no ImageJ .roi representation."""


class UnsupportedNapariROIShapeError(ValueError):
    """Raised when an ROI shape has no Napari vector-payload representation."""


ROI_ZIP_EXTENSION = FileFormat.ROI.extensions[0]
ROI_ZIP_METADATA_MEMBER = "__polystore_roi_metadata__.json"
ROI_ZIP_SUFFIXES = tuple(Path(f"archive{ROI_ZIP_EXTENSION}").suffixes)
ROI_TUPLE_METADATA_KEYS = frozenset(
    (
        "bbox",
        "centroid",
        "plane_indices",
        "plane_shape",
        ViewerSourceSpatialWireField.SOURCE_SPATIAL_SHAPE_YX.value,
        ViewerSourceSpatialWireField.SPATIAL_ORIGIN_YX.value,
    )
)


def roi_archive_path(output_path: Union[str, Path]) -> Path:
    """Normalize filesystem path for an ImageJ ROI zip archive."""
    path = Path(output_path)
    if tuple(path.suffixes[-len(ROI_ZIP_SUFFIXES):]) == ROI_ZIP_SUFFIXES:
        return path
    return path.with_suffix(ROI_ZIP_EXTENSION)


def roi_zip_metadata_payload(metadata_by_filename: Dict[str, Dict[str, Any]]) -> str:
    """Serialize per-ROI metadata into an ImageJ-compatible zip sidecar."""
    import json

    return json.dumps(
        {
            filename: _jsonable_roi_metadata(metadata)
            for filename, metadata in metadata_by_filename.items()
        },
        sort_keys=True,
    )


def load_roi_zip_metadata(zip_file: Any) -> Dict[str, Dict[str, Any]]:
    """Load per-ROI metadata sidecar from a .roi.zip archive."""
    import json

    if ROI_ZIP_METADATA_MEMBER not in zip_file.namelist():
        return {}
    payload = json.loads(zip_file.read(ROI_ZIP_METADATA_MEMBER).decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(
            f"Invalid ROI metadata sidecar in {ROI_ZIP_METADATA_MEMBER}: expected mapping."
        )
    return {
        str(filename): _restore_roi_metadata(metadata)
        for filename, metadata in payload.items()
        if isinstance(metadata, dict)
    }


def _jsonable_roi_metadata(value: Any) -> Any:
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, tuple):
        return [_jsonable_roi_metadata(item) for item in value]
    if isinstance(value, list):
        return [_jsonable_roi_metadata(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _jsonable_roi_metadata(item) for key, item in value.items()}
    return value


def _restore_roi_metadata(metadata: Dict[str, Any]) -> Dict[str, Any]:
    restored = dict(metadata)
    for key in ROI_TUPLE_METADATA_KEYS:
        value = restored.get(key)
        if isinstance(value, list):
            restored[key] = tuple(value)
    return restored


class ShapeType(Enum):
    """ROI shape types."""
    POLYGON = "polygon"
    POLYLINE = "polyline"
    MASK = "mask"
    POINT = "point"
    ELLIPSE = "ellipse"


def _napari_coordinate_payload(
    payload_type: str,
    coordinates: np.ndarray,
    metadata: Dict[str, Any],
) -> tuple[Dict[str, Any], ...]:
    return (
        {
            "type": payload_type,
            "coordinates": coordinates.tolist(),
            "metadata": metadata,
        },
    )


class ROIShape(ABC, metaclass=AutoRegisterMeta):
    """Nominal base for all ROI shape records."""

    __registry_key__ = "shape_type"
    __skip_if_no_key__ = True
    __registry__: ClassVar[dict[ShapeType, type["ROIShape"]]] = {}

    shape_type: ClassVar[ShapeType | None] = None
    streaming_data_type: ClassVar[StreamingDataType] = StreamingDataType.SHAPES

    @classmethod
    def from_serialized_shape(cls, shape_dict: Dict[str, Any]) -> "ROIShape":
        record = SerializedROIShapeRecord(shape_dict)
        shape_type = record.shape_type()
        try:
            shape_key = ShapeType(shape_type)
        except ValueError:
            raise ValueError(f"Unknown ROI shape type: {shape_type!r}") from None
        return cls.__registry__[shape_key]._from_json_record(record)

    @classmethod
    def _from_json_record(cls, record: "SerializedROIShapeRecord") -> "ROIShape":
        """Decode one validated serialized ROI shape record into a coordinate shape."""
        shape_cls: Any = cls
        return shape_cls(coordinates=record.coordinates())

    @classmethod
    def streaming_data_type_for_rois(cls, rois: Sequence["ROI"]) -> StreamingDataType:
        shape_stream_types = tuple(
            shape.streaming_data_type for roi in rois for shape in roi.shapes
        )
        if shape_stream_types and all(
            stream_type == StreamingDataType.POINTS
            for stream_type in shape_stream_types
        ):
            return StreamingDataType.POINTS
        return StreamingDataType.SHAPES

    @abstractmethod
    def to_napari_payloads(self, metadata: Dict[str, Any]) -> tuple[Dict[str, Any], ...]:
        """Return one or more Napari shape dictionaries for this ROI shape."""

    @classmethod
    def decode_imagej_roi(cls, imagej_roi: Any) -> tuple["ROIShape", ...]:
        """Decode native ImageJ ROI geometry using the registered shape declarations."""
        from roifile import ROI_SUBTYPE

        if imagej_roi.subtype != ROI_SUBTYPE.UNDEFINED or imagej_roi.composite:
            raise UnsupportedImageJROIShapeError(
                f"Unsupported ImageJ ROI subtype or composite: {imagej_roi.subtype!r}."
            )
        matches = tuple(
            shape_cls
            for shape_cls in cls.__registry__.values()
            if imagej_roi.roitype in shape_cls.imagej_roi_types()
        )
        if len(matches) != 1:
            raise UnsupportedImageJROIShapeError(
                f"ImageJ ROI type {imagej_roi.roitype!r} has {len(matches)} geometry codecs."
            )
        return matches[0].from_imagej_roi(imagej_roi)

    @staticmethod
    def _imagej_coordinates_yx(imagej_roi: Any) -> np.ndarray:
        """Validate a native coordinate list once and project XY to YX."""
        coordinates = imagej_roi.coordinates()
        if coordinates.ndim != 2 or coordinates.shape[1] != 2:
            raise ValueError("ImageJ ROI must contain a nonempty Nx2 coordinate array.")
        if not len(coordinates):
            raise ValueError("ImageJ ROI must contain a nonempty Nx2 coordinate array.")
        if not np.isfinite(coordinates).all():
            raise ValueError("ImageJ ROI coordinates must be finite.")
        return coordinates[:, [1, 0]]

    @classmethod
    @abstractmethod
    def imagej_roi_types(cls) -> tuple[Any, ...]:
        """Native ImageJ ROI types decoded by this shape declaration."""

    @classmethod
    def from_imagej_roi(cls, imagej_roi: Any) -> tuple["ROIShape", ...]:
        """Decode one native ImageJ coordinate ROI into instances of this shape."""
        shape_cls: Any = cls
        return (shape_cls(cls._imagej_coordinates_yx(imagej_roi)),)

    @abstractmethod
    def to_imagej_roi(self, name: str) -> Any:
        """Return a roifile ImagejRoi for this ROI shape."""

    def to_omero_shape(self, omero_model: Any, rstring: Any, rdouble: Any) -> Any | None:
        """Return an OMERO model shape for this ROI shape, or None when unsupported."""
        del omero_model, rstring, rdouble
        return None


@dataclass(frozen=True)
class PolygonShape(ROIShape):
    """Polygon ROI shape defined by vertex coordinates."""
    coordinates: np.ndarray  # Nx2 array of (y, x) coordinates
    shape_type: ClassVar[ShapeType] = ShapeType.POLYGON

    def __post_init__(self):
        if self.coordinates.ndim != 2 or self.coordinates.shape[1] != 2:
            raise ValueError(f"Polygon coordinates must be Nx2 array, got shape {self.coordinates.shape}")
        if len(self.coordinates) < 3:
            raise ValueError(f"Polygon must have at least 3 vertices, got {len(self.coordinates)}")

    def to_napari_payloads(self, metadata: Dict[str, Any]) -> tuple[Dict[str, Any], ...]:
        """Remove only geometry-redundant vertices from the Napari projection."""
        coordinates = np.asarray(self.coordinates)
        if len(coordinates) < 2:
            return _napari_coordinate_payload("polygon", coordinates, metadata)

        distinct_from_previous = np.ones(len(coordinates), dtype=bool)
        distinct_from_previous[1:] = np.any(
            coordinates[1:] != coordinates[:-1],
            axis=1,
        )
        projected = coordinates[distinct_from_previous]
        if len(projected) > 1 and np.array_equal(projected[0], projected[-1]):
            projected = projected[:-1]
        if len(projected) <= 3:
            return _napari_coordinate_payload("polygon", projected, metadata)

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
        retained = projected[~((cross_product == 0) & lies_between_neighbors)]
        return _napari_coordinate_payload(
            "polygon",
            retained if len(retained) >= 3 else projected,
            metadata,
        )

    @classmethod
    def imagej_roi_types(cls) -> tuple[Any, ...]:
        from roifile import ROI_TYPE

        return (ROI_TYPE.POLYGON, ROI_TYPE.FREEHAND, ROI_TYPE.TRACED)

    def to_imagej_roi(self, name: str) -> Any:
        from roifile import ImagejRoi

        imagej_roi = ImagejRoi.frompoints(self.coordinates[:, [1, 0]])
        imagej_roi.name = name
        return imagej_roi

    def to_omero_shape(self, omero_model: Any, rstring: Any, rdouble: Any) -> Any:
        del rdouble
        polygon = omero_model.PolygonI()
        polygon.setPoints(rstring(" ".join(f"{x},{y}" for y, x in self.coordinates)))
        return polygon


@dataclass(frozen=True)
class PolylineShape(ROIShape):
    """Polyline ROI shape defined by path coordinates (open path, not closed polygon)."""
    coordinates: np.ndarray  # Nx2 array of (y, x) coordinates
    shape_type: ClassVar[ShapeType] = ShapeType.POLYLINE

    def __post_init__(self):
        if self.coordinates.ndim != 2 or self.coordinates.shape[1] != 2:
            raise ValueError(f"Polyline coordinates must be Nx2 array, got shape {self.coordinates.shape}")
        if len(self.coordinates) < 2:
            raise ValueError(f"Polyline must have at least 2 points, got {len(self.coordinates)}")

    def to_napari_payloads(self, metadata: Dict[str, Any]) -> tuple[Dict[str, Any], ...]:
        return _napari_coordinate_payload("path", self.coordinates, metadata)

    @classmethod
    def imagej_roi_types(cls) -> tuple[Any, ...]:
        from roifile import ROI_TYPE

        return (ROI_TYPE.POLYLINE,)

    def to_imagej_roi(self, name: str) -> Any:
        from roifile import ImagejRoi, ROI_TYPE

        imagej_roi = ImagejRoi.frompoints(self.coordinates[:, [1, 0]])
        imagej_roi.roitype = ROI_TYPE.POLYLINE
        imagej_roi.name = name
        return imagej_roi

    def to_omero_shape(self, omero_model: Any, rstring: Any, rdouble: Any) -> Any:
        del rdouble
        polyline = omero_model.PolylineI()
        polyline.setPoints(rstring(" ".join(f"{x},{y}" for y, x in self.coordinates)))
        return polyline


@dataclass(frozen=True)
class MaskShape(ROIShape):
    """Binary mask ROI shape."""
    mask: np.ndarray  # 2D boolean array
    bbox: Tuple[int, int, int, int]  # (min_y, min_x, max_y, max_x)
    shape_type: ClassVar[ShapeType] = ShapeType.MASK

    def __post_init__(self):
        if self.mask.ndim != 2:
            raise ValueError(f"Mask must be 2D array, got shape {self.mask.shape}")
        if self.mask.dtype != bool:
            raise ValueError(f"Mask must be boolean array, got dtype {self.mask.dtype}")

    @classmethod
    def _from_json_record(cls, record: "SerializedROIShapeRecord") -> "MaskShape":
        return cls(mask=record.mask(), bbox=record.bbox())

    def to_napari_payloads(self, metadata: Dict[str, Any]) -> tuple[Dict[str, Any], ...]:
        raise UnsupportedNapariROIShapeError(
            f"{type(self).__name__} cannot be represented as a Napari vector ROI payload."
        )

    @classmethod
    def imagej_roi_types(cls) -> tuple[Any, ...]:
        return ()

    @classmethod
    def from_imagej_roi(cls, imagej_roi: Any) -> tuple[ROIShape, ...]:
        raise UnsupportedImageJROIShapeError(
            f"{cls.__name__} cannot be represented in ImageJ .roi format."
        )

    def to_imagej_roi(self, name: str) -> Any:
        raise UnsupportedImageJROIShapeError(
            f"{type(self).__name__} cannot be represented in ImageJ .roi format."
        )


@dataclass(frozen=True)
class PointShape(ROIShape):
    """Point ROI shape."""
    y: float
    x: float
    shape_type: ClassVar[ShapeType] = ShapeType.POINT
    streaming_data_type: ClassVar[StreamingDataType] = StreamingDataType.POINTS

    @classmethod
    def _from_json_record(cls, record: "SerializedROIShapeRecord") -> "PointShape":
        y, x = record.point_yx()
        return cls(y=y, x=x)

    def to_napari_payloads(self, metadata: Dict[str, Any]) -> tuple[Dict[str, Any], ...]:
        return (
            {
                "type": "points",
                "coordinates": [[self.y, self.x]],
                "metadata": metadata,
            },
        )

    @classmethod
    def imagej_roi_types(cls) -> tuple[Any, ...]:
        from roifile import ROI_TYPE

        return (ROI_TYPE.POINT,)

    @classmethod
    def from_imagej_roi(cls, imagej_roi: Any) -> tuple["PointShape", ...]:
        return tuple(cls(float(y), float(x)) for y, x in cls._imagej_coordinates_yx(imagej_roi))

    def to_imagej_roi(self, name: str) -> Any:
        from roifile import ImagejRoi, ROI_TYPE

        imagej_roi = ImagejRoi.frompoints(np.array([[self.x, self.y]]))
        imagej_roi.roitype = ROI_TYPE.POINT
        imagej_roi.name = name
        return imagej_roi

    def to_omero_shape(self, omero_model: Any, rstring: Any, rdouble: Any) -> Any:
        del rstring
        point = omero_model.PointI()
        point.setX(rdouble(self.x))
        point.setY(rdouble(self.y))
        return point


@dataclass(frozen=True)
class EllipseShape(ROIShape):
    """Ellipse ROI shape."""
    center_y: float
    center_x: float
    radius_y: float
    radius_x: float
    shape_type: ClassVar[ShapeType] = ShapeType.ELLIPSE

    @classmethod
    def _from_json_record(cls, record: "SerializedROIShapeRecord") -> "EllipseShape":
        return cls(
            center_y=record.numeric("center_y"),
            center_x=record.numeric("center_x"),
            radius_y=record.numeric("radius_y"),
            radius_x=record.numeric("radius_x"),
        )

    def to_napari_payloads(self, metadata: Dict[str, Any]) -> tuple[Dict[str, Any], ...]:
        """Return Napari's four-corner ellipse bounding box in YX order."""
        min_y = self.center_y - self.radius_y
        max_y = self.center_y + self.radius_y
        min_x = self.center_x - self.radius_x
        max_x = self.center_x + self.radius_x
        return _napari_coordinate_payload(
            "ellipse",
            np.asarray(
                (
                    (min_y, min_x),
                    (min_y, max_x),
                    (max_y, max_x),
                    (max_y, min_x),
                ),
                dtype=float,
            ),
            metadata,
        )

    @classmethod
    def imagej_roi_types(cls) -> tuple[Any, ...]:
        from roifile import ROI_TYPE

        return (ROI_TYPE.OVAL,)

    @classmethod
    def from_imagej_roi(cls, imagej_roi: Any) -> tuple["EllipseShape", ...]:
        if imagej_roi.subpixelrect:
            left, top = imagej_roi.xd, imagej_roi.yd
            width, height = imagej_roi.widthd, imagej_roi.heightd
        else:
            left, top = imagej_roi.left, imagej_roi.top
            width = imagej_roi.right - left
            height = imagej_roi.bottom - top
        if not np.isfinite((left, top, width, height)).all() or min(width, height) <= 0:
            raise ValueError("ImageJ oval must have finite bounds and positive dimensions.")
        return (cls(top + height / 2, left + width / 2, height / 2, width / 2),)

    def to_imagej_roi(self, name: str) -> Any:
        from roifile import ImagejRoi, ROI_OPTIONS, ROI_TYPE

        left = self.center_x - self.radius_x
        top = self.center_y - self.radius_y
        width = 2 * self.radius_x
        height = 2 * self.radius_y
        return ImagejRoi(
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

    def to_omero_shape(self, omero_model: Any, rstring: Any, rdouble: Any) -> Any:
        del rstring
        ellipse = omero_model.EllipseI()
        ellipse.setX(rdouble(self.center_x))
        ellipse.setY(rdouble(self.center_y))
        ellipse.setRadiusX(rdouble(self.radius_x))
        ellipse.setRadiusY(rdouble(self.radius_y))
        return ellipse


@dataclass(frozen=True)
class ROI:
    """Region of Interest with metadata."""
    shapes: List[Any]
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not self.shapes:
            raise ValueError("ROI must have at least one shape")
        for shape in self.shapes:
            if not isinstance(shape, ROIShape):
                raise ValueError(f"Shape {shape} must be an ROIShape")

    @classmethod
    def from_json_dicts(cls, rois_data: List[Dict[str, Any]]) -> List[Self]:
        """Decode serialized ROI JSON mappings into non-empty ROI records."""
        required_fields = [field_spec.name for field_spec in dataclass_fields(cls)]
        rois: List[Self] = []
        for roi_dict in rois_data:
            for field_name in required_fields:
                if field_name not in roi_dict:
                    raise ValueError(f"Serialized ROI missing required field {field_name!r}.")
            metadata = roi_dict["metadata"]
            if not isinstance(metadata, dict):
                raise TypeError("Serialized ROI 'metadata' must be a mapping.")
            raw_shapes = roi_dict["shapes"]
            if not isinstance(raw_shapes, list):
                raise TypeError("Serialized ROI 'shapes' must be a list.")
            shapes = [ROIShape.from_serialized_shape(shape_dict) for shape_dict in raw_shapes]
            if shapes:
                rois.append(cls(shapes=shapes, metadata=metadata))
        return rois


@dataclass(frozen=True, slots=True)
class SerializedROIShapeRecord:
    """Typed access to one serialized ROI shape record."""

    payload: Dict[str, Any]

    def shape_type(self) -> str:
        value = self.required("type")
        if not isinstance(value, str):
            raise TypeError("Serialized ROI shape 'type' must be a string.")
        return value

    def coordinates(self) -> np.ndarray:
        return np.array(self.required("coordinates"))

    def mask(self) -> np.ndarray:
        return np.array(self.required("mask"), dtype=bool)

    def bbox(self) -> Tuple[int, int, int, int]:
        return tuple(self.required("bbox"))

    def point_yx(self) -> Tuple[float, float]:
        return (self.numeric("y"), self.numeric("x"))

    def numeric(self, key: str) -> float:
        value = self.required(key)
        if not isinstance(value, (int, float)):
            raise TypeError(f"Serialized ROI shape field {key!r} must be numeric.")
        return float(value)

    def required(self, key: str) -> Any:
        if key not in self.payload:
            raise ValueError(f"Serialized ROI shape missing required field {key!r}.")
        return self.payload[key]


def _extract_2d_labeled_mask_rois(
    labeled_mask: np.ndarray,
    *,
    min_area: int,
    extract_contours: bool,
    spatial_origin_yx: Optional[Tuple[int, int]],
    source_spatial_shape_yx: Optional[Tuple[int, int]],
) -> List[ROI]:
    from skimage import measure
    from skimage.measure import regionprops

    if not np.issubdtype(labeled_mask.dtype, np.integer):
        labeled_mask = labeled_mask.astype(np.int32)

    regions = regionprops(labeled_mask)
    origin_y, origin_x = spatial_origin_yx or (0, 0)

    rois: list[ROI] = []
    for region in regions:
        if region.area < min_area:
            continue
        min_y, min_x, max_y, max_x = region.bbox

        metadata: dict[str, Any] = {
            "label": int(region.label),
            "area": float(region.area),
            "perimeter": float(region.perimeter),
            "centroid": (
                float(region.centroid[0] + origin_y),
                float(region.centroid[1] + origin_x),
            ),
            "bbox": (
                int(min_y + origin_y),
                int(min_x + origin_x),
                int(max_y + origin_y),
                int(max_x + origin_x),
            ),
        }
        metadata.update(
            ViewerSourceSpatialDomainPayload(
                origin_yx=spatial_origin_yx,
                source_shape_yx=source_spatial_shape_yx,
            ).to_wire_mapping()
        )

        shapes: list[ROIShape] = []
        if extract_contours:
            # regionprops already scanned the labels and cached this crop
            # while computing area/perimeter. Preserve its unfilled image,
            # including disconnected pieces and holes, for contour tracing.
            padded_mask = np.pad(region.image, pad_width=1, mode="constant")
            contours = measure.find_contours(padded_mask, level=0.5)
            padding_offset = np.array([min_y + origin_y, min_x + origin_x]) - 1
            for contour in contours:
                if len(contour) >= 3:
                    shapes.append(PolygonShape(coordinates=contour + padding_offset))
        else:
            binary_mask = labeled_mask == region.label
            shapes.append(MaskShape(mask=binary_mask, bbox=metadata["bbox"]))

        if shapes:
            rois.append(ROI(shapes=shapes, metadata=metadata))

    logger.info(f"Extracted {len(rois)} ROIs from labeled mask")
    return rois


def extract_rois_from_labeled_mask(
    labeled_mask: np.ndarray,
    min_area: int = 10,
    extract_contours: bool = True,
    spatial_origin_yx: Optional[Tuple[int, int]] = None,
    source_spatial_shape_yx: Optional[Tuple[int, int]] = None,
) -> List[ROI]:
    """Extract ROIs from a labeled segmentation mask."""
    array = np.asarray(labeled_mask)
    if array.ndim < 2:
        return []
    if array.ndim == 2:
        return _extract_2d_labeled_mask_rois(
            array,
            min_area=min_area,
            extract_contours=extract_contours,
            spatial_origin_yx=spatial_origin_yx,
            source_spatial_shape_yx=source_spatial_shape_yx,
        )

    leading_shape = array.shape[:-2]
    plane_shape = tuple(int(size) for size in leading_shape)
    rois: list[ROI] = []
    for plane_indices in np.ndindex(leading_shape):
        plane_index_tuple = tuple(int(index) for index in plane_indices)
        for roi in _extract_2d_labeled_mask_rois(
            array[plane_indices],
            min_area=min_area,
            extract_contours=extract_contours,
            spatial_origin_yx=spatial_origin_yx,
            source_spatial_shape_yx=source_spatial_shape_yx,
        ):
            rois.append(
                ROI(
                    shapes=roi.shapes,
                    metadata={
                        **roi.metadata,
                        "plane_indices": plane_index_tuple,
                        "plane_shape": plane_shape,
                    },
                )
            )
    return rois


def load_rois_from_json(json_path: Path) -> List[ROI]:
    """Load ROIs from JSON file."""
    import json

    if not json_path.exists():
        raise FileNotFoundError(f"ROI JSON file not found: {json_path}")

    with open(json_path, "r") as f:
        rois_data = json.load(f)

    if not isinstance(rois_data, list):
        raise ValueError(f"Invalid ROI JSON format: expected list, got {type(rois_data)}")

    rois = ROI.from_json_dicts(rois_data)

    logger.info(f"Loaded {len(rois)} ROIs from {json_path}")
    return rois


def load_rois_from_zip(zip_path: Path) -> List[ROI]:
    """Load ROIs from .roi.zip archive (ImageJ standard format)."""
    import zipfile

    if not zip_path.exists():
        raise FileNotFoundError(f"ROI zip file not found: {zip_path}")

    try:
        from roifile import ImagejRoi
    except ImportError:
        raise ImportError("roifile library required for loading .roi.zip files. Install with: pip install roifile")

    rois = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        metadata_by_filename = load_roi_zip_metadata(zf)
        for filename in zf.namelist():
            if not filename.endswith(".roi"):
                continue
            roi_bytes = zf.read(filename)
            ij_roi = ImagejRoi.frombytes(roi_bytes)
            shapes = ROIShape.decode_imagej_roi(ij_roi)
            if filename not in metadata_by_filename:
                raise ValueError(
                    f"ROI archive {zip_path} missing metadata sidecar entry for {filename!r}."
                )
            metadata = dict(metadata_by_filename[filename])
            rois.append(ROI(shapes=list(shapes), metadata=metadata))

    if not rois:
        raise ValueError(f"No valid ROIs found in {zip_path}")

    logger.info(f"Loaded {len(rois)} ROIs from {zip_path}")
    return rois
