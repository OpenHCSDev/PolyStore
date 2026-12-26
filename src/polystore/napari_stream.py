"""
Napari streaming backend for real-time visualization during processing.

This module provides a storage backend that streams image data to a napari viewer
for real-time visualization during pipeline execution. Uses ZeroMQ for IPC
and shared memory for efficient data transfer.

SHARED MEMORY OWNERSHIP MODEL:
- Sender (Worker): Creates shared memory, sends reference via ZMQ, closes handle (does NOT unlink)
- Receiver (Napari Server): Attaches to shared memory, copies data, closes handle, unlinks
- Only receiver calls unlink() to prevent FileNotFoundError
- REQ/REP socket pattern is blocking; worker waits for acknowledgment before closing shared memory
"""

import logging

from zmqruntime.viewer_protocol import (
    ViewerBatchItemWireField,
    ViewerWireValue,
)

from polystore.roi_converters import rois_to_napari_shapes

from .constants import Backend
from .streaming import (
    FilePath,
    RoiStreamPayload,
    StreamingBackend,
    StreamingItemPath,
)
from .streaming.viewer_transport import ViewerStreamItemPayload
from .streaming_constants import StreamingDataType

logger = logging.getLogger(__name__)



class NapariStreamingBackend(StreamingBackend):
    """Napari streaming backend with automatic registration."""
    _backend_type = Backend.NAPARI_STREAM.value

    VIEWER_TYPE = 'napari'
    SHM_PREFIX = 'napari_'

    def cleanup_connections(self) -> None:
        """Preserve open Napari viewer windows during connection-only cleanup."""

        return None

    def _prepare_shapes_data(
        self,
        data: RoiStreamPayload,
        file_path: FilePath,
    ) -> dict[str, ViewerWireValue]:
        """
        Prepare shapes data for transmission.

        Args:
            data: ROI list
            file_path: Path identifier

        Returns:
            Dict with shapes data
        """
        shapes_data = rois_to_napari_shapes(data)

        return {
            ViewerBatchItemWireField.PATH.value: str(file_path),
            ViewerBatchItemWireField.SHAPES.value: shapes_data,
        }

    def _prepare_roi_batch_item(
        self,
        rois: RoiStreamPayload,
        item_path: StreamingItemPath,
        streaming_data_type: StreamingDataType,
    ) -> ViewerStreamItemPayload:
        return ViewerStreamItemPayload(
            item_payload=self._prepare_shapes_data(
                rois,
                item_path.value,
            ),
            streaming_data_type=streaming_data_type,
        )
