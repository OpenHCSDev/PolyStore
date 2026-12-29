"""
Streaming backend interfaces for polystore.

Provides abstract base classes for streaming data destinations that send
data to external systems without persistent storage capabilities.
"""

from __future__ import annotations

import logging
import time
import uuid
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from multiprocessing import shared_memory
from pathlib import Path
from types import MappingProxyType
from typing import TypeAlias

import numpy as np
import zmq
from metaclass_registry.mro_dispatch import MroDispatch, handles
from python_introspect.nominal import FieldCodec
from zmqruntime import queue_tracker
from zmqruntime.ack_listener import GlobalAckListener
from zmqruntime.config import ZMQConfig
from zmqruntime.messages import AckReturnRoute, ImageTransferIdentity
from zmqruntime.transfer import (
    LocalSharedMemoryTransferPayload,
    RemoteStreamTransferPayload,
    TransferPayload,
)
from zmqruntime.viewer_protocol import (
    ViewerAckPolicy,
    ViewerBatchItemPayload,
    ViewerBatchItemWireField,
    ViewerBatchMessagePayload,
    ViewerComponentMetadataPayload,
    ViewerDisplayConfigWireField,
    ViewerTransportEndpoint,
    ViewerWireMapping,
    ViewerWirePayload,
    ViewerWireValue,
)

from polystore.roi import ROI, ROI_ZIP_EXTENSION, ROIShape
from polystore.zmq_config import POLYSTORE_ZMQ_CONFIG

from ..array_payload import storage_numpy_array
from ..base import DataSink
from ..formats import PIXEL_PAYLOAD_EXTENSIONS
from ..streaming_constants import StreamingDataType
from .viewer_transport import (
    DEFAULT_VIEWER_ACK_TIMEOUT_MS,
    ViewerSourceHandlerABC,
    ViewerStreamBackendKwargs,
    ViewerStreamItemPayload,
    ViewerStreamRequest,
)

logger = logging.getLogger(__name__)


FilePath: TypeAlias = str | Path
RoiStreamPayload: TypeAlias = Sequence[ROI]
StreamablePayload: TypeAlias = np.ndarray | Sequence[ViewerWireValue] | RoiStreamPayload
ComponentValue = str | int | float | bool | tuple | None
ViewerDisplayPayloadExtraValues: TypeAlias = Mapping[
    str | ViewerDisplayConfigWireField,
    ViewerWireValue,
]


def _normalize_component_domain_value(value: ViewerWireValue) -> ComponentValue:
    """Normalize a viewer wire value for a batch-level component domain."""
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, tuple):
        return value
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return tuple(value)
    raise TypeError(
        "Streaming component values must be JSON scalar or tuple-like, "
        f"got {type(value).__name__}."
    )


def _component_value_domain_wire_payload(
    stream_request: ViewerStreamRequest,
    batch_images: Sequence[ViewerWireMapping],
) -> dict[str, ViewerWireValue]:
    """Build batch-level component value domains from stream item metadata."""
    component_order = stream_request.display_semantics.component_order
    values_by_component: dict[str, list[ComponentValue]] = {
        component: [] for component in component_order
    }
    for image_payload in batch_images:
        raw_metadata = image_payload[ViewerBatchItemWireField.METADATA.value]
        if not isinstance(raw_metadata, Mapping):
            raise TypeError(
                "Streaming batch item metadata must be a mapping, "
                f"got {type(raw_metadata).__name__}."
            )
        metadata = ViewerWirePayload.mapping(
            raw_metadata,
            context="streaming batch item metadata",
        )
        for component in component_order:
            if component not in metadata:
                continue
            value = _normalize_component_domain_value(metadata[component])
            if value is None:
                continue
            if value not in values_by_component[component]:
                values_by_component[component].append(value)
    return {component: values for component, values in values_by_component.items() if values}


@dataclass(frozen=True)
class StreamingComponentNamesRequest:
    """Component-label metadata requested for one viewer batch."""

    component_names: Sequence[str]
    log_prefix: str | None = None
    verbose: bool = False

    @classmethod
    def from_stream_request(
        cls,
        stream_request: ViewerStreamRequest,
        log_prefix: str | None = None,
        verbose: bool = False,
    ) -> StreamingComponentNamesRequest:
        return cls(
            component_names=stream_request.display_semantics.component_order,
            log_prefix=log_prefix,
            verbose=verbose,
        )


@dataclass(frozen=True)
class StreamingBatchMessageRequest:
    """Inputs for building one viewer batch message."""

    data_list: list[StreamablePayload]
    file_paths: list[FilePath]
    stream_request: ViewerStreamRequest
    component_names_request: StreamingComponentNamesRequest
    return_route: AckReturnRoute = field(kw_only=True)
    display_payload_extra: ViewerDisplayPayloadExtraValues = field(
        default_factory=lambda: MappingProxyType({})
    )


@dataclass(frozen=True)
class StreamingBuiltBatch:
    """Prepared viewer message and per-item transmission bookkeeping."""

    batch_images: list[dict[str, ViewerWireValue]]
    image_ids: list[str]
    message: dict[str, ViewerWireValue]
    allocated_shm_names: tuple[str, ...] = ()


@dataclass(frozen=True)
class StreamingItemPath:
    """Nominal path identity for one item in a viewer stream batch."""

    value: FilePath

    @property
    def wire_value(self) -> str:
        return str(self.value)

    @property
    def is_roi_archive(self) -> bool:
        """Whether the declared item format is the registered ROI archive format."""
        return Path(self.value).name.lower().endswith(ROI_ZIP_EXTENSION)


class StreamingItemPreparationRequest(ABC):
    """Nominal batch-item preparation request dispatching image vs ROI encoding."""

    item_path: StreamingItemPath

    @property
    @abstractmethod
    def data(self) -> StreamablePayload:
        """Return the underlying streamable payload."""

    @property
    @abstractmethod
    def streaming_data_type(self) -> StreamingDataType:
        """Return the canonical semantic streaming data type for this item."""

    @abstractmethod
    def prepare_for_backend(
        self,
        backend: StreamingBackend,
        stream_request: ViewerStreamRequest,
    ) -> ViewerStreamItemPayload:
        """Encode this item through ``backend``'s viewer-specific protocol."""

    @staticmethod
    def from_payload(
        data: StreamablePayload,
        item_path: StreamingItemPath,
    ) -> StreamingItemPreparationRequest:
        """Decode one streamable payload and target path into a nominal request."""
        if not isinstance(data, Sequence) or isinstance(data, (str, bytes, np.ndarray)):
            return ImageItemPreparationRequest(item_path=item_path, image_data=data)
        if len(data) == 0:
            if item_path.is_roi_archive:
                return RoiItemPreparationRequest(item_path=item_path, rois=())
            return ImageItemPreparationRequest(item_path=item_path, image_data=data)
        if not isinstance(data[0], ROI):
            return ImageItemPreparationRequest(item_path=item_path, image_data=data)
        return RoiItemPreparationRequest(
            item_path=item_path,
            rois=tuple(item for item in data if isinstance(item, ROI)),
        )


@dataclass(frozen=True)
class ImageItemPreparationRequest(StreamingItemPreparationRequest):
    """Preparation request for a shared-memory array payload item."""

    item_path: StreamingItemPath
    image_data: StreamablePayload

    @property
    def data(self) -> StreamablePayload:
        return self.image_data

    @property
    def streaming_data_type(self) -> StreamingDataType:
        return StreamingDataType.IMAGE

    def prepare_for_backend(
        self,
        backend: StreamingBackend,
        stream_request: ViewerStreamRequest,
    ) -> ViewerStreamItemPayload:
        return backend._prepare_image_batch_item(
            self.image_data,
            self.item_path,
            stream_request,
        )


@dataclass(frozen=True)
class RoiItemPreparationRequest(StreamingItemPreparationRequest):
    """Preparation request for a vector/ROI sequence payload item."""

    item_path: StreamingItemPath
    rois: tuple[ROI, ...]

    @property
    def data(self) -> RoiStreamPayload:
        return self.rois

    @property
    def streaming_data_type(self) -> StreamingDataType:
        return ROIShape.streaming_data_type_for_rois(self.rois)

    def prepare_for_backend(
        self,
        backend: StreamingBackend,
        _stream_request: ViewerStreamRequest,
    ) -> ViewerStreamItemPayload:
        return backend._prepare_roi_batch_item(
            self.rois,
            self.item_path,
            self.streaming_data_type,
        )


def _streamable_payload_to_numpy(data: StreamablePayload) -> np.ndarray:
    if isinstance(data, np.ndarray):
        return data
    if isinstance(data, (list, tuple)):
        return np.asarray(data)
    return storage_numpy_array(data)


class _TransferSenderBookkeeping(MroDispatch):
    """Nominal sender-side allocation bookkeeping keyed on ``TransferPayload`` subtype."""

    @classmethod
    def record(
        cls,
        transfer: TransferPayload,
        shm: shared_memory.SharedMemory | None,
        blocks: dict[str, shared_memory.SharedMemory],
    ) -> tuple[str, ...]:
        recorded: list[tuple[str, ...]] = []
        _TRANSFER_SENDER_BOOKKEEPING.dispatch_sync(transfer, shm, blocks, recorded)
        return recorded[0]

    @handles(LocalSharedMemoryTransferPayload)
    def local_shared_memory(
        self,
        transfer: LocalSharedMemoryTransferPayload,
        shm: shared_memory.SharedMemory,
        blocks: dict[str, shared_memory.SharedMemory],
        recorded: list[tuple[str, ...]],
    ) -> object:
        blocks[transfer.shm_name] = shm
        recorded.append((transfer.shm_name,))
        return self.DISCARD

    @handles(RemoteStreamTransferPayload)
    def remote_stream(
        self,
        _transfer: RemoteStreamTransferPayload,
        _shm: None,
        _blocks: dict[str, shared_memory.SharedMemory],
        recorded: list[tuple[str, ...]],
    ) -> object:
        recorded.append(())
        return self.DISCARD


_TRANSFER_SENDER_BOOKKEEPING = _TransferSenderBookkeeping()


def detect_streaming_data_type(
    data: StreamablePayload,
    item_path: StreamingItemPath,
) -> StreamingDataType:
    """Detect the viewer payload kind for one streamed object."""
    return StreamingItemPreparationRequest.from_payload(data, item_path).streaming_data_type


def _collect_component_names_metadata(
    dataset_root: FilePath,
    source_handler: ViewerSourceHandlerABC,
    request: StreamingComponentNamesRequest,
) -> dict[str, ViewerWireValue]:
    """Collect viewer component-label metadata for one batch."""
    component_names_metadata = {}

    for component_name in request.component_names:
        metadata = source_handler.metadata_handler.at(dataset_root).get_component_values(
            component_name,
        )
        if request.verbose and request.log_prefix:
            logger.info(
                "%s: Got %s metadata: %s",
                request.log_prefix,
                component_name,
                metadata,
            )
        if metadata:
            component_names_metadata[component_name] = metadata

    return component_names_metadata


def _prepare_streaming_batch_item_payloads(
    backend: StreamingBackend,
    request: StreamingBatchMessageRequest,
) -> tuple[list[ViewerBatchItemPayload], list[str], tuple[str, ...]]:
    """Prepare nominal per-item viewer payloads and transmission bookkeeping."""
    item_payloads: list[ViewerBatchItemPayload] = []
    image_ids: list[str] = []
    allocated_shm_names: list[str] = []

    for index, (data, file_path) in enumerate(
        zip(request.data_list, request.file_paths, strict=False)
    ):
        item_path = StreamingItemPath(file_path)
        image_id = str(uuid.uuid4())
        image_ids.append(image_id)

        item_payload = backend._prepare_batch_item(
            StreamingItemPreparationRequest.from_payload(data, item_path),
            request.stream_request,
        )
        allocated_shm_names.extend(item_payload.allocated_shm_names)
        routed_payload = dict(item_payload.item_payload)
        routed_payload.update(ImageTransferIdentity(image_id, request.return_route).to_dict())

        item_payloads.append(
            request.stream_request.producer.batch_item_payload(
                stream_source=request.stream_request.source,
                item_payload=routed_payload,
                streaming_data_type=item_payload.streaming_data_type,
                file_path=item_path.value,
                index=index,
                image_id=image_id,
            )
        )

    return (item_payloads, image_ids, tuple(allocated_shm_names))


def prepare_streaming_batch_items(
    backend: StreamingBackend,
    request: StreamingBatchMessageRequest,
) -> tuple[list[dict[str, ViewerWireValue]], list[str]]:
    """Prepare per-item viewer wire payloads and transmission bookkeeping."""
    item_payloads, image_ids, _allocated_shm_names = _prepare_streaming_batch_item_payloads(
        backend,
        request,
    )
    return ([item.to_wire_mapping() for item in item_payloads], image_ids)


def _resolve_component_metadata_payload(
    request: StreamingBatchMessageRequest,
    batch_images: list[dict[str, ViewerWireValue]],
) -> ViewerComponentMetadataPayload:
    """Resolve the component metadata payload for one viewer batch."""
    declared = ViewerComponentMetadataPayload.from_optional_wire_mapping(
        request.stream_request.message_extra_payload()
    )
    if declared is not None:
        return declared
    dataset_root = request.stream_request.source.identity.dataset_root
    if dataset_root is None:
        if request.component_names_request.verbose and request.component_names_request.log_prefix:
            logger.warning(
                "%s: No dataset_root in kwargs", request.component_names_request.log_prefix
            )
        component_names_metadata: dict[str, ViewerWireValue] = {}
    else:
        component_names_metadata = _collect_component_names_metadata(
            dataset_root,
            request.stream_request.source.identity.source_handler,
            request.component_names_request,
        )
    return ViewerComponentMetadataPayload(
        component_names_metadata=component_names_metadata,
        component_value_domain=_component_value_domain_wire_payload(
            request.stream_request,
            batch_images,
        ),
    )


def build_streaming_batch_message(
    backend: StreamingBackend,
    request: StreamingBatchMessageRequest,
) -> StreamingBuiltBatch:
    """Build complete viewer batch messages from prepared items."""
    if len(request.data_list) != len(request.file_paths):
        raise ValueError("data_list and file_paths must have the same length")

    item_payloads, image_ids, allocated_shm_names = _prepare_streaming_batch_item_payloads(
        backend,
        request,
    )
    batch_images = [item.to_wire_mapping() for item in item_payloads]
    component_metadata_payload = _resolve_component_metadata_payload(
        request,
        batch_images,
    )
    display_payload = request.stream_request.display_semantics.batch_display_payload(
        ViewerWirePayload.mapping(
            request.display_payload_extra,
            context="viewer display payload extra",
        )
    )
    message = ViewerBatchMessagePayload.from_parts(
        images=item_payloads,
        display_payload=display_payload,
        component_metadata=component_metadata_payload,
        timestamp=time.time(),
        extra=ViewerComponentMetadataPayload.strip_component_metadata(
            backend.message_extra(request.stream_request)
        ),
    ).to_wire_mapping()

    return StreamingBuiltBatch(
        message=message,
        batch_images=batch_images,
        image_ids=image_ids,
        allocated_shm_names=allocated_shm_names,
    )


class StreamingBackend(DataSink):
    """
    Abstract base class for ZeroMQ-based streaming backends.

    Provides common ZeroMQ publisher management, shared memory handling,
    and component metadata parsing for all streaming backends.

    Subclasses must define abstract class attributes:
    - VIEWER_TYPE: str (e.g., 'napari', 'fiji')
    - SHM_PREFIX: str (e.g., 'napari_', 'fiji_')
    - _backend_type: str (e.g., 'napari_stream', 'fiji_stream')

    All streaming backends use generic 'host' and 'port' kwargs for polymorphism.

    Inherits from DataSink (which inherits from BackendBase for automatic registration).
    """

    # Abstract class attributes that subclasses must define
    VIEWER_TYPE: str
    SHM_PREFIX: str

    # Class attribute: streaming backends only support image array data and ROIs
    supports_arbitrary_files: bool = False

    # Extensions that streaming backends can handle
    # Subclasses can override to add support for specific formats
    SUPPORTED_EXTENSIONS: frozenset[str] = PIXEL_PAYLOAD_EXTENSIONS | {ROI_ZIP_EXTENSION}

    def supports_file_path(self, path: FilePath) -> bool:
        """Return whether the stream backend can render this output path."""
        name = Path(path).name.lower()
        return any(name.endswith(ext) for ext in self.SUPPORTED_EXTENSIONS)

    def accepts_payload(
        self,
        data: StreamablePayload,
        identifier: FilePath,
    ) -> bool:
        """Accept only supported payloads that contain a display element."""

        return (
            super().accepts_payload(data, identifier)
            and _streamable_payload_to_numpy(data).size > 0
        )

    def _filter_streamable_files(
        self,
        data_list: Sequence[StreamablePayload],
        identifiers: Sequence[FilePath],
    ) -> tuple[list[StreamablePayload], list[FilePath], list[FilePath]]:
        """
        Filter data to only include files with supported extensions.

        Args:
            data_list: List of data objects
            file_paths: List of file paths

        Returns:
            Tuple of (filtered_data, filtered_paths, skipped_paths)
        """
        filtered_data = []
        filtered_paths = []
        skipped_paths = []

        for data, path in zip(data_list, identifiers, strict=False):
            if self.accepts_payload(data, path):
                filtered_data.append(data)
                filtered_paths.append(path)
            else:
                skipped_paths.append(path)

        if skipped_paths:
            logger.info(
                f"{self.VIEWER_TYPE}: Skipping {len(skipped_paths)} non-streamable files: "
                f"{[str(p) for p in skipped_paths]}"
            )

        return filtered_data, filtered_paths, skipped_paths

    def __init__(self, transport_config: ZMQConfig = POLYSTORE_ZMQ_CONFIG):
        """Initialize ZeroMQ and shared memory infrastructure."""
        self._publishers: dict[str, zmq.Socket] = {}
        self._context: zmq.Context | None = None
        self._shared_memory_blocks: dict[str, shared_memory.SharedMemory] = {}
        self._transport_config = transport_config

    def create_transfer_item_payload(
        self,
        data: StreamablePayload,
        file_path: FilePath,
        stream_request: ViewerStreamRequest,
    ) -> tuple[dict[str, ViewerWireValue], tuple[str, ...]]:
        np_data = _streamable_payload_to_numpy(data)
        transfer, shm = stream_request.transfer_policy.create_transfer_payload(
            stream_request.viewer_transport,
            np_data,
            shm_prefix=self.SHM_PREFIX,
        )
        allocated_shm_names = _TransferSenderBookkeeping.record(
            transfer,
            shm,
            self._shared_memory_blocks,
        )
        encoded_transfer = ViewerWirePayload.value(
            FieldCodec.encode(transfer, TransferPayload),
            context="viewer item transfer payload",
        )
        return (
            {
                ViewerBatchItemWireField.PATH.value: StreamingItemPath(file_path).wire_value,
                ViewerBatchItemWireField.SHAPE.value: transfer.shape_tuple(),
                ViewerBatchItemWireField.DTYPE.value: transfer.dtype_str(),
                TransferPayload.wire_key: encoded_transfer,
            },
            allocated_shm_names,
        )

    def _register_with_queue_tracker(
        self,
        transport_endpoint: ViewerTransportEndpoint,
        image_ids: list[str],
        transport_config: ZMQConfig,
    ) -> None:
        """
        Register sent images with queue tracker (common for all streaming backends).

        Args:
            port: Port number for tracker lookup
            image_ids: List of image IDs to register
        """
        registry = queue_tracker.GlobalQueueTrackerRegistry()
        tracker = registry.get_or_create_tracker(
            transport_endpoint.port,
            self.VIEWER_TYPE,
        )
        for image_id in image_ids:
            tracker.register_sent(image_id)

    def _release_batch_shared_memory(self, shm_names: Sequence[str]) -> None:
        for shm_name in shm_names:
            if shm_name in self._shared_memory_blocks:
                try:
                    shm = self._shared_memory_blocks.pop(shm_name)
                    shm.close()
                    shm.unlink()
                except Exception as error:
                    logger.warning(f"Failed to cleanup shared memory {shm_name}: {error}")

    def _prepare_image_batch_item(
        self,
        data: StreamablePayload,
        item_path: StreamingItemPath,
        stream_request: ViewerStreamRequest,
    ) -> ViewerStreamItemPayload:
        item_payload, allocated_shm_names = self.create_transfer_item_payload(
            data,
            item_path.value,
            stream_request,
        )
        return ViewerStreamItemPayload(
            item_payload=item_payload,
            streaming_data_type=StreamingDataType.IMAGE,
            allocated_shm_names=allocated_shm_names,
        )

    def _prepare_roi_batch_item(
        self,
        rois: RoiStreamPayload,
        item_path: StreamingItemPath,
        streaming_data_type: StreamingDataType,
    ) -> ViewerStreamItemPayload:
        raise NotImplementedError

    def _prepare_batch_item(
        self,
        request: StreamingItemPreparationRequest,
        stream_request: ViewerStreamRequest,
    ) -> ViewerStreamItemPayload:
        return request.prepare_for_backend(self, stream_request)

    def display_payload_extra(
        self,
        stream_request: ViewerStreamRequest,
    ) -> dict[str, ViewerWireValue]:
        return ViewerWirePayload.mapping(
            stream_request.display_config.display_payload_extra(),
            context="viewer display payload extra",
        )

    def message_extra(
        self,
        stream_request: ViewerStreamRequest,
    ) -> dict[str, ViewerWireValue]:
        return stream_request.message_extra_payload()

    def component_names_request(
        self,
        stream_request: ViewerStreamRequest,
    ) -> StreamingComponentNamesRequest:
        return StreamingComponentNamesRequest.from_stream_request(stream_request)

    def after_batch_message_built(
        self,
        stream_request: ViewerStreamRequest,
        built_batch: StreamingBuiltBatch,
    ) -> None:
        pass

    def save_batch(
        self,
        data_list: Sequence[StreamablePayload],
        identifiers: Sequence[FilePath],
        **kwargs,
    ) -> None:
        """Stream a batch of image or ROI payloads to this viewer."""
        streamable_data, file_paths, _skipped_paths = self._filter_streamable_files(
            data_list,
            identifiers,
        )
        if not streamable_data:
            return

        stream_request = ViewerStreamBackendKwargs.from_kwargs(kwargs).stream_request
        transport_config = stream_request.transport_config.resolve(self._transport_config)
        transport_endpoint = stream_request.viewer_transport
        return_route = GlobalAckListener().start(
            port=transport_config.shared_ack_port,
            transport_mode=transport_endpoint.transport_mode,
            config=transport_config,
        )
        built_batch = build_streaming_batch_message(
            self,
            StreamingBatchMessageRequest(
                data_list=streamable_data,
                file_paths=file_paths,
                stream_request=stream_request,
                component_names_request=self.component_names_request(stream_request),
                return_route=return_route,
                display_payload_extra=self.display_payload_extra(stream_request),
            ),
        )
        self.after_batch_message_built(stream_request, built_batch)

        self._register_with_queue_tracker(
            transport_endpoint,
            built_batch.image_ids,
            transport_config=transport_config,
        )
        url = transport_endpoint.data_url(transport_config)

        context = self._context
        if context is None:
            context = zmq.Context()
            self._context = context

        viewer_name = str(self.VIEWER_TYPE).title()
        viewer_label = viewer_name.upper()
        ack_policy = ViewerAckPolicy(
            viewer_name=viewer_name,
            timeout_ms=DEFAULT_VIEWER_ACK_TIMEOUT_MS,
        )
        socket = context.socket(zmq.REQ)
        ack_policy.apply_socket_options(socket)
        socket.connect(url)
        time.sleep(0.1)

        try:
            logger.info(
                "📤 %s BACKEND: Sending batch of %d images to %s on port %s "
                "(REQ/REP - blocking until ack)",
                viewer_label,
                len(built_batch.batch_images),
                viewer_name,
                transport_endpoint.port,
            )
            socket.send_json(built_batch.message)
            ack_response = ack_policy.receive(
                socket,
                lambda: self._release_batch_shared_memory(built_batch.allocated_shm_names),
                port=transport_endpoint.port,
            )
            logger.info(
                "✅ %s BACKEND: Received ack from %s: %s",
                viewer_label,
                viewer_name,
                ack_policy.status(ack_response),
            )
        finally:
            socket.close()

        # A successful REP certifies that the viewer copied every shared-memory
        # payload into receiver-owned memory. The sender remains the allocation
        # owner and releases each block only after that transfer boundary.
        self._release_batch_shared_memory(built_batch.allocated_shm_names)

    def save(self, data: StreamablePayload | str, identifier: FilePath, **kwargs) -> None:
        """
        Stream single item (common for all streaming backends).

        Args:
            data: Data to stream
            identifier: Path identifier
            **kwargs: Backend-specific arguments
        """
        if isinstance(data, str):
            return  # Ignore text data
        self.save_batch([data], [identifier], **kwargs)

    def cleanup(self) -> None:
        """Clean up owned shared-memory and ZeroMQ resources."""

        self._cleanup_resources(logger)

    def _cleanup_resources(self, cleanup_logger: logging.Logger | None) -> None:
        """Release resources with optional diagnostics.

        The destructor supplies no logger because module globals may already
        have been cleared by interpreter shutdown. Explicit cleanup retains
        diagnostics and follows this same resource-ownership path.
        """

        def info(message: str) -> None:
            if cleanup_logger is not None:
                cleanup_logger.info(message)

        def warning(message: str) -> None:
            if cleanup_logger is not None:
                cleanup_logger.warning(message)

        info(f"🔥 CLEANUP: Starting cleanup for {self.VIEWER_TYPE}")

        # Relinquish collection ownership before closing resources so cleanup is
        # idempotent even when invoked again during object finalization.
        shared_memory_blocks = self._shared_memory_blocks
        self._shared_memory_blocks = {}
        info(f"🔥 CLEANUP: About to clean {len(shared_memory_blocks)} shared memory blocks")
        for shm_name, shm in shared_memory_blocks.items():
            try:
                shm.close()
                shm.unlink()
            except Exception as error:
                warning(f"Failed to cleanup shared memory {shm_name}: {error}")
        info("🔥 CLEANUP: Shared memory cleanup complete")

        publishers = self._publishers
        self._publishers = {}
        info(f"🔥 CLEANUP: About to close {len(publishers)} publishers")
        for key, publisher in publishers.items():
            try:
                info(f"🔥 CLEANUP: Closing publisher {key}")
                publisher.close()
                info(f"🔥 CLEANUP: Publisher {key} closed")
            except Exception as error:
                warning(f"Failed to close publisher {key}: {error}")
        info("🔥 CLEANUP: Publishers cleanup complete")

        context = self._context
        self._context = None
        if context:
            try:
                info("🔥 CLEANUP: About to terminate ZMQ context")
                context.term()
                info("🔥 CLEANUP: ZMQ context terminated")
            except Exception as error:
                warning(f"Failed to terminate ZMQ context: {error}")

        info(f"🔥 CLEANUP: {self.VIEWER_TYPE} streaming backend cleaned up")

    def __del__(self) -> None:
        """Release resources without relying on interpreter-shutdown globals."""

        if not all(
            hasattr(self, attribute)
            for attribute in ("_shared_memory_blocks", "_publishers", "_context")
        ):
            return
        self._cleanup_resources(None)
