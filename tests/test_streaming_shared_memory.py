from __future__ import annotations

import os
from types import SimpleNamespace

import numpy as np
import pytest
from python_introspect.nominal import FieldCodec
from zmqruntime.config import TransportMode
from zmqruntime.transfer import (
    LocalSharedMemoryTransferPayload,
    RemoteStreamTransferPayload,
    TransferPayload,
)
from zmqruntime.viewer_protocol import ViewerBatchItemWireField, ViewerTransportEndpoint

from polystore.napari_stream import NapariStreamingBackend
from polystore.streaming import (
    EndpointViewerTransferPolicy,
    RemoteViewerTransferPolicy,
)
from polystore.streaming._streaming_backend import (
    StreamingItemPath,
    detect_streaming_data_type,
)
from polystore.streaming.identity import StreamProducerIdentity
from polystore.streaming.viewer_transport import (
    BatchViewerStreamSourceMetadata,
    ViewerDisplayConfigABC,
    ViewerSourceHandlerABC,
    ViewerStreamProducer,
    ViewerStreamRequest,
    ViewerStreamSource,
    ViewerStreamSourceIdentity,
)
from polystore.streaming_constants import StreamingDataType


class _DisplayConfigStub(ViewerDisplayConfigABC):
    COMPONENT_ORDER = ("well", "site", "channel")

    def component_modes(self):
        return {"well": "stack", "site": "stack", "channel": "stack"}

    def display_payload_extra(self):
        return {}


class _MetadataScopeStub:
    def get_component_values(self, _component_name: str):
        return None


class _MetadataHandlerStub:
    def at(self, _dataset_root):
        return _MetadataScopeStub()


class _SourceHandlerStub(ViewerSourceHandlerABC):
    def __init__(self) -> None:
        self.parser = SimpleNamespace(
            parse_filename=lambda _filename: {"well": "A01", "site": 1, "channel": 1}
        )
        self.metadata_handler = _MetadataHandlerStub()


def _stream_request(*, transfer_policy) -> ViewerStreamRequest:
    return ViewerStreamRequest(
        viewer_transport=ViewerTransportEndpoint(
            host="127.0.0.1",
            port=5555,
            transport_mode=TransportMode.TCP,
        ),
        display_config=_DisplayConfigStub(),
        source=ViewerStreamSource(
            identity=ViewerStreamSourceIdentity(
                source_handler=_SourceHandlerStub(),
                dataset_root=None,
            ),
            metadata=BatchViewerStreamSourceMetadata({"well": "A01", "site": 1, "channel": 1}),
        ),
        producer=ViewerStreamProducer.from_identity(
            StreamProducerIdentity(
                origin="pipeline",
                output_kind="main",
                output_key="main",
                projection_key="main",
                step_name="SegmentCells",
            )
        ),
        transfer_policy=transfer_policy,
    )


def test_local_endpoint_allocates_non_unlinking_receiver_shared_memory() -> None:
    source = np.arange(12, dtype=np.uint16).reshape(3, 4)
    backend = NapariStreamingBackend()
    try:
        item_payload, allocated_names = backend.create_transfer_item_payload(
            source,
            "A01_s001_w1.tif",
            _stream_request(transfer_policy=EndpointViewerTransferPolicy()),
        )
        assert len(allocated_names) == 1
        assert allocated_names[0] in backend._shared_memory_blocks
        assert item_payload[ViewerBatchItemWireField.SHAPE.value] == (3, 4)
        assert item_payload[ViewerBatchItemWireField.DTYPE.value] == "uint16"

        transfer = FieldCodec.decode(TransferPayload, item_payload[TransferPayload.wire_key])
        assert isinstance(transfer, LocalSharedMemoryTransferPayload)
        assert transfer.unlink_on_read is False

        # Non-owning receiver materialization preserves sender allocation for subsequent reads
        first_copy = transfer.materialize_numpy()
        second_copy = transfer.materialize_numpy()
        np.testing.assert_array_equal(first_copy, source)
        np.testing.assert_array_equal(second_copy, source)

        backend._release_batch_shared_memory(allocated_names)
        assert backend._shared_memory_blocks == {}
        with pytest.raises(FileNotFoundError):
            transfer.materialize_numpy()
    finally:
        backend.cleanup()


def test_remote_transfer_policy_frames_array_wire_frame_without_shared_memory() -> None:
    source = np.linspace(0.0, 1.0, num=15, dtype=np.float32).reshape(3, 5)
    backend = NapariStreamingBackend()
    try:
        item_payload, allocated_names = backend.create_transfer_item_payload(
            source,
            "A01_s001_w1.tif",
            _stream_request(transfer_policy=RemoteViewerTransferPolicy()),
        )
        assert allocated_names == ()
        assert backend._shared_memory_blocks == {}
        assert item_payload[ViewerBatchItemWireField.SHAPE.value] == (3, 5)
        assert np.dtype(item_payload[ViewerBatchItemWireField.DTYPE.value]) == np.dtype("float32")

        transfer = FieldCodec.decode(TransferPayload, item_payload[TransferPayload.wire_key])
        assert isinstance(transfer, RemoteStreamTransferPayload)
        assert transfer.shape_tuple() == (3, 5)
        assert np.dtype(transfer.dtype_str()) == np.dtype("float32")
        np.testing.assert_array_equal(transfer.materialize_numpy(), source)
    finally:
        backend.cleanup()


def test_sender_allocates_transport_storage_for_empty_array() -> None:
    empty = np.empty((0, 3), dtype=np.uint8)
    backend = NapariStreamingBackend()
    try:
        item_payload, allocated_names = backend.create_transfer_item_payload(
            empty,
            "empty.tif",
            _stream_request(transfer_policy=EndpointViewerTransferPolicy()),
        )
        assert len(allocated_names) == 1
        transfer = FieldCodec.decode(TransferPayload, item_payload[TransferPayload.wire_key])
        materialized = transfer.materialize_numpy()
        assert materialized.shape == (0, 3)
        assert materialized.dtype == np.uint8
    finally:
        backend.cleanup()


def test_detect_streaming_data_type_distinguishes_empty_roi_archive_from_image() -> None:
    assert (
        detect_streaming_data_type([], StreamingItemPath("A01_rois.roi.zip"))
        is StreamingDataType.SHAPES
    )
    assert (
        detect_streaming_data_type(np.ones((2, 2), dtype=np.uint8), StreamingItemPath("A01.tif"))
        is StreamingDataType.IMAGE
    )
