from __future__ import annotations

import threading
from types import SimpleNamespace

import numpy as np
import pytest
import zmq
from python_introspect.nominal import FieldCodec
from zmqruntime.ack_listener import GlobalAckListener
from zmqruntime.config import TransportMode, ZMQConfig
from zmqruntime.transfer import RemoteStreamTransferPayload, TransferPayload
from zmqruntime.viewer_protocol import (
    ViewerBatchItemWireField,
    ViewerBatchWireField,
    ViewerTransportEndpoint,
)

from polystore.base import DataSink
from polystore.fiji_stream import FijiStreamingBackend
from polystore.napari_stream import NapariStreamingBackend
from polystore.roi import ROI, PointShape, PolygonShape
from polystore.streaming import (
    EndpointViewerTransferPolicy,
    RemoteViewerTransferPolicy,
    StreamingBackend,
    ViewerStreamTransferPolicy,
)
from polystore.streaming.identity import StreamProducerIdentity
from polystore.streaming.viewer_transport import (
    BatchViewerStreamSourceMetadata,
    ViewerDisplayConfigABC,
    ViewerSourceHandlerABC,
    ViewerStreamBackendKwargs,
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


def _live_stream_kwargs(
    port: int,
    *,
    transfer_policy: ViewerStreamTransferPolicy = EndpointViewerTransferPolicy(),
) -> dict[str, ViewerStreamRequest]:
    request = ViewerStreamRequest(
        viewer_transport=ViewerTransportEndpoint(
            host="127.0.0.1",
            port=port,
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
                step_name="TraceNeurites",
            )
        ),
        transfer_policy=transfer_policy,
    )
    return ViewerStreamBackendKwargs(request).to_kwargs()


def _free_tcp_port() -> int:
    ctx = zmq.Context()
    sock = ctx.socket(zmq.PULL)
    try:
        return sock.bind_to_random_port("tcp://127.0.0.1")
    finally:
        sock.close(linger=0)
        ctx.term()


@pytest.mark.parametrize(
    ("backend_cls", "expected_shape_type", "expected_point_type"),
    [
        (FijiStreamingBackend, StreamingDataType.ROIS.value, StreamingDataType.ROIS.value),
        (NapariStreamingBackend, StreamingDataType.SHAPES.value, StreamingDataType.POINTS.value),
    ],
)
@pytest.mark.parametrize(
    "transfer_policy",
    [EndpointViewerTransferPolicy(), RemoteViewerTransferPolicy()],
)
def test_live_save_batch_streams_images_shapes_and_points_via_datasink_lsp(
    backend_cls: type[StreamingBackend],
    expected_shape_type: str,
    expected_point_type: str,
    transfer_policy: ViewerStreamTransferPolicy,
) -> None:
    assert not FijiStreamingBackend.__dict__.get("_prepare_batch_item")
    assert not NapariStreamingBackend.__dict__.get("_prepare_batch_item")
    if backend_cls is FijiStreamingBackend:
        pytest.importorskip("roifile")

    ctx = zmq.Context()
    rep = ctx.socket(zmq.REP)
    rep.setsockopt(zmq.LINGER, 0)
    viewer_port = rep.bind_to_random_port("tcp://127.0.0.1")
    ack_port = _free_tcp_port()

    received_batches: list[dict[str, object]] = []
    copied_arrays: list[np.ndarray] = []
    decoded_transfers: list[TransferPayload] = []

    def serve_one_batch() -> None:
        msg = rep.recv_json()
        received_batches.append(msg)
        for item in msg[ViewerBatchWireField.IMAGES.value]:
            raw_transfer = item.get(TransferPayload.wire_key)
            if raw_transfer is not None:
                transfer = FieldCodec.decode(TransferPayload, raw_transfer)
                decoded_transfers.append(transfer)
                copied_arrays.append(transfer.materialize_numpy())
        rep.send_json({"status": "success", "count": len(msg[ViewerBatchWireField.IMAGES.value])})

    worker = threading.Thread(target=serve_one_batch, daemon=True)
    worker.start()

    image = np.arange(12, dtype=np.uint16).reshape(3, 4)
    polygon_roi = ROI(
        shapes=[PolygonShape(coordinates=np.array([[1.0, 2.0], [4.0, 2.0], [4.0, 6.0]]))],
        metadata={"label": 1},
    )
    point_roi = ROI(
        shapes=[PointShape(y=3.5, x=7.25)],
        metadata={"branch": 2},
    )

    sink: DataSink = backend_cls(transport_config=ZMQConfig(shared_ack_port=ack_port))
    try:
        sink.save_batch(
            data_list=[image, [polygon_roi], [point_roi], "ignored_csv_payload"],
            identifiers=[
                "A01_s001_w1.tif",
                "A01_s001_w1_cells.roi.zip",
                "A01_s001_w1_tips.roi.zip",
                "A01_s001_summary.csv",
            ],
            **_live_stream_kwargs(viewer_port, transfer_policy=transfer_policy),
        )
        worker.join(timeout=5.0)
        assert not worker.is_alive()

        assert len(received_batches) == 1
        items = received_batches[0][ViewerBatchWireField.IMAGES.value]
        assert isinstance(items, list) and len(items) == 3
        assert [item[ViewerBatchItemWireField.DATA_TYPE.value] for item in items] == [
            StreamingDataType.IMAGE.value,
            expected_shape_type,
            expected_point_type,
        ]
        assert len(copied_arrays) == 1
        np.testing.assert_array_equal(copied_arrays[0], image)
        if isinstance(transfer_policy, RemoteViewerTransferPolicy):
            assert isinstance(decoded_transfers[0], RemoteStreamTransferPayload)
        assert sink._shared_memory_blocks == {}
    finally:
        sink.cleanup()
        GlobalAckListener().stop()
        rep.close(linger=0)
        ctx.term()


def test_live_save_rejects_and_unlinks_shared_memory_on_viewer_error() -> None:
    ctx = zmq.Context()
    rep = ctx.socket(zmq.REP)
    rep.setsockopt(zmq.LINGER, 0)
    viewer_port = rep.bind_to_random_port("tcp://127.0.0.1")
    ack_port = _free_tcp_port()

    def reject_one_batch() -> None:
        _msg = rep.recv_json()
        rep.send_json({"status": "error", "message": "synthetic viewer error"})

    worker = threading.Thread(target=reject_one_batch, daemon=True)
    worker.start()

    sink: DataSink = NapariStreamingBackend(transport_config=ZMQConfig(shared_ack_port=ack_port))
    try:
        with pytest.raises(RuntimeError, match="Napari rejected stream batch: synthetic viewer error"):
            sink.save(
                data=np.ones((2, 3), dtype=np.float32),
                identifier="A01_s001_w1.tif",
                **_live_stream_kwargs(viewer_port),
            )
        worker.join(timeout=5.0)
        assert sink._shared_memory_blocks == {}
    finally:
        sink.cleanup()
        GlobalAckListener().stop()
        rep.close(linger=0)
        ctx.term()


def test_live_fiji_save_batch_streams_images_without_roifile() -> None:
    ctx = zmq.Context()
    rep = ctx.socket(zmq.REP)
    rep.setsockopt(zmq.LINGER, 0)
    viewer_port = rep.bind_to_random_port("tcp://127.0.0.1")
    ack_port = _free_tcp_port()

    copied_arrays: list[np.ndarray] = []

    def serve_one_batch() -> None:
        msg = rep.recv_json()
        for item in msg[ViewerBatchWireField.IMAGES.value]:
            transfer = FieldCodec.decode(TransferPayload, item[TransferPayload.wire_key])
            copied_arrays.append(transfer.materialize_numpy())
        rep.send_json({"status": "success", "count": len(copied_arrays)})

    worker = threading.Thread(target=serve_one_batch, daemon=True)
    worker.start()

    image = np.arange(6, dtype=np.uint8).reshape(2, 3)
    sink: DataSink = FijiStreamingBackend(transport_config=ZMQConfig(shared_ack_port=ack_port))
    try:
        sink.save_batch(
            data_list=[image, "ignored_sidecar"],
            identifiers=["A01_s001_w1.tif", "A01_s001_notes.txt"],
            **_live_stream_kwargs(viewer_port),
        )
        worker.join(timeout=5.0)
        assert not worker.is_alive()
        assert len(copied_arrays) == 1
        np.testing.assert_array_equal(copied_arrays[0], image)
        assert sink._shared_memory_blocks == {}
    finally:
        sink.cleanup()
        GlobalAckListener().stop()
        rep.close(linger=0)
        ctx.term()
