"""Nominal transport helpers for blocking viewer stream backends."""

from __future__ import annotations

import copy
from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import Enum
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    ClassVar,
    Self,
    TypeAlias,
)

from metaclass_registry import AutoRegisterMeta

if TYPE_CHECKING:
    from multiprocessing import shared_memory
from zmqruntime.config import ZMQConfig
from zmqruntime.transfer import TransferPayload
from zmqruntime.viewer_protocol import (
    ViewerBatchContextWireField,
    ViewerBatchDisplayPayload,
    ViewerBatchItemPayload,
    ViewerTransportEndpoint,
    ViewerWireMapping,
    ViewerWirePayload,
    ViewerWireValue,
)

from polystore.streaming.identity import StreamProducerIdentity
from polystore.streaming_constants import StreamingDataType

DisplayComponentToken: TypeAlias = str | Enum
DisplayModeToken: TypeAlias = str | Enum | None
ViewerIndexedComponentMetadata: TypeAlias = Sequence[ViewerWireMapping]
ViewerPathComponentMetadata: TypeAlias = Mapping[str, ViewerWireMapping]


class ViewerDisplayConfigABC(ABC):
    """Display-config surface required by viewer streaming backends."""

    COMPONENT_ORDER: Sequence[DisplayComponentToken]

    @abstractmethod
    def component_modes(self) -> Mapping[DisplayComponentToken, DisplayModeToken]:
        """Return mode assignments by display component."""

    @abstractmethod
    def display_payload_extra(self) -> ViewerWireMapping:
        """Project backend-specific display fields onto the viewer wire payload."""


class ViewerFilenameParseResultABC(ABC):
    """Nominal parsed filename result projected explicitly onto viewer wire data."""

    @abstractmethod
    def component_wire_mapping(self) -> ViewerWireMapping:
        """Return component metadata without filename-only fields."""


class ViewerFilenameParserABC(ABC):
    """Filename parser surface needed by viewer streaming metadata."""

    @abstractmethod
    def parse_filename(self, filename: str) -> ViewerFilenameParseResultABC | None:
        """Return a nominal component result parsed from a filename."""


class ViewerMetadataHandlerABC(ABC):
    """Metadata-handler surface needed by viewer component labels."""

    dataset_root: str | Path | None

    def at(self, dataset_root: str | Path | None) -> Self:
        """A copy of this ViewerMetadataHandlerABC bound to one `dataset_root`."""

        bound = copy.copy(self)
        bound.dataset_root = dataset_root
        return bound

    @abstractmethod
    def get_component_values(
        self,
        component_name: str,
    ) -> ViewerWireValue:
        """Return display-name metadata for one component."""


class ViewerSourceHandlerABC(ABC):
    """Microscope-handler surface used by viewer streaming."""

    parser: ViewerFilenameParserABC
    metadata_handler: ViewerMetadataHandlerABC


class ViewerTransportConfigSelection(ABC, metaclass=AutoRegisterMeta):
    """Nominal selection of the transport config used for one stream request."""

    __registry_key__ = "registry_key"
    registry_key: ClassVar[str | None] = None

    @classmethod
    def select(cls, value) -> ViewerTransportConfigSelection:
        if isinstance(value, cls):
            return value
        for selection_type in cls.__registry__.values():
            if selection_type.accepts(value):
                return selection_type.from_raw(value)
        raise TypeError(
            "transport_config must be a ZMQConfig, " "ViewerTransportConfigSelection, or None."
        )

    @classmethod
    @abstractmethod
    def accepts(cls, value) -> bool:
        """Return whether this registered selection can adapt the raw value."""

    @classmethod
    @abstractmethod
    def from_raw(cls, value) -> ViewerTransportConfigSelection:
        """Adapt the raw value into a concrete transport-config selection."""

    @abstractmethod
    def resolve(self, default_transport_config: ZMQConfig) -> ZMQConfig:
        """Return the concrete config for this request."""


@dataclass(frozen=True)
class DefaultViewerTransportConfig(ViewerTransportConfigSelection):
    """Use the backend's configured transport settings."""

    registry_key: ClassVar[str] = "default"

    @classmethod
    def accepts(cls, value) -> bool:
        return value is None

    @classmethod
    def from_raw(cls, value) -> DefaultViewerTransportConfig:
        return cls()

    def resolve(self, default_transport_config: ZMQConfig) -> ZMQConfig:
        return default_transport_config


@dataclass(frozen=True)
class ExplicitViewerTransportConfig(ViewerTransportConfigSelection):
    """Use a caller-supplied transport config for this request."""

    registry_key: ClassVar[str] = "explicit"

    config: ZMQConfig

    @classmethod
    def accepts(cls, value) -> bool:
        return isinstance(value, ZMQConfig)

    @classmethod
    def from_raw(cls, value) -> ExplicitViewerTransportConfig:
        return cls(value)

    def resolve(self, default_transport_config: ZMQConfig) -> ZMQConfig:
        return self.config



class ViewerStreamTransferPolicy(ABC):
    """Nominal transfer-payload policy for one viewer stream request."""

    @abstractmethod
    def create_transfer_payload(
        self,
        endpoint: ViewerTransportEndpoint,
        data: object,
        *,
        shm_prefix: str,
    ) -> tuple[TransferPayload, shared_memory.SharedMemory | None]:
        """Allocate or frame ``data`` for ``endpoint``."""


@dataclass(frozen=True)
class EndpointViewerTransferPolicy(ViewerStreamTransferPolicy):
    """Select same-kernel shared memory or remote wire framing from endpoint locality."""

    def create_transfer_payload(
        self,
        endpoint: ViewerTransportEndpoint,
        data: object,
        *,
        shm_prefix: str,
    ) -> tuple[TransferPayload, shared_memory.SharedMemory | None]:
        return endpoint.create_transfer_payload(
            data,
            shm_prefix=shm_prefix,
            unlink_on_read=False,
            force_remote_stream=False,
        )


@dataclass(frozen=True)
class RemoteViewerTransferPolicy(ViewerStreamTransferPolicy):
    """Frame ``data`` as a ``RemoteStreamTransferPayload`` over ``ArrayWireFrame``."""

    def create_transfer_payload(
        self,
        endpoint: ViewerTransportEndpoint,
        data: object,
        *,
        shm_prefix: str,
    ) -> tuple[TransferPayload, shared_memory.SharedMemory | None]:
        return endpoint.create_transfer_payload(
            data,
            shm_prefix=shm_prefix,
            unlink_on_read=False,
            force_remote_stream=True,
        )


DEFAULT_VIEWER_ACK_TIMEOUT_MS = 30_000


def _validated_component_metadata(
    value: ViewerWireMapping,
    *,
    source_label: str,
) -> dict[str, ViewerWireValue]:
    if not isinstance(value, Mapping):
        raise TypeError(
            "Viewer stream component metadata must be a mapping "
            f"for {source_label}; got {type(value).__name__}."
        )
    return ViewerWirePayload.mapping(
        value,
        context=f"viewer stream component metadata for {source_label}",
    )


class ViewerStreamSourceMetadata(ABC, metaclass=AutoRegisterMeta):
    """Component metadata authority for streamed source items."""

    __registry_key__ = "metadata_kind"
    __skip_if_no_key__ = True
    metadata_kind: ClassVar[str | None] = None

    @abstractmethod
    def component_metadata_for_item(
        self,
        file_path: str | Path,
        index: int,
    ) -> dict[str, ViewerWireValue]:
        """Return explicit component metadata for one batch item."""


@dataclass(frozen=True)
class BatchViewerStreamSourceMetadata(ViewerStreamSourceMetadata):
    """One component metadata payload shared by every streamed item."""

    metadata_kind: ClassVar[str] = "batch"
    component_metadata: ViewerWireMapping

    def component_metadata_for_item(
        self,
        file_path: str | Path,
        index: int,
    ) -> dict[str, ViewerWireValue]:
        return _validated_component_metadata(
            self.component_metadata,
            source_label=f"batch metadata for {file_path!r}",
        )


@dataclass(frozen=True)
class PathMappedViewerStreamSourceMetadata(ViewerStreamSourceMetadata):
    """Component metadata selected by stream item path identity."""

    metadata_kind: ClassVar[str] = "path_mapped"
    metadata_by_path: ViewerPathComponentMetadata

    def component_metadata_for_item(
        self,
        file_path: str | Path,
        index: int,
    ) -> dict[str, ViewerWireValue]:
        path = Path(file_path)
        for key in (str(file_path), path.as_posix(), path.name):
            if key in self.metadata_by_path:
                return _validated_component_metadata(
                    self.metadata_by_path[key],
                    source_label=f"path metadata for {file_path!r}",
                )
        raise KeyError(
            "Viewer stream path-mapped component metadata has no entry for " f"{file_path!r}."
        )


@dataclass(frozen=True)
class IndexedViewerStreamSourceMetadata(ViewerStreamSourceMetadata):
    """Component metadata selected by stream item batch position."""

    metadata_kind: ClassVar[str] = "indexed"
    metadata_by_index: ViewerIndexedComponentMetadata

    def component_metadata_for_item(
        self,
        file_path: str | Path,
        index: int,
    ) -> dict[str, ViewerWireValue]:
        if index >= len(self.metadata_by_index):
            raise IndexError(
                "Viewer stream indexed component metadata has no entry for "
                f"item {index} at {file_path!r}."
            )
        return _validated_component_metadata(
            self.metadata_by_index[index],
            source_label=f"indexed metadata for {file_path!r}",
        )


@dataclass(frozen=True)
class ViewerStreamProducer:
    """Exact producer identities aligned to one viewer stream batch."""

    identities: tuple[StreamProducerIdentity, ...]

    def __post_init__(self) -> None:
        if not self.identities:
            raise ValueError("ViewerStreamProducer requires at least one identity.")

    @classmethod
    def from_identity(
        cls,
        identity: StreamProducerIdentity,
    ) -> ViewerStreamProducer:
        return cls(identities=(identity,))

    @classmethod
    def from_identities(
        cls,
        identities: Sequence[StreamProducerIdentity],
    ) -> ViewerStreamProducer:
        return cls(identities=tuple(identities))

    def identity_for_item(self, index: int) -> StreamProducerIdentity:
        if len(self.identities) == 1:
            return self.identities[0]
        if index >= len(self.identities):
            raise IndexError(
                "Viewer stream producer identity count does not cover item "
                f"index {index}: {len(self.identities)} identities."
            )
        return self.identities[index]

    def for_indices(
        self,
        indices: Sequence[int],
        total_item_count: int,
    ) -> ViewerStreamProducer:
        """Return producer identities aligned to one exact batch subset."""
        if type(total_item_count) is not int or total_item_count <= 0:
            raise ValueError("Viewer stream total item count must be a positive integer.")
        normalized = tuple(indices)
        if not normalized:
            raise ValueError("Viewer stream producer subset cannot be empty.")
        if any(type(index) is not int for index in normalized):
            raise TypeError("Viewer stream producer indices must be exact integers.")
        if len(set(normalized)) != len(normalized):
            raise ValueError("Viewer stream producer indices must be unique.")
        if any(index < 0 or index >= total_item_count for index in normalized):
            raise IndexError("Viewer stream producer index is outside the item domain.")
        if len(self.identities) not in (1, total_item_count):
            raise ValueError(
                "Viewer stream producer identities must be singleton or cover "
                "the complete item domain."
            )
        if len(self.identities) == 1:
            return self
        return ViewerStreamProducer.from_identities(
            tuple(self.identities[index] for index in normalized)
        )

    def batch_item_payload(
        self,
        *,
        stream_source: ViewerStreamSource,
        item_payload: ViewerWireMapping,
        streaming_data_type: StreamingDataType,
        file_path: str | Path,
        index: int,
        image_id: str,
    ) -> ViewerBatchItemPayload:
        collisions = frozenset(item_payload).intersection(stream_source.item_fields)
        if collisions:
            raise ValueError(
                "Viewer stream source item fields collide with backend payload "
                f"fields: {sorted(collisions)!r}."
            )
        return ViewerBatchItemPayload.from_parts(
            item_payload={**item_payload, **stream_source.item_fields},
            data_type=streaming_data_type.value,
            metadata=stream_source.metadata.component_metadata_for_item(file_path, index),
            producer_identity=self.identity_for_item(index).to_payload(),
            image_id=image_id,
        )


@dataclass(frozen=True)
class ViewerStreamItemPayload:
    """Typed item payload produced by a concrete viewer streaming backend."""

    item_payload: ViewerWireMapping
    streaming_data_type: StreamingDataType
    allocated_shm_names: tuple[str, ...] = ()

    @property
    def wire_data_type(self) -> str:
        return self.streaming_data_type.value


@dataclass(frozen=True)
class ViewerStreamSourceIdentity:
    """Stable source identity shared by all stream batches for one dataset."""

    source_handler: ViewerSourceHandlerABC
    dataset_root: str | Path | None = None


class ViewerStreamKwarg(str, Enum):
    """Raw kwarg names accepted at the top-level viewer stream boundary."""

    STREAM_REQUEST = "stream_request"


@dataclass(frozen=True)
class ViewerStreamSource:
    """Source provenance and metadata authority for one viewer stream."""

    identity: ViewerStreamSourceIdentity
    metadata: ViewerStreamSourceMetadata
    item_fields: ViewerWireMapping = field(default_factory=dict)


@dataclass(frozen=True)
class ViewerStreamDisplaySemantics:
    """Normalized display-axis semantics for a viewer stream request."""

    display_config: ViewerDisplayConfigABC

    @property
    def component_order(self) -> tuple[str, ...]:
        return tuple(str(component) for component in self.display_config.COMPONENT_ORDER)

    @property
    def component_modes(self) -> dict[str, str]:
        return {
            str(component): str(mode.value if isinstance(mode, Enum) else mode)
            for component, mode in self.display_config.component_modes().items()
        }

    def batch_display_payload(
        self,
        extra: Mapping[str | Enum, ViewerWireValue] | None = None,
    ) -> ViewerBatchDisplayPayload:
        if extra is None:
            extra_payload: dict[str | Enum, ViewerWireValue] = {}
        else:
            extra_payload = dict(extra)
        return ViewerBatchDisplayPayload(
            component_modes=self.component_modes,
            component_order=self.component_order,
            extra=extra_payload,
        )


@dataclass(frozen=True, kw_only=True, slots=True)
class ViewerStreamMessageContext:
    """Viewer message context carried through stream request boundaries."""

    message_extra: ViewerWireMapping | None = None
    images_dir: str | None = None

    def message_extra_payload(self) -> dict[str, ViewerWireValue]:
        if self.message_extra is None:
            return {}
        return ViewerWirePayload.mapping(
            self.message_extra,
            context="viewer message extra",
        )

    def message_extra_payload_with_images_dir(self) -> dict[str, ViewerWireValue]:
        payload = self.message_extra_payload()
        payload[ViewerBatchContextWireField.IMAGES_DIR.value] = self.images_dir
        return payload


@dataclass(frozen=True, kw_only=True)
class ViewerStreamRequest(ViewerStreamMessageContext):
    """Typed view of backend kwargs at the viewer streaming boundary."""

    viewer_transport: ViewerTransportEndpoint
    display_config: ViewerDisplayConfigABC
    source: ViewerStreamSource
    producer: ViewerStreamProducer
    transport_config: ViewerTransportConfigSelection = DefaultViewerTransportConfig()
    transfer_policy: ViewerStreamTransferPolicy = EndpointViewerTransferPolicy()

    @classmethod
    def from_message_context(
        cls,
        *,
        message_context: ViewerStreamMessageContext,
        viewer_transport: ViewerTransportEndpoint,
        display_config: ViewerDisplayConfigABC,
        source: ViewerStreamSource,
        producer: ViewerStreamProducer,
        transport_config: ViewerTransportConfigSelection = DefaultViewerTransportConfig(),
        transfer_policy: ViewerStreamTransferPolicy = EndpointViewerTransferPolicy(),
    ) -> ViewerStreamRequest:
        return cls(
            viewer_transport=viewer_transport,
            display_config=display_config,
            source=source,
            producer=producer,
            transport_config=transport_config,
            transfer_policy=transfer_policy,
            message_extra=message_context.message_extra,
            images_dir=message_context.images_dir,
        )

    @property
    def display_semantics(self) -> ViewerStreamDisplaySemantics:
        return ViewerStreamDisplaySemantics(self.display_config)


ViewerStreamKwargPayloadMapping: TypeAlias = Mapping[
    str,
    "ViewerStreamRequest",
]


@dataclass(frozen=True)
class ViewerStreamBackendKwargs:
    """The only accepted FileManager kwarg payload for viewer stream backends."""

    stream_request: ViewerStreamRequest

    @classmethod
    def from_kwargs(
        cls,
        kwargs: ViewerStreamKwargPayloadMapping,
    ) -> ViewerStreamBackendKwargs:
        expected = frozenset((ViewerStreamKwarg.STREAM_REQUEST.value,))
        actual = frozenset(kwargs)
        if actual != expected:
            raise ValueError("Viewer stream backends require exactly one kwarg: stream_request")
        value = kwargs[ViewerStreamKwarg.STREAM_REQUEST.value]
        if not isinstance(value, ViewerStreamRequest):
            raise TypeError("stream_request must be a ViewerStreamRequest instance")
        return cls(value)

    def to_kwargs(self) -> dict[str, ViewerStreamRequest]:
        return {ViewerStreamKwarg.STREAM_REQUEST.value: self.stream_request}

    def with_item_fields(
        self,
        item_fields: ViewerWireMapping,
    ) -> ViewerStreamBackendKwargs:
        """Return this stream request with fields shared by every batch item."""

        stream_request = self.stream_request
        source = replace(
            stream_request.source,
            item_fields=ViewerWirePayload.mapping(
                item_fields,
                context="viewer stream item fields",
            ),
        )
        return type(self)(replace(stream_request, source=source))

    def with_single_item_source(
        self,
        component_metadata: ViewerWireMapping,
        item_fields: ViewerWireMapping,
    ) -> ViewerStreamBackendKwargs:
        """Return metadata and declared fields for one streamed item."""
        stream_request = self.with_item_fields(item_fields).stream_request
        source = replace(
            stream_request.source,
            metadata=BatchViewerStreamSourceMetadata(
                component_metadata=ViewerWirePayload.mapping(
                    component_metadata,
                    context="single-item viewer stream component metadata",
                ),
            ),
        )
        return type(self)(replace(stream_request, source=source))
