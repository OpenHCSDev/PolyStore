import logging
from collections.abc import Sequence
from typing import TypeVar

logger = logging.getLogger(__name__)
NapariBatchItemT = TypeVar("NapariBatchItemT")
NapariDisplayPayloadT = TypeVar("NapariDisplayPayloadT")
NapariComponentNamesMetadataT = TypeVar("NapariComponentNamesMetadataT")


class NapariBatchProcessor:
    """
    Batch processor for Napari viewer display operations.

    Napari layer mutation must run on the Qt event-loop thread. OpenHCS owns that
    Qt-thread debounce before this processor is called, so this class only
    adapts batch payloads into the server display operation.
    """

    def __init__(self, napari_server):
        """
        Initialize batch processor.

        Args:
            napari_server: Reference to NapariViewerServer for display operations
        """
        self.napari_server = napari_server
        logger.info("NapariBatchProcessor: Created")

    def add_items(
        self,
        layer_key: str,
        items: Sequence[NapariBatchItemT],
        display_payload: NapariDisplayPayloadT,
        component_names_metadata: NapariComponentNamesMetadataT,
    ) -> object:
        """
        Display items already released by the Qt-thread debounce.

        Args:
            layer_key: Unique identifier for the layer
            items: List of items to add (images or ROIs)
            display_payload: Viewer-owned display payload object
            component_names_metadata: Component name mappings for dimension labels
        """
        display_work = self.napari_server.display_layer_batch(
            layer_key=layer_key,
            items=items,
            display_payload=display_payload,
            component_names_metadata=component_names_metadata,
        )
        logger.debug(
            "NapariBatchProcessor: Added %d items to batch for layer '%s'",
            len(items),
            layer_key,
        )
        return display_work

    def flush(self) -> None:
        """Compatibility no-op; OpenHCS owns the Qt-thread debounce timer."""
