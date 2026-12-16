"""
Batch processors for streaming receivers.

Provides reusable batching and debouncing logic for Fiji and Napari viewers.
"""

from polystore.streaming.receivers.core import (
    DebouncedBatchEngine,
    GroupedWindowItems,
    WindowProjectionPayloadProvider,
    WindowProjectionSource,
    group_items_into_windows,
)
from polystore.streaming.receivers.napari import (
    NapariBatchProcessor,
    build_route_key,
)

__all__ = [
    "DebouncedBatchEngine",
    "GroupedWindowItems",
    "WindowProjectionPayloadProvider",
    "WindowProjectionSource",
    "group_items_into_windows",
    "NapariBatchProcessor",
    "build_route_key",
]
