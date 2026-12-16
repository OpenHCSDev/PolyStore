"""Shared receiver-core utilities for streaming viewers."""

from polystore.streaming.receivers.core.batch_engine import DebouncedBatchEngine
from polystore.streaming.receivers.core.window_projection import (
    GroupedWindowItems,
    WindowProjectionPayloadProvider,
    WindowProjectionSource,
    group_items_into_windows,
)

__all__ = [
    "DebouncedBatchEngine",
    "GroupedWindowItems",
    "WindowProjectionPayloadProvider",
    "WindowProjectionSource",
    "group_items_into_windows",
]
