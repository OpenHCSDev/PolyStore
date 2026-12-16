"""Doctrinal Exceptions for Structural Enforcement.

This module defines exceptions that enforce structural integrity
and prevent runtime flexibility across the VFS boundary.
"""

class StorageResolutionError(ValueError):
    """Raised when a storage key cannot be resolved to a valid VirtualPath."""
    pass


class MetadataNotFoundError(ValueError):
    """Raised when required metadata files cannot be found."""
    pass
