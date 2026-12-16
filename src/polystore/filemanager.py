"""
FileManager directory operations.

This module contains the directory-related methods of the FileManager class,
including directory listing, existence checking, mkdir, symlink, and mirror operations.
"""

from __future__ import annotations


import logging
import re
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from polystore.backend_registry import STORAGE_BACKENDS
from .base import (
    BackendBase,
    DataSink,
    DataSource,
    ImageSamplingRequest,
    ImageSamplingResult,
    PicklableBackend,
)
from polystore.constants import Backend

if TYPE_CHECKING:
    import numpy as np

from .exceptions import StorageResolutionError
from .formats import DEFAULT_IMAGE_EXTENSIONS
from .virtual_workspace import SourcePixelRef

logger = logging.getLogger(__name__)


def natural_sort_key(text: str | Path) -> list[str | int]:
    """Generate a natural sorting key for a string or Path."""
    return [int(part) if part.isdigit() else part for part in re.split(r"(\d+)", str(text))]


def natural_sort(items: list[str | Path]) -> list[str | Path]:
    """Sort strings or Paths using natural ordering."""
    return sorted(items, key=natural_sort_key)


class FileManager:

    def __init__(self, registry):
        """
        Initialize the file manager.

        Args:
            registry: Registry for storage backends. Must be provided.

        Raises:
            ValueError: If registry is not provided.

        Note:
            This class is a backend-agnostic router. It maintains no default backend
            or fallback behavior, and all state is instance-local and declarative.
            Each operation must explicitly specify which backend to use.

        Thread Safety:
            Each FileManager instance must be scoped to a single execution context.
            Do NOT share FileManager instances across pipelines or threads.
            For isolation, create a dedicated registry for each FileManager.
        """
        # Validate registry parameter
        if registry is None:
            raise ValueError(
                "Registry must be provided to FileManager. Default fallback has been removed."
            )

        self.registry = dict(registry)
        self._bind_registry()
        logger.debug("FileManager initialized with registry")

    def __getstate__(self) -> dict[str, Any]:
        picklable_backends = {}
        for backend_key, backend_instance in self.registry.items():
            is_picklable, params = backend_instance.serialized_connection_params()
            if is_picklable:
                picklable_backends[backend_key] = params
        return {
            "registered_backend_keys": tuple(self.registry),
            "picklable_backends": picklable_backends,
        }

    def __setstate__(self, state: dict[str, Any]) -> None:

        STORAGE_BACKENDS._discover()
        registered_keys = tuple(state["registered_backend_keys"])
        picklable_backends = state["picklable_backends"]
        registry = {}
        for backend_key in registered_keys:
            backend_class = STORAGE_BACKENDS[backend_key]
            if backend_key in picklable_backends:
                if not issubclass(backend_class, PicklableBackend):
                    raise TypeError(
                        f"Backend {backend_key!r} serialized connection parameters "
                        "without declaring PicklableBackend."
                    )
                registry[backend_key] = backend_class.from_connection_params(
                    picklable_backends[backend_key]
                )
            else:
                registry[backend_key] = backend_class()
        self.registry = registry
        self._bind_registry()

    def register_backend(self, name: str, backend: BackendBase) -> None:
        """Register one backend in this execution-local registry and rebind it."""
        normalized_name = Backend.normalize_name(name)
        if not normalized_name:
            raise ValueError("Backend name cannot be empty.")
        self.registry[normalized_name] = backend
        self._bind_registry()

    def _bind_registry(self) -> None:
        for backend in self.registry.values():
            backend.bind_registry(self.registry)

    def _get_backend(self, backend_name: str) -> BackendBase:
        """
        Get a backend by name.

        This method uses the instance registry to get the backend instance directly.
        All FileManagers that use the same registry share the same backend instances.

        Returns the nominal backend instance. Unsupported operations fail at the
        corresponding DataSource or DataSink boundary.

        Args:
            backend_name: Name of the backend to get (e.g., "disk", "memory", "zarr")

        Returns:
            The backend instance.

        Raises:
            StorageResolutionError: If the backend is not found in the registry

        Thread Safety:
            Backend instances are shared across all FileManager instances that use
            the same registry. This ensures shared state (especially for memory backend).
        """
        # Normalize backend name
        if backend_name is None:
            raise StorageResolutionError("Backend name must be provided")
        backend_name = Backend.normalize_name(backend_name)

        try:
            # Get the backend instance from the registry dictionary
            if backend_name not in self.registry:
                raise KeyError(f"Backend '{backend_name}' not found in registry")

            # Return the backend instance directly
            return self.registry[backend_name]
        except Exception as e:
            raise StorageResolutionError(f"Failed to get backend '{backend_name}': {e}") from e

    def resolve_address(
        self,
        backend_address: str | Path,
        backend: str,
        *,
        base_path: str | Path,
    ) -> str | Path:
        """Delegate backend-owned address resolution to one registered data source."""
        backend_instance = self._get_backend(backend)
        if not isinstance(backend_instance, DataSource):
            raise StorageResolutionError(f"Backend {backend!r} is not a DataSource.")
        return backend_instance.resolve_address(
            backend_address,
            base_path=Path(base_path),
        )

    def resolve_listed_address(
        self,
        listed_address: str | Path,
        backend: str,
        *,
        directory: str | Path,
    ) -> str | Path:
        """Delegate listing-entry resolution to its registered backend owner."""

        return self._get_backend(backend).resolve_listed_address(
            listed_address,
            directory=directory,
        )

    def source_path(
        self,
        backend_address: str | Path,
        backend: str,
        *,
        base_path: str | Path,
    ) -> str | Path:
        """Delegate physical source-path projection to the address owner."""

        backend_instance = self._get_backend(backend)
        if not isinstance(backend_instance, DataSource):
            raise StorageResolutionError(f"Backend {backend!r} is not a DataSource.")
        return backend_instance.source_path(
            backend_address,
            base_path=Path(base_path),
        )

    def physical_source_path(
        self,
        backend_address: str | Path,
        backend: str,
        *,
        base_path: str | Path,
    ) -> str | Path | None:
        """Return the backend-owned physical source path when one exists."""

        return self._get_backend(backend).physical_source_path(
            backend_address,
            base_path=Path(base_path),
        )

    def source_image_dtype(
        self, backend_address: str | Path, backend: str, *, base_path: str | Path
    ) -> np.dtype:
        """Read an image dtype through its nominal source owner without pixels."""
        source = self._get_backend(backend)
        if not isinstance(source, DataSource):
            raise StorageResolutionError(f"Backend {backend!r} is not a DataSource.")
        return source.source_image_dtype(backend_address, base_path=Path(base_path))

    def read_verified_source_bytes(
        self,
        backend_address: str | Path,
        backend: str,
        *,
        base_path: str | Path,
        expected_sha256: str,
        max_bytes: int = DataSource.VERIFIED_RESOURCE_MAX_BYTES,
    ) -> bytes:
        """Delegate bounded, hash-verified physical bytes to their source owner."""
        source = self._get_backend(backend)
        if not isinstance(source, DataSource):
            raise StorageResolutionError(f"Backend {backend!r} is not a DataSource.")
        return source.read_verified_source_bytes(
            backend_address,
            base_path=Path(base_path),
            expected_sha256=expected_sha256,
            max_bytes=max_bytes,
        )

    def image_serialization_preserves_values(
        self, backend: str, authored_dtype: np.dtype, stored_dtype: np.dtype
    ) -> bool:
        sink = self._get_backend(backend)
        if not isinstance(sink, DataSink):
            raise StorageResolutionError(f"Backend {backend!r} is not a DataSink.")
        return sink.image_serialization_preserves_values(authored_dtype, stored_dtype)

    def load_text(self, file_path: str | Path, backend: str) -> str:
        """Read exact stored text through the declared source backend."""
        source = self._get_backend(backend)
        if not isinstance(source, DataSource):
            raise StorageResolutionError(f"Backend {backend!r} is not a DataSource.")
        return source.load_text(file_path)

    def load(self, file_path: str | Path, backend: str, **kwargs) -> Any:
        """
        Load data from a file using the specified backend.

        This method assumes the file path is already backend-compatible and performs no inference or fallback.
        All semantic validation and file format decoding must occur within the backend.

        Args:
        file_path: Path to the file to load (str or Path)
        backend: Backend enum to use for loading (StorageBackendType.DISK, etc.) — POSITIONAL argument
        **kwargs: Additional keyword arguments passed to the backend's load method

        Returns:
        Any: The loaded data object

        Raises:
        StorageResolutionError: If the backend is not supported or load fails
        """

        try:
            backend_instance = self._get_backend(backend)
            return backend_instance.load(file_path, **kwargs)
        except StorageResolutionError:  # Allow specific backend errors to propagate
            raise
        except Exception as e:
            logger.error(
                f"Unexpected error during load from {file_path} with backend {backend}: {e}",
                exc_info=True,
            )
            raise StorageResolutionError(
                f"Failed to load file at {file_path} using backend '{backend}'"
            ) from e

    def sample(
        self,
        file_path: str | Path,
        backend: str,
        request: ImageSamplingRequest,
    ) -> ImageSamplingResult:
        """Sample one image through the selected data source's public contract."""

        try:
            backend_instance = self._get_backend(backend)
            if not isinstance(backend_instance, DataSource):
                raise StorageResolutionError(f"Backend {backend!r} is not a DataSource.")
            return backend_instance.sample(file_path, request)
        except StorageResolutionError:
            raise
        except Exception as exc:
            logger.error(
                "Unexpected error during sampling from %s with backend %s: %s",
                file_path,
                backend,
                exc,
                exc_info=True,
            )
            raise StorageResolutionError(
                f"Failed to sample file at {file_path} using backend " f"'{backend}': {exc}"
            ) from exc

    def sample_source_ref(
        self,
        source_ref: SourcePixelRef,
        *,
        base_path: str | Path,
        request: ImageSamplingRequest,
    ) -> ImageSamplingResult:
        """Sample one exact backend-owned source pixel reference."""

        if not isinstance(source_ref, SourcePixelRef):
            raise TypeError("source_ref must be SourcePixelRef.")
        return source_ref.sample(
            self.registry,
            base_path=Path(base_path),
            request=request,
        )

    def save(self, data: Any, output_path: str | Path, backend: str, **kwargs) -> None:
        """
        Save data to a file using the specified backend.

        This method performs no semantic transformation, format inference, or fallback logic.
        It assumes the output path and data are valid and structurally aligned with the backend’s expectations.

        Args:
        data: The data object to save (e.g., np.ndarray, torch.Tensor, dict, etc.)
        output_path: Destination path to write to (str or Path)
        backend: Backend enum to use for saving (StorageBackendType.DISK, etc.) — POSITIONAL argument
        **kwargs: Additional keyword arguments passed to the backend's save method

        Raises:
        StorageResolutionError: If the backend is not supported or save fails
        """

        try:
            backend_instance = self._get_backend(backend)

            backend_instance.save(data, output_path, **kwargs)
        except (
            StorageResolutionError
        ):  # Allow specific backend errors to propagate if they are StorageResolutionError
            raise
        except Exception as e:
            logger.error(
                f"Unexpected error during save to {output_path} with backend {backend}: {e}",
                exc_info=True,
            )
            raise StorageResolutionError(
                f"Failed to save data to {output_path} using backend '{backend}'"
            ) from e

    def contextual_save_kwargs(
        self,
        backend: str,
        *,
        images_dir: str | None,
    ) -> Mapping[str, Any]:
        """Return save context declared by one destination backend."""

        backend_instance = self._get_backend(backend)
        if not isinstance(backend_instance, DataSink):
            raise StorageResolutionError(f"Backend {backend!r} is not a DataSink.")
        return backend_instance.contextual_save_kwargs(
            images_dir=images_dir,
        )

    def load_batch(self, file_paths: list[str | Path], backend: str, **kwargs) -> list[Any]:
        """
        Load multiple files using the specified backend.

        Args:
            file_paths: List of file paths to load
            backend: Backend to use for loading
            **kwargs: Additional keyword arguments passed to the backend's load_batch method

        Returns:
            List of loaded data objects in the same order as file_paths

        Raises:
            StorageResolutionError: If the backend is not supported or load fails
        """
        try:
            backend_instance = self._get_backend(backend)
            return backend_instance.load_batch(file_paths, **kwargs)
        except StorageResolutionError:
            raise
        except Exception as e:
            logger.error(
                f"Unexpected error during batch load with backend {backend}: {e}",
                exc_info=True,
            )
            raise StorageResolutionError(
                f"Failed to load batch of {len(file_paths)} files using backend '{backend}'"
            ) from e

    def save_batch(
        self,
        data_list: list[Any],
        output_paths: list[str | Path],
        backend: str,
        **kwargs,
    ) -> None:
        """
        Save multiple data objects using the specified backend.

        Args:
            data_list: List of data objects to save
            output_paths: List of destination paths (must match length of data_list)
            backend: Backend to use for saving
            **kwargs: Additional keyword arguments passed to the backend's save_batch method

        Raises:
            StorageResolutionError: If the backend is not supported or save fails
            ValueError: If data_list and output_paths have different lengths
        """
        try:
            backend_instance = self._get_backend(backend)
            backend_instance.save_batch(data_list, output_paths, **kwargs)
        except StorageResolutionError:
            raise
        except Exception as e:
            logger.error(
                f"Unexpected error during batch save with backend {backend}: {e}",
                exc_info=True,
            )
            raise StorageResolutionError(
                f"Failed to save batch of {len(data_list)} files using backend '{backend}'"
            ) from e

    def list_image_files(
        self,
        directory: str | Path,
        backend: str,
        pattern: str = None,
        extensions: set[str] = DEFAULT_IMAGE_EXTENSIONS,
        recursive: bool = False,
    ) -> list[str]:
        """
        List all image files in a directory using the specified backend.

        This method performs no semantic validation, normalization, or naming enforcement on the input path.
        It assumes the caller has provided a valid, backend-compatible path and merely dispatches it for execution.

        Note: ONLY backend is a POSITIONAL argument. Other parameters may remain as kwargs.

        Args:
            directory: Directory to search (str or Path)
            backend: Backend to use for listing ('disk', 'memory', 'zarr') - POSITIONAL
            pattern: Pattern to filter files (e.g., "*.tif") - can be keyword arg
            extensions: Set of file extensions to filter by - can be keyword arg
            recursive: Whether to search recursively - can be keyword arg

        Returns:
            List of string paths for image files found

        Raises:
            StorageResolutionError: If the backend is not supported
            TypeError: If directory is not a valid path type
            PathMismatchError: If the path scheme doesn't match the expected scheme for the backend
        """
        backend_instance = self._get_backend(backend)

        files = backend_instance.list_files(str(directory), pattern, extensions, recursive)
        return natural_sort([str(path) for path in files])

    def list_files(
        self,
        directory: str | Path,
        backend: str,
        pattern: str = None,
        extensions: set[str] = None,
        recursive: bool = False,
        **kwargs,
    ) -> list[str]:
        """
        List all files in a directory using the specified backend.

        This method performs no semantic validation, normalization, or naming enforcement on the input path.
        It assumes the caller has provided a valid, backend-compatible path and merely dispatches it for execution.

        Note: ONLY backend is a POSITIONAL argument. Other parameters may remain as kwargs.

        Args:
            directory: Directory to search (str or Path)
            backend: Backend to use for listing ('disk', 'memory', 'zarr', 'omero_local') - POSITIONAL
            pattern: Pattern to filter files (e.g., "*.txt") - can be keyword arg
            extensions: Set of file extensions to filter by - can be keyword arg
            recursive: Whether to search recursively - can be keyword arg
            **kwargs: Backend-specific arguments (e.g., plate_id for OMERO)

        Returns:
            List of string paths for files found

        Raises:
            StorageResolutionError: If the backend is not supported
            TypeError: If directory is not a valid path type or required kwargs missing
            PathMismatchError: If the path scheme doesn't match the expected scheme for the backend
        """
        # Get backend instance
        backend_instance = self._get_backend(backend)

        files = backend_instance.list_files(
            str(directory), pattern, extensions, recursive, **kwargs
        )
        return natural_sort(files)

    def find_file_recursive(self, directory: str | Path, filename: str, backend: str) -> str | None:
        """
        Find a file recursively in a directory using the specified backend.

        This is a convenience method that uses list_files with recursive=True and filters for the specific filename.

        Args:
            directory: Directory to search (str or Path)
            filename: Name of the file to find
            backend: Backend to use for listing ('disk', 'memory', 'zarr') - POSITIONAL

        Returns:
            String path to the file if found, None otherwise

        Raises:
            StorageResolutionError: If the backend is not supported
            TypeError: If directory is not a valid path type
            PathMismatchError: If the path scheme doesn't match the expected scheme for the backend
        """
        # List all files recursively
        all_files = self.list_files(directory, backend, recursive=True)

        # Filter for the specific filename
        for file_path in all_files:
            if Path(file_path).name == filename:
                return file_path

        # File not found
        return None

    def list_dir(self, path: str | Path, backend: str) -> list[str]:
        if not isinstance(path, (str, Path)):
            raise TypeError(f"Expected str or Path, got {type(path)}")

        path = str(path)
        backend_instance = self._get_backend(backend)

        try:
            entries = backend_instance.list_dir(str(path))
            return natural_sort(entries)
        except (FileNotFoundError, NotADirectoryError):
            # Let these bubble up for structural truth-checking
            raise
        except Exception as e:
            # Optional trace wrapper, no type mutation
            raise RuntimeError(
                f"Unexpected failure in list_dir({path}) for backend {backend}"
            ) from e

    def ensure_directory(self, directory: str | Path, backend: str) -> str:
        """
        Ensure a directory exists, creating it if necessary.

        This method performs no semantic validation, normalization, or naming enforcement on the input path.
        It assumes the caller has provided a valid, backend-compatible path and merely dispatches it for execution.

        Note: ONLY backend is a POSITIONAL argument. All parameters are required.

        Args:
            directory: Directory to ensure exists (str or Path)
            backend: Backend to use for directory operations ('disk', 'memory', 'zarr') - POSITIONAL

        Returns:
            String path to the directory

        Raises:
            StorageResolutionError: If the backend is not supported
            TypeError: If directory is not a valid path type
            PathMismatchError: If the path scheme doesn't match the expected scheme for the backend
        """
        # Get backend instance
        backend_instance = self._get_backend(backend)

        # Ensure directory
        return backend_instance.ensure_directory(str(directory))

    def exists(self, path: str | Path, backend: str) -> bool:
        """
        Check if a path exists.

        This method performs no semantic validation, normalization, or naming enforcement on the input path.
        It assumes the caller has provided a valid, backend-compatible path and merely dispatches it for execution.

        Note: ONLY backend is a POSITIONAL argument. All parameters are required.

        Args:
            path: Path to check (str or Path)
            backend: Backend to use for checking ('disk', 'memory', 'zarr') - POSITIONAL

        Returns:
            True if the path exists, False otherwise

        Raises:
            StorageResolutionError: If the backend is not supported
            TypeError: If path is not a valid path type
            PathMismatchError: If the path scheme doesn't match the expected scheme for the backend
        """
        # Get backend instance
        backend_instance = self._get_backend(backend)

        # Check if path exists
        return backend_instance.exists(str(path))

    def create_symlink(
        self,
        source_path: str | Path,
        symlink_path: str | Path,
        backend: str,
        overwrite_symlinks_only: bool = False,
    ) -> bool:
        """
        Create a symbolic link from source_path to symlink_path.

        This method performs no semantic validation, normalization, or naming enforcement on the input paths.
        It assumes the caller has provided valid, backend-compatible paths and merely dispatches them for execution.

        Note: ONLY backend is a POSITIONAL argument. All parameters are required.

        Args:
            source_path: Path to the source file or directory (str or Path)
            symlink_path: Path where the symlink should be created (str or Path)
            backend: Backend to use for symlink creation ('disk', 'memory', 'zarr') - POSITIONAL
            overwrite_symlinks_only: If True, only allow overwriting existing symlinks (not regular files)

        Returns:
            bool: True if successful, False otherwise

        Raises:
            StorageResolutionError: If the backend is not supported
            FileExistsError: If target exists and is not a symlink when overwrite_symlinks_only=True
            VFSTypeError: If source_path or symlink_path cannot be converted to internal path format
            PathMismatchError: If the path scheme doesn't match the expected scheme for the backend
        """
        # Get backend instance
        backend_instance = self._get_backend(backend)

        # Check if target exists and handle overwrite policy
        try:
            if backend_instance.exists(str(symlink_path)):
                if overwrite_symlinks_only:
                    # Check if existing target is a symlink
                    if not self.is_symlink(symlink_path, backend):
                        raise FileExistsError(
                            f"Target exists and is not a symlink (overwrite_symlinks_only=True): {symlink_path}"
                        )
                    # Target is a symlink, allow overwrite
                    backend_instance.create_symlink(
                        str(source_path), str(symlink_path), overwrite=True
                    )
                else:
                    # No overwrite allowed
                    raise FileExistsError(f"Target already exists: {symlink_path}")
            else:
                # Target doesn't exist, create new symlink
                backend_instance.create_symlink(
                    str(source_path), str(symlink_path), overwrite=False
                )

            return True
        except FileExistsError:
            # Re-raise FileExistsError from our check or from backend
            raise
        except Exception as e:
            raise StorageResolutionError(
                f"Failed to create symlink from {source_path} to {symlink_path} with backend {backend}"
            ) from e

    def delete(self, path: str | Path, backend: str, recursive: bool = False) -> bool:
        """
        Delete a file or directory.

        This method performs no semantic validation, normalization, or naming enforcement on the input path.
        It assumes the caller has provided a valid, backend-compatible path and merely dispatches it for execution.

        Note: ONLY backend is a POSITIONAL argument. All parameters are required.

        Args:
            path: Path to the file or directory to delete (str or Path)
            backend: Backend to use for deletion ('disk', 'memory', 'zarr') - POSITIONAL

        Returns:
            True if successful, False otherwise

        Raises:
            StorageResolutionError: If the backend is not supported
            FileNotFoundError: If the file does not exist
            TypeError: If the path is not a valid path type
        """
        # Get backend instance
        backend_instance = self._get_backend(backend)

        # Delete the file or directory
        try:
            # No virtual path conversion needed
            return backend_instance.delete(str(path))
        except Exception as e:
            raise StorageResolutionError(f"Failed to delete {path} with backend {backend}") from e

    def delete_all(self, path: str | Path, backend: str) -> bool:
        """
        Recursively delete a file, symlink, or directory at the given path.

        This method performs no fallback, coercion, or resolution — it dispatches to the backend.
        All resolution and deletion behavior must be encoded in the backend's `delete_all()` method.

        Args:
            path: The path to delete
            backend: The backend key (e.g., 'disk', 'memory', 'zarr')

        Returns:
            True if successful

        Raises:
            StorageResolutionError: If the backend operation fails
            FileNotFoundError: If the path does not exist
            TypeError: If the path is not a str or Path
        """
        backend_instance = self._get_backend(backend)
        path_str = str(path)

        try:
            backend_instance.delete_all(path_str)
            return True
        except Exception as e:
            raise StorageResolutionError(
                f"Failed to delete_all({path_str}) using backend '{backend}'"
            ) from e

    def copy(self, source_path: str | Path, dest_path: str | Path, backend: str) -> bool:
        """
        Copy a file, directory, or symlink from source_path to dest_path using the given backend.

        - Will NOT overwrite existing files/directories.
        - Handles symlinks as first-class objects (not dereferenced).
        - Raises on broken links or mismatched structure.

        Raises:
            FileExistsError: If destination exists
            FileNotFoundError: If source does not exist
            StorageResolutionError: On backend failure
        """
        backend_instance = self._get_backend(backend)

        try:
            # Prevent overwriting
            if backend_instance.exists(dest_path):
                raise FileExistsError(f"Destination already exists: {dest_path}")

            # Ensure destination parent exists
            dest_parent = Path(dest_path).parent
            self.ensure_directory(dest_parent, backend)

            # Delegate to backend-native copy
            return backend_instance.copy(str(source_path), str(dest_path))
        except Exception as e:
            raise StorageResolutionError(
                f"Failed to copy from {source_path} to {dest_path} on backend {backend}"
            ) from e

    def move(
        self,
        source_path: str | Path,
        dest_path: str | Path,
        backend: str,
        replace_symlinks: bool = False,
    ) -> bool:
        """
        Move a file, directory, or symlink from source_path to dest_path.

        - Will NOT overwrite by default.
        - Preserves symbolic identity (moves links as links).
        - Uses backend-native move if available.
        - Can optionally replace existing symlinks when replace_symlinks=True.

        Args:
            source_path: Source file or directory path
            dest_path: Destination file or directory path
            backend: Backend to use for the operation
            replace_symlinks: If True, allows overwriting existing symlinks at destination.
                            If False (default), raises FileExistsError if destination exists.

        Raises:
            FileExistsError: If destination exists and replace_symlinks=False, or if
                           destination exists and is not a symlink when replace_symlinks=True
            FileNotFoundError: If source is missing
            StorageResolutionError: On backend failure
        """
        backend_instance = self._get_backend(backend)

        try:
            # Handle destination existence based on replace_symlinks setting
            if backend_instance.exists(dest_path):
                if replace_symlinks:
                    # Check if destination is a symlink
                    if backend_instance.is_symlink(dest_path):
                        logger.debug(
                            "Destination is a symlink, removing before move: %s",
                            dest_path,
                        )
                        backend_instance.delete(dest_path)
                    else:
                        # Destination exists but is not a symlink
                        raise FileExistsError(
                            f"Destination already exists and is not a symlink: {dest_path}"
                        )
                else:
                    # replace_symlinks=False, don't allow any overwriting
                    raise FileExistsError(f"Destination already exists: {dest_path}")

            dest_parent = Path(dest_path).parent
            self.ensure_directory(dest_parent, backend)
            return backend_instance.move(str(source_path), str(dest_path))

        except Exception as e:
            raise StorageResolutionError(
                f"Failed to move from {source_path} to {dest_path} on backend {backend}"
            ) from e

    def is_file(self, path: str | Path, backend: str) -> bool:
        """
        Check if a given path is a file using the specified backend.

        Args:
            path: Path to check (raw string or Path)
            backend: Backend key ('disk', 'memory', 'zarr') — must be positional

        Returns:
            bool: True if the path is a file, False otherwise (including if path doesn't exist)
        """
        try:
            backend_instance = self._get_backend(backend)
            return backend_instance.is_file(path)
        except (FileNotFoundError, IsADirectoryError, NotADirectoryError):
            return False
        except Exception as e:
            raise StorageResolutionError(
                f"Failed to check if {path} is a file with backend '{backend}'"
            ) from e

    def is_dir(self, path: str | Path, backend: str) -> bool:
        """
        Check if a given path is a directory using the specified backend.

        Args:
            path: Path to check (raw string or Path)
            backend: Backend key ('disk', 'memory', 'zarr') — must be positional

        Returns:
            bool: True if the path is a directory, False if it's a file or doesn't exist

        Raises:
            StorageResolutionError: If resolution fails or backend misbehaves
        """
        try:
            backend_instance = self._get_backend(backend)
            return backend_instance.is_dir(path)
        except (FileNotFoundError, NotADirectoryError):
            # Return False for files or non-existent paths instead of raising
            return False
        except Exception as e:
            raise StorageResolutionError(
                f"Failed to check if {path} is a directory with backend '{backend}'"
            ) from e

    def is_symlink(self, path: str | Path, backend: str) -> bool:
        """
        Check if a given path is a symbolic link using the specified backend.

        Args:
            path: Path to check (raw string or Path)
            backend: Backend key ('disk', 'memory', 'zarr') — must be positional

        Returns:
            bool: True if the path is a symbolic link, False otherwise (including if path doesn't exist)
        """
        try:
            backend_instance = self._get_backend(backend)
            return backend_instance.is_symlink(str(path))
        except (FileNotFoundError, NotADirectoryError):
            return False
        except Exception as e:
            raise StorageResolutionError(
                f"Failed to check if {path} is a symlink with backend '{backend}'"
            ) from e
