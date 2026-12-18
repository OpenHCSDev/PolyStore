"""Focused PNG format registration and round-trip coverage."""

from pathlib import Path

import numpy as np
import pytest

from polystore.disk import DiskBackend
from polystore.formats import FileFormat


@pytest.mark.parametrize(
    "source",
    [
        np.arange(63, dtype=np.uint8).reshape(7, 9),
        np.arange(189, dtype=np.uint8).reshape(7, 9, 3),
        np.arange(252, dtype=np.uint8).reshape(7, 9, 4),
    ],
    ids=["grayscale", "rgb", "rgba"],
)
def test_png_round_trip_preserves_pixels_shape_and_dtype(
    tmp_path: Path,
    source: np.ndarray,
):
    backend = DiskBackend()
    path = tmp_path / "pixels.png"

    backend.save(source, path)
    loaded = backend.load(path)

    assert loaded.shape == source.shape
    assert loaded.dtype == source.dtype
    np.testing.assert_array_equal(loaded, source)


def test_png_writer_uses_lossless_compression_level_one(monkeypatch, tmp_path: Path):
    calls = []

    def record_imwrite(path, data, **kwargs):
        calls.append((path, np.asarray(data), kwargs))

    class ImageIOModule:
        imwrite = staticmethod(record_imwrite)

    def load_dependency(file_format):
        assert file_format is FileFormat.PNG
        return ImageIOModule

    monkeypatch.setattr(FileFormat, "load_dependency", load_dependency)
    source = np.arange(12, dtype=np.uint8).reshape(3, 4)
    path = tmp_path / "pixels.png"

    DiskBackend().save(source, path)

    assert len(calls) == 1
    assert calls[0][0] == path
    np.testing.assert_array_equal(calls[0][1], source)
    assert calls[0][2] == {"compress_level": 1}
