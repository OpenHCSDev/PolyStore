"""Qualify real Bio-Formats decoding and reader lifetime on multi-series TIFFs."""

import argparse
import json
import sys
from contextlib import AbstractContextManager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from types import FrameType
from typing import cast

import numpy as np
import scyjava
import tifffile

from polystore.base import ImageSamplingRequest
from polystore.bioformats_java import BioFormatsJavaContext, BioFormatsOpenedReader
from polystore.bioformats_storage import BioFormatsPlaneRef, BioFormatsStorageBackend
from polystore.constants import Backend
from polystore.exceptions import StorageResolutionError
from polystore.filemanager import FileManager


@dataclass(frozen=True)
class ReaderLifetimeReceipt:
    opens: int
    close_completions: int
    failed_opens: int
    closed_files: tuple[bool, ...]


@dataclass
class ReaderLifetime(AbstractContextManager):
    """Observe actual production returns; never replace the Java decoder."""

    readers: list[BioFormatsOpenedReader] = field(default_factory=list)
    close_completions: int = 0
    failed_opens: int = 0

    def __enter__(self):
        if sys.getprofile() is not None:
            raise RuntimeError("This qualification needs its own unprofiled process.")
        sys.setprofile(self)
        return self

    def __exit__(self, exception_type: object, exception: object, traceback: object) -> None:
        sys.setprofile(None)

    def __call__(self, frame: FrameType, event: str, argument: object) -> None:
        if event != "return":
            return
        if frame.f_code is BioFormatsJavaContext.open_reader.__code__:
            if argument is None:
                self.failed_opens += 1
            else:
                self.readers.append(cast(BioFormatsOpenedReader, argument))
        elif frame.f_code is BioFormatsOpenedReader.close.__code__:
            self.close_completions += 1

    @property
    def receipt(self) -> ReaderLifetimeReceipt:
        return ReaderLifetimeReceipt(
            opens=len(self.readers) + self.failed_opens,
            close_completions=self.close_completions,
            failed_opens=self.failed_opens,
            closed_files=tuple(opened.reader.getCurrentFile() is None for opened in self.readers),
        )

    def require(self, *, opens: int, closes: int, failed_opens: int = 0) -> None:
        receipt = self.receipt
        if (receipt.opens, receipt.close_completions, receipt.failed_opens) != (opens, closes, failed_opens):
            raise RuntimeError(f"Wrong real reader lifetime: {asdict(receipt)}")
        if not all(receipt.closed_files):
            raise RuntimeError(f"A real Java reader retained its current file: {asdict(receipt)}")


def require_arrays(actual: list[np.ndarray], expected: list[np.ndarray]) -> None:
    for decoded, original in zip(actual, expected, strict=True):
        if decoded.dtype != original.dtype or not np.array_equal(decoded, original):
            raise RuntimeError(f"Decoded pixels differ: {decoded.shape}/{decoded.dtype}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    paths = (args.output / "container-a.ome.tif", args.output / "container-b.ome.tif")
    stacks = (
        (np.arange(4 * 11 * 13, dtype=np.uint16).reshape(4, 11, 13),
         np.arange(3 * 7 * 9, dtype=np.uint8).reshape(3, 7, 9)),
        ((1000 + np.arange(3 * 8 * 10, dtype=np.uint16)).reshape(3, 8, 10),
         (np.arange(2 * 6 * 8, dtype=np.float32) / 4).reshape(2, 6, 8)),
    )
    for path, series in zip(paths, stacks, strict=True):
        with tifffile.TiffWriter(path, ome=True) as writer:
            for stack in series:
                writer.write(stack, photometric="minisblack", metadata={"axes": "ZYX"})

    backend = Backend.BIOFORMATS.value
    reader_backend = BioFormatsStorageBackend()
    manager = FileManager({backend: reader_backend})
    requests = ((0, 1, 2), (1, 0, 1), (0, 0, 3), (1, 1, 0), (0, 1, 0), (0, 1, 2))
    addresses: list[str | Path] = [BioFormatsPlaneRef(paths[container], series, plane).to_backend_address()
                 for container, series, plane in requests]
    expected = [stacks[container][series][plane] for container, series, plane in requests]
    with ReaderLifetime() as empty:
        require_arrays(manager.load_batch([], backend), [])
    empty.require(opens=0, closes=0)
    scyjava.config.add_option("-Xmx2g")
    context = BioFormatsJavaContext.instance()
    context.ensure_initialized()
    try:
        with ReaderLifetime() as batch:
            require_arrays(manager.load_batch(addresses, backend), expected)
        batch.require(opens=2, closes=2)
        with ReaderLifetime() as scalar:
            require_arrays([manager.load(addresses[0], backend)], expected[:1])
        scalar.require(opens=1, closes=1)
        with ReaderLifetime() as sample:
            sampled = reader_backend.sample(
                addresses[0], ImageSamplingRequest(origin_yx=(1, 2), shape_yx=(3, 4), resolution_index=0),
            )
            require_arrays([sampled.data], [expected[0][1:4, 2:6]])
        sample.require(opens=1, closes=1)

        bad_plane = BioFormatsPlaneRef(paths[0], 0, 9999).to_backend_address()
        with ReaderLifetime() as failed_plane:
            try:
                manager.load_batch([addresses[0], bad_plane], backend)
            except StorageResolutionError as error:
                plane_error = str(error.__cause__)
            else:
                raise RuntimeError("An invalid native plane unexpectedly decoded.")
        failed_plane.require(opens=1, closes=1)

        broken = args.output / "broken.tif"
        broken.write_text("This is not a TIFF container.")
        with ReaderLifetime() as failed_open:
            try:
                manager.load_batch([BioFormatsPlaneRef(broken, 0, 0).to_backend_address()], backend)
            except StorageResolutionError as error:
                open_error = str(error.__cause__)
            else:
                raise RuntimeError("An invalid native container unexpectedly opened.")
        failed_open.require(opens=1, closes=1, failed_opens=1)
        report = {
            "decoder": "real Java Bio-Formats ImageReader via FileManager",
            "containers": len(paths), "requests": len(addresses),
            "empty": asdict(empty.receipt), "batch": asdict(batch.receipt), "scalar": asdict(scalar.receipt),
            "sample": asdict(sample.receipt), "invalid_plane": asdict(failed_plane.receipt),
            "invalid_container": asdict(failed_open.receipt),
            "plane_error": plane_error, "container_error": open_error,
        }
        (args.output / "qualification.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2), flush=True)
    finally:
        BioFormatsJavaContext.shutdown_instance()


if __name__ == "__main__":
    main()
