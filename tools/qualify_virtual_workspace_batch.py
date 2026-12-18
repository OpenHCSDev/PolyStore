"""Qualify virtual batch forwarding with real LIF pixels and a NumPy stack."""

import argparse
import json
from dataclasses import asdict
from pathlib import Path

import numpy as np
import scyjava

from polystore.bioformats_java import BioFormatsJavaContext
from polystore.bioformats_storage import BioFormatsPlaneRef, BioFormatsStorageBackend
from polystore.constants import Backend
from polystore.disk import DiskStorageBackend
from polystore.exceptions import StorageResolutionError
from polystore.filemanager import FileManager
from polystore.metadata_writer import METADATA_CONFIG
from polystore.virtual_workspace import SourcePixelRef, VirtualWorkspaceBackend
from tools.qualify_bioformats_batch import ReaderLifetime, require_arrays


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lif", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    lif = args.lif.resolve(strict=True)
    before = lif.stat()
    args.output.mkdir(parents=True, exist_ok=False)
    workspace = args.output.resolve()
    bioformats = Backend.BIOFORMATS.value
    disk = Backend.DISK.value
    virtual = Backend.VIRTUAL_WORKSPACE.value
    addresses = [BioFormatsPlaneRef(lif, 0, plane).to_backend_address() for plane in range(4)]
    refs = {
        f"lif-{plane}.tif": SourcePixelRef(bioformats, address)
        for plane, address in enumerate(addresses)
    }
    stack = np.arange(3 * 11 * 13, dtype=np.uint16).reshape(3, 11, 13)
    stack_path = workspace / "stack.npy"
    np.save(stack_path, stack)
    refs.update({
        "stack-0.tif": SourcePixelRef(disk, stack_path.name, (0,)),
        "stack-2.tif": SourcePixelRef(disk, stack_path.name, (2,)),
        "bad-plane.tif": SourcePixelRef(
            bioformats, BioFormatsPlaneRef(lif, 0, 999999).to_backend_address()
        ),
    })
    # This private input fixture is complete before its sole reader starts.
    METADATA_CONFIG.metadata_path(workspace).write_text(json.dumps({
        METADATA_CONFIG.SUBDIRECTORIES_KEY: {
            "qualification": {"workspace_mapping": {
                name: ref.to_workspace_mapping() for name, ref in refs.items()
            }},
        },
    }))
    manager = FileManager({
        bioformats: BioFormatsStorageBackend(),
        disk: DiskStorageBackend(),
        virtual: VirtualWorkspaceBackend(workspace),
    })
    with ReaderLifetime() as empty:
        require_arrays(manager.load_batch([], virtual), [])
    empty.require(opens=0, closes=0)
    scyjava.config.add_option("-Xmx2g")
    context = BioFormatsJavaContext.instance()
    context.ensure_initialized()
    try:
        with ReaderLifetime() as scalar:
            originals = [manager.load(address, bioformats) for address in addresses]
        scalar.require(opens=4, closes=4)
        names = (
            "lif-2.tif", "stack-2.tif", "lif-0.tif", "stack-0.tif",
            "lif-2.tif", "lif-3.tif", "lif-1.tif", "lif-0.tif",
        )
        expected = [
            originals[2], stack[2], originals[0], stack[0],
            originals[2], originals[3], originals[1], originals[0],
        ]
        with ReaderLifetime() as batch:
            actual = manager.load_batch([workspace / name for name in names], virtual)
            require_arrays(actual, expected)
        batch.require(opens=1, closes=1)
        with ReaderLifetime() as invalid:
            try:
                manager.load_batch(
                    [workspace / "lif-0.tif", workspace / "bad-plane.tif"], virtual
                )
            except StorageResolutionError as error:
                failure = str(error)
            else:
                raise RuntimeError("An invalid native LIF plane unexpectedly loaded.")
        invalid.require(opens=1, closes=1)
        after = lif.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise RuntimeError("The source LIF changed during qualification.")
        report = {
            "consumer": "FileManager -> VirtualWorkspaceBackend -> native source batches",
            "lif": str(lif), "lif_size": before.st_size, "lif_mtime_ns": before.st_mtime_ns,
            "requests": len(names), "unique_physical_refs": 5,
            "order_duplicate_and_axis_projection_pixels_equal": True,
            "empty": asdict(empty.receipt), "scalar": asdict(scalar.receipt),
            "virtual_batch": asdict(batch.receipt), "invalid_plane": asdict(invalid.receipt),
            "failure": failure,
        }
        (workspace / "qualification.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2), flush=True)
    finally:
        BioFormatsJavaContext.shutdown_instance()


if __name__ == "__main__":
    main()
