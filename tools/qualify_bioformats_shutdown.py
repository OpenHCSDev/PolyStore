"""Read container metadata on a live worker, then close the process-owned JVM.

Run in a fresh process: JPype cannot restart a destroyed JVM. The executor stays
alive until process-resource cleanup returns, as it does in application callers.
No image planes are decoded and the source container is opened read-only.
"""

from __future__ import annotations

import argparse
import faulthandler
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path

import jpype
import scyjava

import polystore.bioformats_java
from polystore.backend_registry import cleanup_backend_connections
from polystore.bioformats_java import BioFormatsJavaContext


@dataclass(frozen=True)
class MetadataObservation:
    series_count: int
    size_xyz: tuple[int, int, int]
    java_thread_name: str
    java_thread_daemon: bool


@dataclass(frozen=True)
class JavaThreadObservation:
    name: str
    daemon: bool
    state: str
    stack: tuple[str, ...]


def read_metadata(source: Path) -> MetadataObservation:
    context = BioFormatsJavaContext.instance()
    with context.open_reader(source) as opened:
        thread = scyjava.jimport("java.lang.Thread").currentThread()
        return MetadataObservation(
            series_count=int(opened.reader.getSeriesCount()),
            size_xyz=(
                int(opened.reader.getSizeX()),
                int(opened.reader.getSizeY()),
                int(opened.reader.getSizeZ()),
            ),
            java_thread_name=str(thread.getName()),
            java_thread_daemon=bool(thread.isDaemon()),
        )


def java_threads() -> list[JavaThreadObservation]:
    thread_type = scyjava.jimport("java.lang.Thread")
    return [
        JavaThreadObservation(
            name=str(entry.getKey().getName()),
            daemon=bool(entry.getKey().isDaemon()),
            state=str(entry.getKey().getState()),
            stack=tuple(str(frame) for frame in entry.getValue()),
        )
        for entry in thread_type.getAllStackTraces().entrySet()
    ]


def qualify(source: Path) -> None:
    faulthandler.enable()
    faulthandler.dump_traceback_later(45)
    print(json.dumps({"phase": "start", "source": str(source),
                      "bridge": str(Path(polystore.bioformats_java.__file__).resolve()),
                      "jpype_version": jpype.__version__}), flush=True)
    executor = ThreadPoolExecutor(max_workers=1)
    try:
        try:
            metadata = executor.submit(read_metadata, source).result()
            print(json.dumps({"phase": "reader_closed", "metadata": asdict(metadata),
                              "java_threads": [asdict(t) for t in java_threads()]}), flush=True)
        finally:
            print(json.dumps({"phase": "cleanup_start"}), flush=True)
            cleanup_backend_connections(include_process_resources=True)
            print(json.dumps({"phase": "cleanup_returned",
                              "jvm_started": scyjava.jvm_started()}), flush=True)
            if scyjava.jvm_started():
                raise RuntimeError("The JVM survived process-resource cleanup.")
    finally:
        executor.shutdown(wait=True)
    faulthandler.cancel_dump_traceback_later()
    print(json.dumps({"phase": "complete"}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    qualify(parser.parse_args().source)
