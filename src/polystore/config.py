"""Configuration owners for PolyStore storage backends."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from numcodecs import LZ4, Blosc, Zlib, Zstd
    from numcodecs.abc import Codec

from .formats import FileFormat


def _no_codec(compression_level: int, shuffle: bool) -> None:
    return None


def _blosc_codec(compression_level: int, shuffle: bool) -> Blosc:
    from numcodecs import Blosc

    return Blosc(cname="lz4", clevel=compression_level, shuffle=shuffle)


def _blosc_v3_codec(compression_level: int, shuffle: bool):
    from zarr.codecs import BloscCodec

    return BloscCodec(
        cname="lz4",
        clevel=compression_level,
        shuffle="shuffle" if shuffle else "noshuffle",
    )


def _zlib_codec(compression_level: int, shuffle: bool) -> Zlib:
    from numcodecs import Zlib

    return Zlib(level=compression_level)


def _zlib_v3_codec(compression_level: int, shuffle: bool):
    """Deflate in the v3 specification is the gzip codec; zlib framing has none."""
    from zarr.codecs import GzipCodec

    return GzipCodec(level=compression_level)


def _lz4_codec(compression_level: int, shuffle: bool) -> LZ4:
    from numcodecs import LZ4

    return LZ4(acceleration=compression_level)


def _lz4_v3_codec(compression_level: int, shuffle: bool):
    """Standalone LZ4 has no v3 specification codec: numcodecs' wrapper, which only
    numcodecs-aware readers open. Blosc carries LZ4 inside the specification."""
    from numcodecs.zarr3 import LZ4 as LZ4V3

    return LZ4V3(acceleration=compression_level)


def _zstd_codec(compression_level: int, shuffle: bool) -> Zstd:
    from numcodecs import Zstd

    return Zstd(level=compression_level)


def _zstd_v3_codec(compression_level: int, shuffle: bool):
    from zarr.codecs import ZstdCodec

    return ZstdCodec(level=compression_level)


class ZarrCompressor(Enum):
    """Compression algorithms supported by :class:`ZarrStorageBackend`."""

    _create_v2: Callable[[int, bool], Codec | None]
    _create_v3: Callable[[int, bool], object]

    BLOSC = ("blosc", _blosc_codec, _blosc_v3_codec)
    ZLIB = ("zlib", _zlib_codec, _zlib_v3_codec)
    LZ4 = ("lz4", _lz4_codec, _lz4_v3_codec)
    ZSTD = ("zstd", _zstd_codec, _zstd_v3_codec)
    NONE = ("none", _no_codec, _no_codec)

    def __new__(
        cls,
        value: str,
        create_v2: Callable[[int, bool], Codec | None],
        create_v3: Callable[[int, bool], object],
    ):
        member = object.__new__(cls)
        member._value_ = value
        member._create_v2 = create_v2
        member._create_v3 = create_v3
        return member

    def create(self, compression_level: int, shuffle: bool = True) -> Codec | None:
        """Create the codec for this compressor variant."""
        return self._create_v2(compression_level, shuffle)

    def create_v3(self, compression_level: int, shuffle: bool = True):
        """This compressor as a Zarr v3 codec: the specification's own codec where it has
        one, so any v3 reader can open the array."""
        return self._create_v3(compression_level, shuffle)


class ZarrChunkStrategy(Enum):
    """Chunking strategies supported by :class:`ZarrStorageBackend`."""

    is_whole_well: bool
    is_sharded: bool

    WELL = ("well", True, False)
    FILE = ("file", False, False)
    SHARDED = ("sharded", False, True)

    def __new__(cls, value: str, is_whole_well: bool, is_sharded: bool):
        member = object.__new__(cls)
        member._value_ = value
        member.is_whole_well = is_whole_well
        member.is_sharded = is_sharded
        return member

    def chunks(self, shape: tuple[int, ...]) -> tuple[int, ...]:
        """The chunk shape for an array of ``shape`` (leading axes, then ``y, x``)."""
        if self.is_whole_well:
            return shape
        return (1,) * (len(shape) - 2) + shape[-2:]

    def shards(self, shape: tuple[int, ...], chunks: tuple[int, ...]) -> tuple[int, ...] | None:
        """The shard shape for an array of ``shape`` stored in ``chunks``, or ``None`` when
        every chunk is its own object."""
        if self.is_sharded:
            return tuple(
                -(-extent // chunk) * chunk
                for extent, chunk in zip(shape, chunks, strict=True)
            )
        return None

    def output_format(self):
        """The OME-NGFF format declaration that can describe this strategy."""
        if self.is_sharded:
            from ome_zarr.format import FormatV05

            return FormatV05()
        from ome_zarr.format import FormatV04

        return FormatV04()

    def codec_arguments(self, compressor: ZarrCompressor, level: int) -> dict[str, object]:
        """The ``create_array`` compression arguments in this strategy's Zarr format."""
        if self.is_sharded:
            codec = compressor.create_v3(level, shuffle=True)
            return {"compressors": (codec,) if codec is not None else None}
        return {"compressor": compressor.create(level, shuffle=True)}


class TiffCompression(Enum):
    """Lossless compression choices for disk-backed TIFF output."""

    NONE = ("none", None)
    DEFLATE = ("deflate", "zlib")

    def __new__(cls, value: str, tifffile_codec: str | None):
        member = object.__new__(cls)
        member._value_ = value
        member.tifffile_codec = tifffile_codec
        return member


class TiffPhotometric(Enum):
    """Declared TIFF pixel interpretation, independent of array dimensions."""

    MINISBLACK = "minisblack"
    RGB = "rgb"


class TiffPlanarConfig(Enum):
    """Declared storage layout for TIFF sample dimensions."""

    CONTIG = "contig"
    SEPARATE = "separate"


@dataclass(frozen=True)
class TiffConfig:
    """TIFF codec and declared pixel axes; defaults preserve legacy writes.

    Args:
        compression: Lossless disk-TIFF codec. ``NONE`` preserves the existing
            uncompressed output; ``DEFLATE`` compresses TIFF pixels exactly.
        compression_level: Deflate level from 1 to 9. Ignored when compression
            is ``NONE``.
        photometric: Explicit grayscale or RGB pixel interpretation.
        axes: Dimension identities such as ``ZYX`` or ``YXS``. Requires
            photometric; ``S`` declares samples rather than a spatial axis.
        planarconfig: Sample layout. Declared axes select the layout when absent.
    """

    compression: TiffCompression = TiffCompression.NONE
    compression_level: int = 1
    photometric: TiffPhotometric | None = None
    axes: str | None = None
    planarconfig: TiffPlanarConfig | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.compression, TiffCompression):
            raise TypeError("compression must be a TiffCompression value")
        if (
            isinstance(self.compression_level, bool)
            or not isinstance(self.compression_level, int)
            or not 1 <= self.compression_level <= 9
        ):
            raise ValueError("compression_level must be an integer from 1 to 9")
        if self.photometric is not None and not isinstance(self.photometric, TiffPhotometric):
            raise TypeError("photometric must be a TiffPhotometric value")
        if self.planarconfig is not None and not isinstance(self.planarconfig, TiffPlanarConfig):
            raise TypeError("planarconfig must be a TiffPlanarConfig value")
        if self.axes is not None:
            if (
                not isinstance(self.axes, str)
                or not self.axes
                or not self.axes.isascii()
                or not self.axes.isalpha()
                or not self.axes.isupper()
                or len(set(self.axes)) != len(self.axes)
            ):
                raise ValueError("axes must contain distinct uppercase dimension identities")
            if self.photometric is None:
                raise ValueError("axes require an explicit photometric interpretation")
            sample_axis = self.axes.find("S")
            if sample_axis >= 0:
                if sample_axis == len(self.axes) - 1:
                    layout = TiffPlanarConfig.CONTIG
                elif sample_axis == len(self.axes) - 3:
                    layout = TiffPlanarConfig.SEPARATE
                else:
                    raise ValueError("TIFF sample axis must be last or immediately before YX")
                if self.planarconfig is not None and self.planarconfig is not layout:
                    raise ValueError("planarconfig disagrees with the declared sample axis")
                object.__setattr__(self, "planarconfig", layout)
            elif self.photometric is TiffPhotometric.RGB or self.planarconfig is not None:
                raise ValueError("RGB and planar TIFF layouts require a declared S sample axis")

    def validate_shape(self, shape: Sequence[int]) -> None:
        """Reject a declared axis roster that cannot describe the actual pixels."""
        if self.axes is not None and len(self.axes) != len(shape):
            raise ValueError(
                f"Declared TIFF axes {self.axes!r} do not match pixel shape {tuple(shape)!r}"
            )

    def tifffile_write_kwargs(self) -> dict[str, object]:
        """Encode codec options and declared pixel semantics for tifffile.imwrite."""
        options: dict[str, object] = {}
        codec = self.compression.tifffile_codec
        if codec is not None:
            options.update(compression=codec, compressionargs={"level": self.compression_level})
        if self.photometric is not None:
            options["photometric"] = self.photometric.value
        if self.axes is not None:
            options["metadata"] = {"axes": self.axes}
        if self.planarconfig is not None:
            options["planarconfig"] = self.planarconfig.value
        return options

    def applies_to_path(self, path: str | Path) -> bool:
        """Whether these configured TIFF options apply to this disk path."""

        return (
            bool(self.tifffile_write_kwargs())
            and Path(path).suffix.lower() in FileFormat.TIFF.extensions
        )


def tiff_write_batches(
    paths: Sequence[str | Path],
    config: TiffConfig | None,
) -> tuple[tuple[tuple[int, ...], TiffConfig | None], ...]:
    """Partition consecutive writes by their exact TIFF configuration."""

    if not paths:
        return ()
    if config is None or not config.tifffile_write_kwargs():
        return ((tuple(range(len(paths))), None),)
    batches: list[tuple[tuple[int, ...], TiffConfig | None]] = []
    start = 0
    active = config.applies_to_path(paths[0])
    for index, path in enumerate(paths[1:], start=1):
        applies = config.applies_to_path(path)
        if applies != active:
            batches.append((tuple(range(start, index)), config if active else None))
            start = index
            active = applies
    batches.append((tuple(range(start, len(paths))), config if active else None))
    return tuple(batches)


@dataclass(frozen=True)
class ZarrConfig:
    """Framework-independent configuration for Zarr storage.

    Args:
        compressor: Compression algorithm used for stored arrays; select
            :attr:`ZarrCompressor.NONE` to disable compression.
        compression_level: Algorithm-specific compression level passed to the
            selected compressor.
        chunk_strategy: Store each well as one chunk or split its field,
            channel, and Z planes into file-sized chunks.
    """

    compressor: ZarrCompressor = ZarrCompressor.ZLIB
    compression_level: int = 3
    chunk_strategy: ZarrChunkStrategy = ZarrChunkStrategy.WELL
