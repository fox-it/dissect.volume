from __future__ import annotations

import contextlib
import gzip
from pathlib import Path
from typing import IO, TYPE_CHECKING, BinaryIO

import pytest

if TYPE_CHECKING:
    from collections.abc import Iterator


def absolute_path(filename: str) -> Path:
    return Path(__file__).parent / filename


def open_file(name: str, mode: str = "rb") -> Iterator[IO]:
    with absolute_path(name).open(mode) as fh:
        yield fh


def open_file_gz(name: str, mode: str = "rb") -> Iterator[IO]:
    with gzip.GzipFile(absolute_path(name), mode) as fh:
        yield fh


def open_files_gz(names: list[str], mode: str = "rb") -> Iterator[list[gzip.GzipFile]]:
    with contextlib.ExitStack() as stack:
        yield [stack.enter_context(gzip.GzipFile(absolute_path(name), mode)) for name in names]


@pytest.fixture
def lvm() -> Iterator[BinaryIO]:
    yield from open_file_gz("_data/lvm/lvm.bin.gz")


@pytest.fixture
def lvm_thin() -> Iterator[BinaryIO]:
    yield from open_file_gz("_data/lvm/lvm-thin.bin.gz")


@pytest.fixture
def lvm_mirror() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/lvm/lvm-mirror-1.bin.gz", "_data/lvm/lvm-mirror-2.bin.gz"])


@pytest.fixture
def lvm_inconsistent_sizes() -> Iterator[BinaryIO]:
    yield from open_file_gz("_data/lvm/lvm-inconsistent-sizes.bin.gz")


# The following LVM2 images are written by the LVM2 on-disk format with fixed UUIDs and seqno values, and were
# checked with pvck and the lvm tools on loop devices. Every 512-byte sector of an LV starts with "<lv:offset>".


@pytest.fixture
def lvm_metadata_wrap() -> Iterator[BinaryIO]:
    # One PV with a 124 KiB metadata area (pvcreate --metadatasize) whose current metadata (seqno 8) wraps around
    # the end of the area and continues after the mda_header, as after many metadata updates with lvchange
    yield from open_file_gz("_data/lvm/lvm-wrap.bin.gz")


@pytest.fixture
def lvm_metadata_ignored() -> Iterator[list[BinaryIO]]:
    # vgcreate vg pv0 pv1 pv2; lvcreate -n early; vgchange --vgmetadatacopies 1; lvcreate -n late; lvextend early;
    # lvcreate -n later: the metadata areas of pv0 and pv2 are flagged ignored and still hold seqno 3
    yield from open_files_gz([f"_data/lvm/lvm-mda-ignored-{i}.bin.gz" for i in range(3)])


@pytest.fixture
def lvm_metadata_stale() -> Iterator[list[BinaryIO]]:
    # Two PVs after an interrupted metadata update: pv0 holds seqno 4 (LV a), pv1 seqno 5 (LVs a and b)
    yield from open_files_gz([f"_data/lvm/lvm-stale-{i}.bin.gz" for i in range(2)])


@pytest.fixture
def lvm_orphan() -> Iterator[BinaryIO]:
    # pvcreate only: a PV label with an empty metadata area
    yield from open_file_gz("_data/lvm/lvm-orphan.bin.gz")


@pytest.fixture
def lvm_no_metadata_area() -> Iterator[list[BinaryIO]]:
    # pvcreate --pvmetadatacopies 0 pv0; pvcreate pv1; vgcreate vg pv0 pv1; LVs on_pv0, on_pv1 and spans
    yield from open_files_gz([f"_data/lvm/lvm-mda0-{i}.bin.gz" for i in range(2)])


@pytest.fixture
def lvm_metadata_damaged() -> Iterator[BinaryIO]:
    # pvcreate --pvmetadatacopies 2, with the mda_header of the first metadata area zeroed afterwards
    yield from open_file_gz("_data/lvm/lvm-mda2-damaged.bin.gz")


@pytest.fixture
def mbr() -> Iterator[BinaryIO]:
    yield from open_file("_data/disk/mbr.bin")


@pytest.fixture
def gpt() -> Iterator[BinaryIO]:
    yield from open_file("_data/disk/gpt.bin")


@pytest.fixture
def gpt_hybrid() -> Iterator[BinaryIO]:
    yield from open_file("_data/disk/gpt_hybrid.bin")


@pytest.fixture
def gpt_4k() -> Iterator[BinaryIO]:
    yield from open_file("_data/disk/gpt_4k.bin")


@pytest.fixture
def gpt_esxi() -> Iterator[BinaryIO]:
    yield from open_file("_data/disk/gpt_esxi.bin")


@pytest.fixture
def gpt_no_name_xff() -> Iterator[BinaryIO]:
    yield from open_file("_data/disk/gpt_no_name_xff.bin")


@pytest.fixture(params=["fat12", "fat16", "fat32"])
def fat(request: pytest.FixtureRequest) -> Iterator[BinaryIO]:
    yield from open_file(f"_data/disk/{request.param}.bin")


@pytest.fixture
def apm() -> Iterator[BinaryIO]:
    yield from open_file("_data/disk/apm.bin")


@pytest.fixture
def bsd() -> Iterator[BinaryIO]:
    yield from open_file("_data/disk/bsd.bin")


@pytest.fixture
def bsd64() -> Iterator[BinaryIO]:
    yield from open_file_gz("_data/disk/bsd64.bin.gz")


@pytest.fixture
def dm_thin() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/dm/dm-thin-metadata.bin.gz", "_data/dm/dm-thin-data.bin.gz"])


@pytest.fixture
def dm_thin_empty() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/dm/dm-thin-empty-metadata.bin.gz", "_data/dm/dm-thin-empty-data.bin.gz"])


@pytest.fixture
def md_linear() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/md/md-linear-1.bin.gz", "_data/md/md-linear-2.bin.gz"])


@pytest.fixture
def md_raid0() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/md/md-raid0-1.bin.gz", "_data/md/md-raid0-2.bin.gz", "_data/md/md-raid0-3.bin.gz"])


@pytest.fixture
def md_raid1() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/md/md-raid1-1.bin.gz", "_data/md/md-raid1-2.bin.gz"])


@pytest.fixture
def md_raid4() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/md/md-raid4-1.bin.gz", "_data/md/md-raid4-2.bin.gz", "_data/md/md-raid4-3.bin.gz"])


@pytest.fixture
def md_raid5() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/md/md-raid5-1.bin.gz", "_data/md/md-raid5-2.bin.gz", "_data/md/md-raid5-3.bin.gz"])


@pytest.fixture
def md_raid6() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        [
            "_data/md/md-raid6-1.bin.gz",
            "_data/md/md-raid6-2.bin.gz",
            "_data/md/md-raid6-3.bin.gz",
            "_data/md/md-raid6-4.bin.gz",
        ]
    )


@pytest.fixture
def md_raid10() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/md/md-raid10-1.bin.gz", "_data/md/md-raid10-2.bin.gz"])


@pytest.fixture
def md_90_raid1() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/md/md-90-raid1-1.bin.gz", "_data/md/md-90-raid1-2.bin.gz"])


@pytest.fixture
def ddf_raid0() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        ["_data/ddf/ddf-raid0-1.bin.gz", "_data/ddf/ddf-raid0-2.bin.gz", "_data/ddf/ddf-raid0-3.bin.gz"]
    )


@pytest.fixture
def ddf_raid1() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/ddf/ddf-raid1-1.bin.gz", "_data/ddf/ddf-raid1-2.bin.gz"])


@pytest.fixture
def ddf_raid0_raid1() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/ddf/ddf-raid0-raid1-1.bin.gz", "_data/ddf/ddf-raid0-raid1-2.bin.gz"])


@pytest.fixture
def ddf_raid4() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(["_data/ddf/ddf-raid4-1.bin.gz", "_data/ddf/ddf-raid4-2.bin.gz"])


@pytest.fixture
def ddf_raid5() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        ["_data/ddf/ddf-raid5-1.bin.gz", "_data/ddf/ddf-raid5-2.bin.gz", "_data/ddf/ddf-raid5-3.bin.gz"]
    )


@pytest.fixture
def ddf_raid6() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        [
            "_data/ddf/ddf-raid6-1.bin.gz",
            "_data/ddf/ddf-raid6-2.bin.gz",
            "_data/ddf/ddf-raid6-3.bin.gz",
            "_data/ddf/ddf-raid6-4.bin.gz",
        ]
    )


@pytest.fixture
def ddf_raid10() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        [
            "_data/ddf/ddf-raid10-1.bin.gz",
            "_data/ddf/ddf-raid10-2.bin.gz",
            "_data/ddf/ddf-raid10-3.bin.gz",
            "_data/ddf/ddf-raid10-4.bin.gz",
        ]
    )


@pytest.fixture
def vinum_concat() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        [
            "_data/vinum/vinum-concat_diska.bin.gz",
            "_data/vinum/vinum-concat_diskb.bin.gz",
        ]
    )


@pytest.fixture
def vinum_mirror() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        [
            "_data/vinum/vinum-mirror_diska.bin.gz",
            "_data/vinum/vinum-mirror_diskb.bin.gz",
        ]
    )


@pytest.fixture
def vinum_raid5() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        [
            "_data/vinum/vinum-raid5_diska.bin.gz",
            "_data/vinum/vinum-raid5_diskb.bin.gz",
            "_data/vinum/vinum-raid5_diskc.bin.gz",
            "_data/vinum/vinum-raid5_diskd.bin.gz",
        ]
    )


@pytest.fixture
def vinum_striped() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        [
            "_data/vinum/vinum-striped_diska.bin.gz",
            "_data/vinum/vinum-striped_diskb.bin.gz",
        ]
    )


@pytest.fixture
def vinum_stripedmirror() -> Iterator[list[BinaryIO]]:
    yield from open_files_gz(
        [
            "_data/vinum/vinum-stripedmirror_diska.bin.gz",
            "_data/vinum/vinum-stripedmirror_diskb.bin.gz",
            "_data/vinum/vinum-stripedmirror_diskc.bin.gz",
            "_data/vinum/vinum-stripedmirror_diskd.bin.gz",
        ]
    )
