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


@pytest.fixture
def lvm_raid() -> Iterator[list[BinaryIO]]:
    # Four 2 MiB PVs of VG testvg_raid with 64 KiB extents, written by the LVM2 on-disk format with the segment keys
    # that LVM2 writes per RAID type, and checked with pvck and lvs on loop devices. Equivalent LVM commands:
    #   lvcreate -n root -l 4 vg; lvcreate --type raid1 -m 1 -n r1 -l 3 vg
    #   lvcreate --type raid0 -i 2 -I 8k -n r0 -l 4 vg; lvcreate --type raid5 -i 2 -I 8k -n r5 -l 4 vg
    #   lvcreate --type raid10 -i 2 -m 1 -I 8k -n r10 -l 2 vg; lvcreate -n home -l 2 vg
    # Every 512-byte sector of root and home starts with "<lv:offset>".
    yield from open_files_gz([f"_data/lvm/lvm-raid-{i}.bin.gz" for i in range(4)])


@pytest.fixture
def lvm_raid_types() -> Iterator[list[BinaryIO]]:
    # Five 8 MiB PVs with a RAID LV of every type, created by LVM2 and written through the kernel's dm-raid target:
    #   pvcreate <pvs>; vgcreate -s 64k testvg <pvs>
    #   lvcreate -Wn -Zn --type <type> -n <name> -l 6 <stripes> testvg
    #   dd if=pattern of=/dev/testvg/<name> bs=512 skip=<number of the LV * 8192>
    # Every 512-byte sector of the pattern starts with "<sector number>", as 8 hexadecimal digits.
    yield from open_files_gz([f"_data/lvm/lvm-raid-types-{i}.bin.gz" for i in range(5)])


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
