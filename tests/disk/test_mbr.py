from __future__ import annotations

import io
import logging
import struct
from typing import BinaryIO

import pytest

from dissect.volume import disk
from dissect.volume.disk.schemes import MBR
from dissect.volume.disk.schemes.mbr import MAX_EXTENDED_MBRS, c_mbr


def test_mbr(mbr: BinaryIO) -> None:
    d = disk.Disk(mbr)

    assert isinstance(d.scheme, MBR)
    assert len(d.partitions) == 2
    assert d.scheme.mbr.bootsig == 0xAA55

    assert d.partitions[0].number == 1
    assert d.partitions[0].offset == 0x100000
    assert d.partitions[0].size == 0x1F400000
    assert d.partitions[0].type == 0x7
    assert repr(d.partitions[0]) == "<Partition number=1 offset=0x100000 size=0x1f400000 type='0x7 (NTFS)' name=None>"

    assert d.partitions[1].number == 2
    assert d.partitions[1].offset == 0x1F500000
    assert d.partitions[1].size == 0xEE0A00000
    assert d.partitions[1].type == 0x7


def test_mbr_invalid() -> None:
    buf = io.BytesIO(b"\x00" * 512)
    with pytest.raises(disk.DiskError):
        MBR(buf)


def test_mbr_fat_boot_sector(fat: BinaryIO) -> None:
    # The first sector of a FAT12, FAT16 and FAT32 volume made by mkfs.fat (dosfstools 4.2, with
    # --invariant), whose OEM ID is "mkfs.fat"
    with pytest.raises(disk.DiskError, match="VBR, not an MBR"):
        MBR(fat)

    with pytest.raises(disk.DiskError, match="Unable to detect a valid partition scheme"):
        disk.Disk(fat)


@pytest.mark.parametrize("oem_id", [b"FANUC   ", b"        ", b"MSDOS5.0"])
def test_mbr_fat_boot_sector_oem_id(fat: BinaryIO, oem_id: bytes) -> None:
    # The same boot sectors with another OEM ID, and with boot code whose message runs over where an MBR has its
    # partition table, as in the boot sectors of some vendor tools
    sector = bytearray(fat.read())
    sector[3:11] = oem_id
    message = b"Non-system disk or disk error. Replace the disk, and then press any key to try again.\r\n"
    sector[0x1FE - len(message) : 0x1FE] = message
    buf = io.BytesIO(bytes(sector))
    with pytest.raises(disk.DiskError, match="VBR, not an MBR"):
        MBR(buf)

    with pytest.raises(disk.DiskError, match="Unable to detect a valid partition scheme"):
        disk.Disk(buf)


def test_mbr_boot_code_with_jump() -> None:
    # Boot code that starts with a jump, as GRUB's does, but without a BIOS parameter block
    partition = c_mbr.part(bootable=0x80, type=0x83, sector_ofs=2048, sector_size=409600)
    mbr = c_mbr.mbr(bootcode=b"\xeb\x63\x90", part=[partition] + [c_mbr.part()] * 3, bootsig=0xAA55)
    m = MBR(io.BytesIO(bytes(mbr)))

    assert len(m.partitions) == 1
    assert m.partitions[0].offset == 2048 * 512
    assert m.partitions[0].type == 0x83


def _entry(type_: int, start: int, size: int) -> bytes:
    return struct.pack("<B3sB3sII", 0, b"\x00" * 3, type_, b"\x00" * 3, start, size)


def _table(*entries: bytes) -> bytes:
    return bytes(446) + b"".join(entries).ljust(64, b"\x00") + b"\x55\xaa"


def _disk(ebrs: dict[int, bytes]) -> io.BytesIO:
    """An MBR with one extended partition at sector 100, and extended MBRs at the given sectors."""
    data = bytearray(512 * 400)
    data[0:512] = _table(_entry(0x83, 1, 99), _entry(0x05, 100, 300))
    for sector, ebr in ebrs.items():
        data[sector * 512 : sector * 512 + 512] = ebr
    return io.BytesIO(bytes(data))


def test_mbr_extended_chain() -> None:
    """Test a chain of two extended MBRs, and one ended by an empty link (start and size 0) as some phones write."""
    for end in (b"", _entry(0x05, 0, 0)):
        fh = _disk({100: _table(_entry(0x83, 1, 49), _entry(0x05, 50, 50)), 150: _table(_entry(0x83, 1, 49), end)})
        partitions = [(part.offset // 512, part.size // 512) for part in disk.Disk(fh).partitions]
        assert partitions == [(1, 99), (101, 49), (151, 49)]


def test_mbr_extended_chain_loop(caplog: pytest.LogCaptureFixture) -> None:
    """Test that a chain linking back to an extended MBR already read stops there, keeping what it found."""
    fh = _disk({100: _table(_entry(0x83, 1, 49), _entry(0x05, 0, 50))})  # links to itself
    with caplog.at_level(logging.WARNING, logger="dissect.volume.disk.schemes.mbr"):
        partitions = [(part.offset // 512, part.size // 512) for part in MBR(fh).partitions]
    assert partitions == [(1, 99), (101, 49)]
    assert "loops back to the extended MBR at offset 51200" in caplog.text


def test_mbr_extended_chain_long(caplog: pytest.LogCaptureFixture) -> None:
    """Test that a chain of more extended MBRs than are followed keeps the partitions of those it read."""
    count = MAX_EXTENDED_MBRS + 10
    data = bytearray(512 * (2 * count + 4))
    data[0:512] = _table(_entry(0x05, 2, 2 * count))
    for number in range(count):  # each extended MBR: a partition in the next sector, then a link to the following one
        sector = 2 + 2 * number
        data[sector * 512 : (sector + 1) * 512] = _table(_entry(0x83, 1, 1), _entry(0x05, 2 * number + 2, 2))

    with caplog.at_level(logging.WARNING, logger="dissect.volume.disk.schemes.mbr"):
        assert len(MBR(io.BytesIO(bytes(data))).partitions) == MAX_EXTENDED_MBRS
    assert f"More than {MAX_EXTENDED_MBRS} extended MBRs" in caplog.text
