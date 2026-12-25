from __future__ import annotations

from io import BytesIO
from typing import BinaryIO

import pytest

from dissect.volume import disk
from dissect.volume.disk.schemes import VTOC
from dissect.volume.disk.schemes.c_vtoc import c_vtoc
from dissect.volume.exceptions import DiskError


def test_vtoc(vtoc: BinaryIO) -> None:
    """Test the label of an x86 disk of Solaris 10, in an MBR partition."""
    d = disk.Disk(vtoc)

    assert isinstance(d.scheme, VTOC)
    # The slice of the whole disk is not a partition, because it overlaps with all others
    assert [(p.name, p.number, p.offset, p.size, p.type) for p in d.partitions] == [
        ("s0", 1, 0x200000, 0x20000000, c_vtoc.V_UNASSIGNED),
        ("s1", 2, 0x20200000, 0x20000000, c_vtoc.V_UNASSIGNED),
        ("s3", 4, 0x40200000, 0x10000000, c_vtoc.V_UNASSIGNED),
        ("s4", 5, 0x50200000, 0x10000000, c_vtoc.V_UNASSIGNED),
        ("s5", 6, 0x60200000, 0x6400000, c_vtoc.V_UNASSIGNED),
        ("s6", 7, 0x66600000, 0x6400000, c_vtoc.V_UNASSIGNED),
        ("s8", 9, 0x0, 0x200000, c_vtoc.V_BOOT),
    ]
    assert repr(d.partitions[-1]) == "<Partition number=9 offset=0x0 size=0x200000 type='boot' name='s8'>"
    assert d.partitions[0].open().read(512) == b"\x01" * 512


def test_vtoc_sparc(vtoc_sparc: BinaryIO) -> None:
    """Test the label of a SPARC disk, which ``fdisk`` on Linux created."""
    d = disk.Disk(vtoc_sparc)

    assert isinstance(d.scheme, VTOC)
    assert [(p.name, p.number, p.offset, p.size) for p in d.partitions] == [
        ("s0", 1, 0x0, 0x400000),
        ("s1", 2, 0x7D8200, 0x800000),
    ]
    assert d.partitions[0].open().read(0x2200)[-512:] == b"\x01" * 512
    assert d.partitions[1].open().read(512) == b"\x02" * 512


def test_vtoc_checksum(vtoc_sparc: BinaryIO) -> None:
    """Test that a label that is not valid is not used."""
    buf = bytearray(vtoc_sparc.read(512))
    buf[0] ^= 0xFF

    with pytest.raises(DiskError, match="Invalid Solaris disk label checksum"):
        VTOC(BytesIO(buf))


def test_linux_swap(vtoc: BinaryIO) -> None:
    """Test that an MBR partition with swap space of Linux, which has the same type, stays a partition."""
    buf = bytearray(vtoc.read(512).ljust(2 * 1024 * 1024, b"\x00"))
    buf[446 + 4] = 0x82

    d = disk.Disk(BytesIO(buf))
    assert [p.type for p in d.partitions] == [0x82]
