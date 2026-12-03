from __future__ import annotations

import io
import re
from typing import BinaryIO

import pytest

from dissect.volume.exceptions import LVM2Error
from dissect.volume.lvm import LVM2
from dissect.volume.lvm.c_lvm2 import c_lvm
from dissect.volume.lvm.metadata import StripedSegment


def test_lvm(lvm: BinaryIO) -> None:
    vs = LVM2(lvm)

    vg = vs.vg
    assert vg.name == "vg_test"
    assert vg.id == "8HfEjs-9DNH-0dy1-U5u8-EYBF-Vce4-8BcSWU"
    assert len(vg.lv) == 1
    assert len(vg.pv) == 1

    lv = vg.lv[0]
    assert lv.name == "lv_test"
    assert lv.id == "TnYdWo-zRE9-wf2T-5nt0-M1aD-vtoP-fASCxK"
    assert lv.type == "striped"
    assert len(lv.segments) == 1

    seg = lv.segments[0]
    assert isinstance(seg, StripedSegment)
    assert len(seg.stripes) == seg.stripe_count
    assert seg.extent_count == 1
    assert seg.extent_count * vg.extent_size == 8192

    fh = lv.open()
    assert fh.read(1024) == b"\xde\xad\xbe\xef" * 256
    assert fh.read(1024) == b"\x00" * 1024

    vg.pv[0]._dev = None
    with pytest.raises(
        LVM2Error,
        match=re.escape(
            "Physical volume not found: pv0 (id=2Svcy0-cRH2-3Xrz-87Fv-zNUI-9CoI-Ycoyql, device=/dev/loop1)"
        ),
    ):
        fh = lv.open()


def test_lvm_invalid() -> None:
    buf = io.BytesIO(4096 * b"\x00")

    with pytest.raises(LVM2Error):
        LVM2(buf)


def test_lvm_thin(lvm_thin: BinaryIO) -> None:
    lvm = LVM2(lvm_thin)

    for lv_name in ["lv-1", "lv-2"]:
        lv = lvm.vg.logical_volumes[lv_name]
        assert lv.type == "thin"

        fh = lv.open()
        for i in range(1, 513):
            assert fh.read(4096) == i.to_bytes(2, "little") * 2048

    pool = lvm.vg.logical_volumes["data"]
    assert pool.type == "thin-pool"

    with pytest.raises(
        RuntimeError, match="Opening a thin-pool for reading is not possible, use open_pool\\(\\) instead"
    ):
        pool.open()


def test_lvm_mirror(lvm_mirror: list[BinaryIO]) -> None:
    lvm = LVM2(lvm_mirror)
    lv = lvm.vg.logical_volumes["mirrormirror"]

    assert lv.type == "mirror"

    fh = lv.open()
    for i in range(1, 513):
        assert fh.read(4096) == i.to_bytes(2, "little") * 2048


def test_lvm_multiple_data_areas() -> None:
    """Test if LVM2 raises an Error if more than 1 data area descriptor is specified.

    This test can be removed once lvm2 allows for multiple area descriptors
    """
    lvm_data = [
        c_lvm.label_header(id=b"LABELONE", offset=len(c_lvm.label_header)),
        c_lvm.pv_header(),
        c_lvm.disk_locn(offset=1),
        c_lvm.disk_locn(offset=2),
        c_lvm.disk_locn(),
    ]
    data = io.BytesIO(b"".join(struct.dumps() for struct in lvm_data))
    with pytest.raises(RuntimeError, match="There should be 1 data area descriptor, found 2"):
        LVM2(data)


def test_lvm_sizes_mismatch(lvm_inconsistent_sizes: BinaryIO) -> None:
    """Test if opening the LVM2Device uses PhysicalVolume.size when LVM2Device.size < PhysicalVolume.size."""
    lvm = LVM2(lvm_inconsistent_sizes)

    lv = lvm.vg.logical_volumes["lv"]

    # Size manually adjusted to be smaller than the actual data
    # This is the offset the data of a text file starts
    assert next(iter(lvm.devices.values())).size == 0x300000
    physical_volume = lvm.vg.pv[0]
    assert physical_volume.size == 0x8000000

    fh = lv.open()
    # Size of the stripe
    assert fh.size == 0x400000

    segment_stream = fh._runs[0][2]
    pv_stream = segment_stream._runs[0][2]
    # Check whether the underlying pv stream size is correct (The non adjusted size)
    assert pv_stream.size == 0x8000000

    fh.seek(0x3B8800)

    expected_data = b"A small file at the end of the disk"
    assert fh.read(len(expected_data)) == expected_data


def test_lvm_sizes_mismatch_missing_dev_size(lvm_inconsistent_sizes: BinaryIO) -> None:
    """Test if opening the LVM2Device uses the calculated disk size when PhysicalVolume.dev_size is missing."""
    lvm = LVM2(lvm_inconsistent_sizes)

    lv = lvm.vg.logical_volumes["lv"]

    # Size manually adjusted to be smaller than the actual data
    # This is the offset the data of a text file starts
    assert next(iter(lvm.devices.values())).size == 0x300000
    physical_volume = lvm.vg.pv[0]
    # physical_volume.size will calculate size based on the the data offset
    # and size of the stripes if dev_size is not defined
    physical_volume.dev_size = None
    assert physical_volume.size == 0x500000

    fh = lv.open()
    # Size of the stripe
    assert fh.size == 0x400000

    segment_stream = fh._runs[0][2]
    pv_stream = segment_stream._runs[0][2]
    assert pv_stream.size == 0x500000

    fh.seek(0x3B8800)

    expected_data = b"A small file at the end of the disk"
    assert fh.read(len(expected_data)) == expected_data


def _lvm_pattern(name: str, offset: int) -> bytes:
    marker = f"<{name}:{offset:010x}>".encode()
    return marker + b"\x00" * (512 - len(marker))


@pytest.mark.parametrize(
    ("lv_name", "size", "stripes", "stripe_size"),
    [
        ("s2_4k", 0x80000, [2], [8]),
        ("s3_16k", 0x60000, [3], [32]),
        ("s3_64k", 0x60000, [3], [128]),
        ("mixed", 0x60000, [2, 1], [16, None]),
        ("lin", 0x20000, [1], [None]),
    ],
)
def test_lvm_striped(
    lvm_striped: list[BinaryIO], lv_name: str, size: int, stripes: list[int], stripe_size: list[int | None]
) -> None:
    lvm = LVM2(lvm_striped)
    lv = lvm.vg.logical_volumes[lv_name]

    assert [seg.stripe_count for seg in lv.segments] == stripes
    assert [seg.stripe_size for seg in lv.segments] == stripe_size

    fh = lv.open()
    assert fh.size == size

    data = fh.read()
    assert len(data) == size
    for offset in range(0, size, 512):
        assert data[offset : offset + 512] == _lvm_pattern(lv_name, offset)

    # Unaligned read across a chunk boundary
    fh.seek(0xFF0)
    assert fh.read(0x20) == _lvm_pattern(lv_name, 0xE00)[0x1F0:] + _lvm_pattern(lv_name, 0x1000)[:0x10]


def test_lvm_striped_truncated(lvm_striped: list[BinaryIO]) -> None:
    """Test that the data of the other disks stays in place when one of the disk images ends early."""
    data = lvm_striped[1].read()
    devices = [lvm_striped[0], io.BytesIO(data[: len(data) // 2]), lvm_striped[2]]
    data = LVM2(devices).vg.logical_volumes["s2_4k"].open().read()

    # Every other 4 KiB chunk is on the second disk, past the end of its image
    assert len(data) == 0x80000
    for offset in range(0, len(data), 512):
        expected = b"\x00" * 512 if offset & 0x1000 else _lvm_pattern("s2_4k", offset)
        assert data[offset : offset + 512] == expected
