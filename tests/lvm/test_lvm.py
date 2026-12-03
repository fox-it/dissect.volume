from __future__ import annotations

import io
import itertools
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


def _assert_lvs(lvm: LVM2, sizes: dict[str, int]) -> None:
    assert {name: lv.open().size for name, lv in lvm.vg.logical_volumes.items()} == sizes
    for name in sizes:
        data = lvm.vg.logical_volumes[name].open().read()
        assert all(data[i : i + 512] == _lvm_pattern(name, i) for i in range(0, len(data), 512))


def test_lvm_metadata_wrap(lvm_metadata_wrap: BinaryIO) -> None:
    """Test that metadata wrapping around the end of the circular metadata area is read."""
    lvm = LVM2(lvm_metadata_wrap)

    mda_header, raw_locns = next(iter(lvm.devices.values()))._metadata_areas[0]
    assert raw_locns[0].offset + raw_locns[0].size > mda_header.size

    assert lvm.vg.seqno == 8
    _assert_lvs(lvm, {"root": 0x40000, "home": 0x20000})


def test_lvm_metadata_ignored(lvm_metadata_ignored: list[BinaryIO]) -> None:
    """Test that metadata areas flagged as ignored are not used, regardless of the order of the devices."""
    for devices in itertools.permutations(lvm_metadata_ignored):
        lvm = LVM2(list(devices))

        assert lvm.vg.seqno == 6
        assert lvm.vg.metadata_copies == 1
        _assert_lvs(lvm, {"early": 0x60000, "late": 0x20000, "later": 0x30000})


def test_lvm_metadata_stale(lvm_metadata_stale: list[BinaryIO]) -> None:
    """Test that the metadata with the highest sequence number is used."""
    for devices in (lvm_metadata_stale, lvm_metadata_stale[::-1]):
        lvm = LVM2(devices)

        assert lvm.vg.seqno == 5
        _assert_lvs(lvm, {"a": 0x40000, "b": 0x40000})


def test_lvm_orphan(lvm_orphan: BinaryIO, lvm_no_metadata_area: list[BinaryIO]) -> None:
    """Test that a physical volume without volume group metadata is skipped."""
    with pytest.raises(LVM2Error, match="No volume group metadata found"):
        LVM2(lvm_orphan)

    lvm = LVM2([lvm_orphan, lvm_no_metadata_area[1], lvm_no_metadata_area[0]])
    assert lvm.vg.name == "testvg_mda0"
    assert lvm.devices[next(iter(lvm.devices))].metadata is None


def test_lvm_no_metadata_area(lvm_no_metadata_area: list[BinaryIO]) -> None:
    """Test a volume group with a physical volume that has no metadata area, in both device orders."""
    for devices in (lvm_no_metadata_area, lvm_no_metadata_area[::-1]):
        lvm = LVM2(devices)

        assert lvm.vg.seqno == 4
        _assert_lvs(lvm, {"on_pv0": 0x40000, "on_pv1": 0x40000, "spans": 0x80000})


def test_lvm_metadata_damaged(lvm_metadata_damaged: BinaryIO) -> None:
    """Test that the second metadata area is used when the header of the first one is damaged."""
    lvm = LVM2(lvm_metadata_damaged)

    assert lvm.vg.seqno == 2
    _assert_lvs(lvm, {"lv": 0x60000})
