from __future__ import annotations

import io
import re
from typing import BinaryIO

import pytest

from dissect.volume.exceptions import LVM2Error
from dissect.volume.lvm import LVM2
from dissect.volume.lvm.c_lvm2 import c_lvm
from dissect.volume.lvm.metadata import RAIDSegment, StripedSegment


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


def test_lvm_raid(lvm_raid: list[BinaryIO]) -> None:
    """Test that a volume group with RAID logical volumes can be opened."""
    lvm = LVM2(lvm_raid)

    visible = {lv.name: lv.type for lv in lvm.vg.lv if lv.is_visible}
    assert visible == {
        "root": "striped",
        "r1": "raid1",
        "r0": "raid0",
        "r5": "raid5_ls",
        "r10": "raid10",
        "home": "striped",
    }
    assert len(lvm.vg.lv) == 26

    raid1 = lvm.vg.logical_volumes["r1"].segments[0]
    assert isinstance(raid1, RAIDSegment)
    assert (raid1.device_count, raid1.stripe_count, raid1.stripe_size, raid1.region_size) == (2, None, None, 128)
    assert raid1.raids == [("r1_rmeta_0", "r1_rimage_0"), ("r1_rmeta_1", "r1_rimage_1")]

    raid0 = lvm.vg.logical_volumes["r0"].segments[0]
    assert (raid0.device_count, raid0.stripe_count, raid0.stripe_size) == (None, 2, 16)
    assert raid0.raid0_lvs == ["r0_rimage_0", "r0_rimage_1"]

    raid10 = lvm.vg.logical_volumes["r10"].segments[0]
    assert (raid10.device_count, raid10.data_copies, raid10.stripe_size) == (4, 2, 16)

    for name, size in (("root", 0x40000), ("home", 0x20000)):
        data = lvm.vg.logical_volumes[name].open().read()
        assert len(data) == size
        assert data.startswith(f"<{name}:{0:010x}>".encode())
        assert data[-512:].startswith(f"<{name}:{size - 512:010x}>".encode())


LVM_RAID_TYPES = {
    "r0": "raid0",
    "r0m": "raid0_meta",
    "r1": "raid1",
    "r1m3": "raid1",
    "r4": "raid4",
    "r5ls": "raid5_ls",
    "r5la": "raid5_la",
    "r5rs": "raid5_rs",
    "r5ra": "raid5_ra",
    "r5n": "raid5_n",
    "r6zr": "raid6_zr",
    "r6nr": "raid6_nr",
    "r6nc": "raid6_nc",
    "r6ls_6": "raid6_ls_6",
    "r6la_6": "raid6_la_6",
    "r6rs_6": "raid6_rs_6",
    "r6ra_6": "raid6_ra_6",
    "r6n_6": "raid6_n_6",
    "r10": "raid10",
}


def _raid_pattern(name: str) -> bytes:
    start = list(LVM_RAID_TYPES).index(name) * 8192
    return b"".join((b"<%08x>" % sector).ljust(512, b"\x00") for sector in range(start, start + 768))


@pytest.mark.parametrize("name", LVM_RAID_TYPES)
def test_lvm_raid_read(lvm_raid_types: list[BinaryIO], name: str) -> None:
    """Test that the RAID types read the data that the kernel wrote to them."""
    lv = LVM2(lvm_raid_types).vg.logical_volumes[name]
    assert lv.type == LVM_RAID_TYPES[name]

    expected = _raid_pattern(name)
    fh = lv.open()
    assert fh.read() == expected

    fh.seek(0x1E00)
    assert fh.read(0x5000) == expected[0x1E00:0x6E00]


def test_lvm_raid_missing_disk(lvm_raid_types: list[BinaryIO]) -> None:
    """Test that a mirror reads from the other disk, and that other types raise an error."""
    lvs = LVM2(lvm_raid_types[1:]).vg.logical_volumes
    assert lvs["r1"].open().read() == _raid_pattern("r1")

    for name in ("r0", "r5ls", "r6zr", "r10"):
        with pytest.raises(LVM2Error):
            lvs[name].open()


def test_lvm_raid_reshaped(lvm_raid_types: list[BinaryIO]) -> None:
    """Test that a reshaped volume raises an error, its data can start at another offset."""
    lv = LVM2(lvm_raid_types).vg.logical_volumes["r5ls"]
    lv.segments[0].reshape_count = 16
    with pytest.raises(LVM2Error, match="Reshaped"):
        lv.open()
