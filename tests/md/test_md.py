from __future__ import annotations

from io import BytesIO
from itertools import combinations, product
from typing import BinaryIO

import pytest

from dissect.volume.exceptions import RAIDError
from dissect.volume.md.md import MD, find_super_block
from dissect.volume.raid.stream import RAID0Stream


@pytest.mark.parametrize(
    ("fixture", "name", "uuid", "level", "size", "num_test_blocks"),
    [
        pytest.param(
            "md_linear",
            "fedora:linear",
            "3657debc-2cb4-6c49-d01c-76653ae532ac",
            -1,
            0x200000,
            512,
            id="linear",
        ),
        pytest.param(
            "md_raid0",
            "fedora:raid0",
            "e6b48b47-f483-6050-6591-94edd9949c0e",
            0,
            0x500000,
            512,
            id="raid0",
        ),
        pytest.param(
            "md_raid1",
            "fedora:raid1",
            "914306a9-ed9f-19b3-c26b-9d1f5a37ddcf",
            1,
            0x200000,
            512,
            id="raid1",
        ),
        pytest.param(
            "md_raid4",
            "fedora:raid4",
            "0baab6c0-a8b6-6d02-1f24-d25cb6fc685c",
            4,
            0x200000,
            512,
            id="raid4",
        ),
        pytest.param(
            "md_raid5",
            "fedora:raid5",
            "04285eaf-4cf2-4b78-dbf9-550e7430ac94",
            5,
            0x200000,
            512,
            id="raid5",
        ),
        pytest.param(
            "md_raid6",
            "fedora:raid6",
            "bc6b1414-2b5d-0dbc-a9fe-6961381d366c",
            6,
            0x200000,
            512,
            id="raid6",
        ),
        pytest.param(
            "md_raid10_near",
            "fedora:raid10",
            "60d4301a-e126-1f61-86d6-86066e59bbce",
            10,
            0x400000,
            512,
            id="raid10-near",
        ),
        pytest.param(
            "md_raid10_offset",
            "fedora:raid10",
            "002d36c1-461d-a24d-1f66-5a18a8dc4ac4",
            10,
            0x400000,
            512,
            id="raid10-offset",
        ),
        pytest.param(
            "md_raid10_far",
            "fedora:raid10",
            "372f3c42-2686-c157-b6ef-9a01ff20485f",
            10,
            0x400000,
            512,
            id="raid10-far",
        ),
        pytest.param(
            "md_90_raid1",
            None,
            "810dec20-9deb-9b1b-6ae8-99361087e917",
            1,
            0x2F0000,
            512,
            id="90-raid1",
        ),
    ],
)
def test_md_read(
    fixture: str, name: str, uuid: str, level: int, size: int, num_test_blocks: int, request: pytest.FixtureRequest
) -> None:
    md = MD(request.getfixturevalue(fixture))

    conf = md.configurations
    assert len(conf) == 1
    assert len(conf[0].virtual_disks) == 1

    vd = conf[0].virtual_disks[0]
    assert vd.name == name
    assert vd.uuid == uuid
    assert vd.level == level
    assert vd.size == size

    fh = vd.open()
    for i in range(1, num_test_blocks + 1):
        assert fh.read(4096) == i.to_bytes(2, "little") * 2048, f"Failed at block {i}"


def test_md_raid0_zones(md_raid0: list[BinaryIO]) -> None:
    md = MD(md_raid0)

    conf = md.configurations
    assert len(conf) == 1
    assert len(conf[0].virtual_disks) == 1

    vd = conf[0].virtual_disks[0]

    fh = vd.open()

    assert isinstance(fh, RAID0Stream)
    assert len(fh.zones) == 2

    assert fh.zones[0].zone_end == 3145728
    assert fh.zones[0].dev_start == 0
    assert len(fh.zones[0].devices) == 3

    assert fh.zones[1].zone_end == 5242880
    assert fh.zones[1].dev_start == 1048576
    assert len(fh.zones[1].devices) == 2


def test_md_search_sb_none_size() -> None:
    fh = BytesIO()
    fh.size = None

    assert find_super_block(fh) == (None, None, None)


def test_md_raid1_multiple_disks(md_raid1: list[BinaryIO]) -> None:
    md = MD(md_raid1[-1:])

    conf = md.configurations
    vd = conf[0].virtual_disks[0]

    assert vd.level == 1
    assert vd.size == 0x200000

    fh = vd.open()
    for i in range(1, 512 + 1):
        assert fh.read(4096) == i.to_bytes(2, "little") * 2048, f"Failed at block {i}"


@pytest.mark.parametrize(
    ("fixture", "disks"),
    [
        # Missing any one disk should work
        *product(["md_raid10_near", "md_raid10_offset", "md_raid10_far"], combinations(range(4), 3)),
        # Missing two disks should work as long as they don't have copies of the same data
        ("md_raid10_near", (0, 2)),
        ("md_raid10_near", (0, 3)),
        ("md_raid10_near", (1, 2)),
        ("md_raid10_near", (1, 3)),
        ("md_raid10_offset", (0, 2)),
        ("md_raid10_offset", (1, 3)),
        ("md_raid10_far", (0, 2)),
        ("md_raid10_far", (1, 3)),
    ],
)
def test_md_raid10_fallback(fixture: str, disks: tuple[int, ...], request: pytest.FixtureRequest) -> None:
    """Test that a RAID10 set with missing disks is readable if the other disks have a copy of all data."""
    fhs = request.getfixturevalue(fixture)
    vd = MD([fhs[i] for i in disks]).configurations[0].virtual_disks[0]

    assert vd.size == 0x400000

    fh = vd.open()
    for i in range(1, 512 + 1):
        assert fh.read(4096) == i.to_bytes(2, "little") * 2048, f"Failed at block {i}"


@pytest.mark.parametrize(
    ("fixture", "disks", "offset"),
    [
        ("md_raid10_near", (0,), 0x80000),
        ("md_raid10_near", (0, 1), 0x80000),
        ("md_raid10_near", (2, 3), 0),
        ("md_raid10_offset", (0, 1), 0x100000),
        ("md_raid10_offset", (0, 3), 0x80000),
        ("md_raid10_offset", (1, 2), 0x180000),
        ("md_raid10_offset", (2, 3), 0),
        ("md_raid10_far", (0, 1), 0x100000),
        ("md_raid10_far", (0, 3), 0x80000),
        ("md_raid10_far", (1, 2), 0x180000),
        ("md_raid10_far", (2, 3), 0),
    ],
)
def test_md_raid10_missing_copies(
    fixture: str, disks: tuple[int, ...], offset: int, request: pytest.FixtureRequest
) -> None:
    """Test that a RAID10 set is readable up to the first stripe that has no copy on any of the disks."""
    fhs = request.getfixturevalue(fixture)

    fh = MD([fhs[i] for i in disks]).configurations[0].virtual_disks[0].open()
    for i in range(1, offset // 4096 + 1):
        assert fh.read(4096) == i.to_bytes(2, "little") * 2048, f"Failed at block {i}"

    with pytest.raises(RAIDError, match=f"Unable to find device for offset {offset} "):
        fh.read(4096)
