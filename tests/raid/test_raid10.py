from __future__ import annotations

from io import BytesIO
from typing import BinaryIO

import pytest

from dissect.volume.exceptions import RAIDError
from dissect.volume.raid.raid import PhysicalDisk, VirtualDisk
from dissect.volume.raid.stream import Level

STRIPE_SIZE = 512


@pytest.mark.parametrize(
    ("layout", "data", "stripes"),
    [
        pytest.param(0x102, "012345", ["024", "024", "135", "135"], id="near"),
        # The second copy can be in the next stripe of the first disk
        pytest.param(0x102, "012345", ["0134", "0235", "1245"], id="near-uneven"),
        pytest.param(0x103, "0123", ["012", "013", "023", "123"], id="near-three-copies"),
        pytest.param(0x10201, "012345", ["0235", "1043", "2154"], id="offset"),
        pytest.param(0x201, "012345", ["0325", "1403", "2514"], id="far"),
        # DDF volumes can be smaller than what fits on the disks
        pytest.param(0x201, "0123", ["0325", "1403", "2514"], id="far-small-volume"),
        # Copies stay within the same set of disks: disks 0 and 1, or disks 2 to 4
        pytest.param(0x40201, "0123456789", ["0516", "1605", "2749", "3827", "4938"], id="far-sets"),
    ],
)
def test_raid10_missing_disks(layout: int, data: str, stripes: list[str]) -> None:
    """Test reads from RAID10 sets with one missing disk, and from every copy with all other disks missing."""
    buffers = [b"".join(name.encode() * STRIPE_SIZE for name in disk) for disk in stripes]
    disk_map = {i: (0, PhysicalDisk(BytesIO(buf), 0, len(buf))) for i, buf in enumerate(buffers)}

    def open_disks(disks: set[int]) -> BinaryIO:
        return VirtualDisk(
            "test",
            "",
            len(data) * STRIPE_SIZE,
            Level.RAID10,
            layout,
            STRIPE_SIZE,
            len(stripes),
            {i: disk_map[i] for i in disks},
            used_dev_size=len(buffers[0]),
        ).open()

    for i, disk in enumerate(stripes):
        fh = open_disks(disk_map.keys() - {i})
        for name in data:
            assert fh.read(STRIPE_SIZE) == name.encode() * STRIPE_SIZE

        fh = open_disks({i})
        for j, name in enumerate(data):
            offset = fh.seek(j * STRIPE_SIZE)
            if name in disk:
                assert fh.read(STRIPE_SIZE) == name.encode() * STRIPE_SIZE
            else:
                with pytest.raises(RAIDError, match=f"Unable to find device for offset {offset} "):
                    fh.read(STRIPE_SIZE)
