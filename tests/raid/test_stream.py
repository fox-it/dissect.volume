from __future__ import annotations

from io import BytesIO

import pytest

from dissect.volume.raid.raid import PhysicalDisk, VirtualDisk
from dissect.volume.raid.stream import Layout, Level

STRIPE_SIZE = 512


@pytest.mark.parametrize(
    ("level", "layout", "stripes"),
    [
        pytest.param(Level.RAID5, Layout.RIGHT_SYMMETRIC, ["P34", "0P5", "12P"], id="raid5"),
        # Two near copies
        pytest.param(Level.RAID10, 0x102, ["024", "024", "135", "135"], id="raid10"),
    ],
)
def test_read_multiple_stripes(level: int, layout: int, stripes: list[str]) -> None:
    """Test a read of more than one stripe, which may not have data of the stripes after it on the same disk."""
    disk_map = {
        i: (0, PhysicalDisk(BytesIO(b"".join(name.encode() * STRIPE_SIZE for name in names)), 0, len(names)))
        for i, names in enumerate(stripes)
    }
    virtual_disk = VirtualDisk("test", "", 6 * STRIPE_SIZE, level, layout, STRIPE_SIZE, len(stripes), disk_map)

    assert virtual_disk.open().read() == b"".join(name.encode() * STRIPE_SIZE for name in "012345")
