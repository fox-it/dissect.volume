from __future__ import annotations

import struct

import pytest

from dissect.volume import vss
from dissect.volume.c_vss import BLOCK_FLAG


def descriptor(original: int, relative: int, store: int = 0, flags: int = 0) -> vss.BlockDescriptor:
    size = vss.BLOCK_SIZE
    return vss.BlockDescriptor(struct.pack("<QQQII", original * size, relative * size, store * size, flags, 0))


@pytest.mark.parametrize("chained", [False, True])
def test_resolve_forwarded_block(chained: bool) -> None:
    blocks = vss.BlockMap()
    blocks.add(descriptor(4, 8, flags=BLOCK_FLAG.IS_FORWARDER))
    if chained:
        blocks.add(descriptor(8, 9, flags=BLOCK_FLAG.IS_FORWARDER))
    blocks.add(descriptor(9 if chained else 8, 2, store=6))

    assert set(blocks.map) == {4}
    assert blocks.map[4].original_offset == 4 * vss.BLOCK_SIZE
    assert blocks.map[4].store_offset == 6 * vss.BLOCK_SIZE
    assert not blocks.reverse


def test_relative_offset_does_not_consume_forwarder() -> None:
    blocks = vss.BlockMap()
    forwarder = descriptor(4, 8, flags=BLOCK_FLAG.IS_FORWARDER)
    blocks.add(forwarder)
    blocks.add(descriptor(3, 8, store=7))

    assert blocks.reverse == {8: forwarder}
    assert blocks.map[3].original_offset == 3 * vss.BLOCK_SIZE
    assert blocks.map[4] is forwarder


def test_overlay_does_not_consume_forwarder() -> None:
    blocks = vss.BlockMap()
    forwarder = descriptor(4, 8, flags=BLOCK_FLAG.IS_FORWARDER)
    overlay = descriptor(8, 2, store=7, flags=BLOCK_FLAG.IS_OVERLAY)
    blocks.add(forwarder)
    blocks.add(overlay)

    assert blocks.reverse == {8: forwarder}
    assert blocks.map == {4: forwarder, 8: overlay}
