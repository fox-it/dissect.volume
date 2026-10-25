from __future__ import annotations

import io
import struct
from types import SimpleNamespace

import pytest

from dissect.volume import vss
from dissect.volume.exceptions import Error

BLOCK_SIZE = vss.BLOCK_SIZE
ENTRY_SIZE = vss.STORE_RANGELIST_ENTRY_SIZE


def _block(offset: int, next_offset: int, entries: dict[int, tuple[int, int, int]]) -> bytes:
    """Build a 16 KiB range list block at ``offset``, with ``entries`` in the given entry slots."""
    header = vss.c_vss.store_header(
        identifier=vss.VSS_IDENTIFIER,
        version=1,
        record_type=vss.RECORD_TYPE.STORE_BLOCK_RANGE,
        offset=offset,
        next_offset=next_offset,
    ).dumps()
    data = bytearray(BLOCK_SIZE - len(header))
    for slot, entry in entries.items():
        struct.pack_into("<QQQ", data, slot * ENTRY_SIZE, *entry)
    return header + bytes(data)


def _range_list(blocks: dict[int, bytes], first: int) -> vss.RangeList:
    image = bytearray(max(blocks) + BLOCK_SIZE)
    for offset, block in blocks.items():
        image[offset : offset + BLOCK_SIZE] = block
    return vss.RangeList(SimpleNamespace(fh=io.BytesIO(bytes(image))), first)


def test_vss_range_list_full_block() -> None:
    """Test that a block's last whole entry is read and its 8 leftover bytes are not."""
    slots = (BLOCK_SIZE - len(vss.c_vss.store_header)) // ENTRY_SIZE
    assert slots == 677

    range_list = _range_list({0x4000: _block(0x4000, 0, {0: (1, 2, 3), slots - 1: (4, 5, 6)})}, 0x4000)

    assert [(e.store_offset, e.relative_offset, e.size) for e in range_list.entries] == [(1, 2, 3), (4, 5, 6)]
    assert range_list.header.offset == 0x4000


def test_vss_range_list_chained_blocks() -> None:
    """Test that the entries of a second block are read in step, after a gap in the first."""
    blocks = {
        0x4000: _block(0x4000, 0xC000, {0: (1, 2, 3), 2: (7, 8, 9)}),
        0xC000: _block(0xC000, 0, {0: (10, 11, 12), 1: (13, 14, 15)}),
    }
    range_list = _range_list(blocks, 0x4000)

    assert [(e.store_offset, e.relative_offset, e.size) for e in range_list.entries] == [
        (1, 2, 3),
        (7, 8, 9),
        (10, 11, 12),
        (13, 14, 15),
    ]
    assert range_list.header.offset == 0x4000


def test_vss_range_list_chain_loops() -> None:
    """Test that a range list chain naming a block already read raises."""
    blocks = {
        0x4000: _block(0x4000, 0xC000, {0: (1, 2, 3)}),
        0xC000: _block(0xC000, 0x4000, {0: (4, 5, 6)}),
    }

    with pytest.raises(Error, match="comes back"):
        _range_list(blocks, 0x4000)


def test_vss_range_list_wrong_record_type() -> None:
    """Test that a block that is not a range list block raises."""
    block = bytearray(_block(0x4000, 0, {0: (1, 2, 3)}))
    struct.pack_into("<I", block, 20, vss.RECORD_TYPE.STORE_INDEX)

    with pytest.raises(Error, match="invalid store header type"):
        _range_list({0x4000: bytes(block)}, 0x4000)


@pytest.mark.parametrize("second", [False, True])
def test_vss_range_list_every_slot_used(second: bool) -> None:
    """Test a range list whose first block has every entry slot used, alone or followed by a second block."""
    slots = (BLOCK_SIZE - len(vss.c_vss.store_header)) // ENTRY_SIZE
    blocks = {0x4000: _block(0x4000, 0xC000 if second else 0, {i: (i + 1, i + 1, i + 1) for i in range(slots)})}
    expected = [(i + 1, i + 1, i + 1) for i in range(slots)]
    if second:
        blocks[0xC000] = _block(0xC000, 0, {0: (1000, 1001, 1002), 1: (1003, 1004, 1005)})
        expected += [(1000, 1001, 1002), (1003, 1004, 1005)]

    range_list = _range_list(blocks, 0x4000)

    assert [(e.store_offset, e.relative_offset, e.size) for e in range_list.entries] == expected


def test_vss_range_list_blocks_overlap() -> None:
    """Test that a range list chain naming a part of a block already read raises."""
    first = bytearray(_block(0x4000, 0x4030, {}))
    header = _block(0x4030, 0, {})[:128]
    first[0x30 : 0x30 + 128] = header

    with pytest.raises(Error, match="comes back to the block at offset 16384 "):
        _range_list({0x4000: bytes(first), 0x8000: bytes(BLOCK_SIZE)}, 0x4000)


def test_vss_range_list_offset_zero() -> None:
    """Test that a range list at offset 0 raises, as there is no range list block there."""
    with pytest.raises(Error):
        vss.RangeList(SimpleNamespace(fh=io.BytesIO(bytes(BLOCK_SIZE))), 0)
