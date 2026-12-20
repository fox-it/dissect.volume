from __future__ import annotations

import io
import struct

from dissect.volume import vss


def store_block(kind: int, offset: int, data: bytes, next_offset: int = 0) -> bytes:
    header = struct.pack("<16sIIQQQQ72x", vss.VSS_IDENTIFIER, 1, kind, 0, offset, next_offset, 0)
    return (header + data).ljust(vss.BLOCK_SIZE, b"\x00")


def test_block_list_with_empty_entries() -> None:
    size = vss.BLOCK_SIZE
    first = struct.pack("<QQQII", size, 0, 5 * size, 0, 0)
    second = struct.pack("<QQQII", 3 * size, size, 6 * size, 0, 0)
    third = struct.pack("<QQQII", 4 * size, 2 * size, 7 * size, 0, 0)
    index = vss.RECORD_TYPE.STORE_INDEX
    data = store_block(index, size, first + bytes(len(first)) + second, 2 * size)
    data += store_block(index, 2 * size, third)

    store = vss.Store.__new__(vss.Store)
    store.fh = io.BytesIO(bytes(size) + data + b"L" * (2 * size) + b"A" * size + b"B" * size + b"C" * size)
    store.next_store = None
    store.block_list = vss.BlockList(store, size)
    assert list(store.block_list.map.map) == [1, 3, 4]
    assert store.read_block(3) == b"B" * size
    assert store.read_block(4) == b"C" * size


def test_range_list_with_block_padding() -> None:
    size = vss.BLOCK_SIZE
    first = struct.pack("<QQQ", 5 * size, 0, size)
    second = struct.pack("<QQQ", 6 * size, size, 2 * size)
    third = struct.pack("<QQQ", 8 * size, 3 * size, size)
    kind = vss.RECORD_TYPE.STORE_BLOCK_RANGE
    data = store_block(kind, size, first + bytes(len(first)) + second, 2 * size)
    data += store_block(kind, 2 * size, third)

    store = vss.Store.__new__(vss.Store)
    store.fh = io.BytesIO(bytes(size) + data)
    ranges = vss.RangeList(store, size)
    assert [(entry.store_offset, entry.relative_offset, entry.size) for entry in ranges.entries] == [
        (5 * size, 0, size),
        (6 * size, size, 2 * size),
        (8 * size, 3 * size, size),
    ]
