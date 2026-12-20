from __future__ import annotations

import io
from types import SimpleNamespace

import pytest

from dissect.volume import vss


def bitmap(bit: bool) -> vss.StoreBitmap:
    result = vss.StoreBitmap.__new__(vss.StoreBitmap)
    result.data = bytes([bit])
    return result


def make_store(current: bool, previous: bool | None) -> vss.Store:
    store = vss.Store.__new__(vss.Store)
    store.fh = io.BytesIO(b"V" * vss.BLOCK_SIZE)
    store.next_store = None
    store.desc3 = SimpleNamespace(store_previous_bitmap_offset=0)
    store.block_list = SimpleNamespace(map=vss.BlockMap())
    store.bitmap = bitmap(current)
    if previous is not None:
        store.previous_bitmap = bitmap(previous)
    return store


@pytest.mark.parametrize(
    ("current", "previous", "zero_fill"),
    [
        (False, None, False),
        (True, None, True),
        (False, False, False),
        (False, True, False),
        (True, False, False),
        (True, True, True),
    ],
)
def test_unmapped_block(current: bool, previous: bool | None, zero_fill: bool) -> None:
    store = make_store(current, previous)
    expected = bytes(vss.BLOCK_SIZE) if zero_fill else b"V" * vss.BLOCK_SIZE
    assert store.read_block(0) == expected


def test_missing_previous_bitmap() -> None:
    store = make_store(False, None)
    store.fh.seek(42)
    assert store.previous_bitmap is None
    assert store.fh.tell() == 42


def test_unmapped_block_from_older_store() -> None:
    older = make_store(False, None)
    newer = make_store(True, True)
    older.next_store = newer
    assert older.read_block(0) == b"V" * vss.BLOCK_SIZE
    assert newer.read_block(0) == bytes(vss.BLOCK_SIZE)


def test_reverse_descriptor_takes_precedence() -> None:
    store = make_store(True, True)
    store.block_list.map.reverse[0] = object()
    assert store.read_block(0) == b"V" * vss.BLOCK_SIZE
