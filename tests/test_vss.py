from __future__ import annotations

from types import SimpleNamespace

import pytest

from dissect.volume import vss


@pytest.mark.parametrize(
    ("chain", "loops_at"),
    [
        pytest.param({0x4000: 0x4000}, 0x4000, id="to-itself"),
        pytest.param({0x4000: 0x8000, 0x8000: 0xC000, 0xC000: 0x8000}, 0x8000, id="to-an-earlier-block"),
        pytest.param({0x4000: 0x4030, 0x4030: 0x4060, 0x4060: 0}, 0x4000, id="overlapping-after"),
        pytest.param({0x4000: 0x9000, 0x9000: 0x5001, 0x5001: 0}, 0x4000, id="overlapping-before"),
    ],
)
def test_vss_read_block_chain_loop(monkeypatch: pytest.MonkeyPatch, chain: dict[int, int], loops_at: int) -> None:
    """Test that a chain of blocks that comes back to a block already read is an error, not endless reading."""

    def read_block_data(fh: object, offset: int, struct: object) -> tuple[SimpleNamespace, bytes]:
        return SimpleNamespace(next_offset=chain[offset]), b"x"

    monkeypatch.setattr(vss, "read_block_data", read_block_data)
    with pytest.raises(vss.Error, match=f"comes back to the block at offset {loops_at} "):
        vss.read_block(None, 0x4000, None)


def test_vss_read_block_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that a chain that ends is read whole, in order."""
    chain = {0x4000: 0x8000, 0x8000: 0xC000, 0xC000: 0}

    def read_block_data(fh: object, offset: int, struct: object) -> tuple[SimpleNamespace, bytes]:
        return SimpleNamespace(next_offset=chain[offset]), offset.to_bytes(4, "big")

    monkeypatch.setattr(vss, "read_block_data", read_block_data)
    header, data = vss.read_block(None, 0x4000, None)
    assert header.next_offset == 0x8000
    assert data == b"".join(offset.to_bytes(4, "big") for offset in (0x4000, 0x8000, 0xC000))
