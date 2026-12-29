from __future__ import annotations

from typing import TYPE_CHECKING, BinaryIO

from dissect.volume.disk.partition import Partition
from dissect.volume.disk.schemes.c_apm import c_apm
from dissect.volume.exceptions import DiskError

if TYPE_CHECKING:
    from collections.abc import Iterator


class APM:
    """Apple Partition Map."""

    def __init__(self, fh: BinaryIO, sector_size: int = 512):
        self.fh = fh
        self.sector_size = sector_size
        self.apm = c_apm.partition_entry(fh)

        if self.apm.signature == b"ER":
            # We parsed the boot jump, the offset is conveniently in reserved_1 field
            fh.seek(self.apm.reserved_1)
            self.apm = c_apm.partition_entry(fh)

        if self.apm.signature != b"PM":
            raise DiskError(f"Invalid APM signature, expected 'PM', got {self.apm.signature!r}.")

        self._partitions_offset = fh.tell()
        self.partitions: list[Partition] = list(self._partitions())

    def _partitions(self) -> Iterator[Partition]:
        self.fh.seek(self._partitions_offset)
        for i in range(self.apm.partition_count):
            p = self.apm if i == 0 else c_apm.partition_entry(self.fh)

            yield Partition(
                disk=self,
                number=i + 1,  # partitions are 1-indexed
                offset=p.partition_start * self.sector_size,
                size=p.partition_size * self.sector_size,
                type=p.partition_type.rstrip(b"\x00").decode(),
                name=p.partition_name.rstrip(b"\x00").decode(),
                raw=p,
            )
