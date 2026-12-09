# Reference:
# - https://github.com/freebsd/freebsd-src/blob/main/sys/geom/part/g_part_bsd.c
from __future__ import annotations

import io
from typing import TYPE_CHECKING, BinaryIO
from uuid import UUID

from dissect.volume.disk.partition import Partition
from dissect.volume.disk.schemes.c_bsd import FS_NAMES, c_bsd
from dissect.volume.exceptions import DiskError

if TYPE_CHECKING:
    from collections.abc import Iterator


class BSD:
    """BSD disklabel."""

    TYPES = (
        # MBR FreeBSD
        0xA5,
        # MBR OpenBSD
        0xA6,
        # MBR NetBSD
        0xA9,
        # MBR DragonFlyBSD
        0x6C,
        # GPT DragonFlyBSD disklabel32
        UUID("9D087404-1CA5-11DC-8817-01301BB8A9F5"),
        # GPT DragonFlyBSD disklabel64
        UUID("3D48CE54-1D16-11DC-8696-01301BB8A9F5"),
        # GPT FreeBSD disklabel
        UUID("516E7CB4-6ECF-11D6-8FF8-00022D09712B"),
    )

    def __init__(self, fh: BinaryIO, sector_size: int = 512):
        self.fh = fh
        self.sector_size = sector_size

        # BSD disklabel is usually part of another partition scheme such as MBR or GPT.
        # The actual BSD disklabel info always starts at the second sector.
        offset = fh.seek(sector_size, io.SEEK_CUR)
        data = fh.read(512)
        magic = c_bsd.uint32(data)

        if magic == c_bsd.BSD_MAGIC:
            # disklabel
            self.disklabel = c_bsd.disklabel(data)
            self.type = 32

            if (self.disklabel.d_magic, self.disklabel.d_magic2) != (c_bsd.BSD_MAGIC, c_bsd.BSD_MAGIC):
                raise DiskError(
                    f"Invalid BSD disklabel magic, expected {c_bsd.BSD_MAGIC:#x}, "
                    f"got ({self.disklabel.d_magic:#x}, {self.disklabel.d_magic2:#x})."
                )
        elif magic == c_bsd.DISKMAGIC64:
            # disklabel64
            self.disklabel = c_bsd.disklabel64(data)
            self.type = 64
        else:
            raise DiskError(
                f"Invalid BSD disklabel magic, expected {c_bsd.BSD_MAGIC:#x} or {c_bsd.DISKMAGIC64:#x}, got {magic:#x}."
            )

        self._partitions_offset = offset + len(self.disklabel)
        self.partitions = list(self._partitions())

    def _partitions(self) -> Iterator[Partition]:
        table_offset = 0
        if self.type == 32:
            # Get the table offset first
            self.fh.seek(self._partitions_offset + (c_bsd.BSD_PART_RAW * len(c_bsd.partition)))
            table_offset = c_bsd.partition(self.fh).p_offset

        self.fh.seek(self._partitions_offset)
        for i in range(self.disklabel.d_npartitions):
            if self.type == 32:
                partition = c_bsd.partition(self.fh)
                if i == c_bsd.BSD_PART_RAW:
                    # Skip internal partition
                    continue

                if partition.p_size == 0 or partition.p_fstype == 0:
                    continue

                if partition.p_offset < table_offset:
                    continue

                offset = (partition.p_offset - table_offset) * self.sector_size
                size = partition.p_size * self.sector_size
                guid = None
            elif self.type == 64:
                partition = c_bsd.partition64(self.fh)
                if i == c_bsd.BSD_PART_RAW:
                    # Skip internal partition
                    continue

                if (partition.p_boffset == 0 and partition.p_bsize == 0) or partition.p_fstype == 0:
                    continue

                offset = partition.p_boffset
                size = partition.p_bsize
                guid = UUID(bytes_le=partition.p_stor_uuid)

            yield Partition(
                disk=self,
                number=i + 1,  # partitions are 1-indexed
                offset=offset,
                size=size,
                type=partition.p_fstype,
                guid=guid,
                type_str=FS_NAMES.get(partition.p_fstype, "?"),
                raw=partition,
            )
