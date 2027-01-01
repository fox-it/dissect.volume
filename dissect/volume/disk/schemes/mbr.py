from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING, BinaryIO

from dissect.volume.disk.partition import Partition
from dissect.volume.disk.schemes.c_mbr import c_mbr
from dissect.volume.exceptions import DiskError

if TYPE_CHECKING:
    from collections.abc import Iterator

log = logging.getLogger(__name__)
log.setLevel(os.getenv("DISSECT_LOG_MBR", "CRITICAL"))

# Extended MBRs followed at most, each once (Linux reads at most 256 partitions of a disk)
MAX_EXTENDED_MBRS = 256


class MBR:
    """Master Boot Record."""

    def __init__(self, fh: BinaryIO, sector_size: int = 512):
        self.fh = fh
        self.sector_size = sector_size
        self.offset = fh.tell()
        self.mbr = c_mbr.mbr_s(fh)

        if self.mbr.bootsig != 0xAA55:
            raise DiskError(f"Invalid MBR boot signature. Expected 0xaa55, got 0x{self.mbr.bootsig:x}.")

        # This sucks but don't have a better way atm
        sig = self.mbr.bootcode[3:11]
        if any(v in sig for v in [b"MSDOS", b"MSWIN", b"NTFS", b"FAT", b"EXFAT", b"-FVE-FS-", b"SYSLINUX"]):
            raise DiskError("Sector is a filesystem VBR, not an MBR")

        if _is_fat_boot_sector(self.mbr.bootcode):
            raise DiskError("Sector is a FAT filesystem VBR, not an MBR")

        if self.mbr.bootcode[18:38] == b"Hit Esc for .altboot" or self.mbr.bootcode[168:174] == b"\r\nQNX ":
            raise DiskError("Sector is a QNX Boot Sector, not an MBR")

        self.partitions: list[Partition] = list(self._partitions(self.mbr, self.offset))

    def _partitions(
        self,
        mbr: c_mbr.mbr_s,
        offset: int,
        num_start: int = 0,
        ebr_offset: int | None = None,
        seen: set[int] | None = None,
    ) -> Iterator[Partition]:
        seen = set() if seen is None else seen

        for num, partition in enumerate(mbr.part):
            if partition.type == 0x00:
                continue

            part_offset = offset + partition.sector_ofs * self.sector_size

            if partition.type in (0x05, 0x0F, 0x85):  # Extended
                if partition.sector_size == 0:
                    # An empty link ends the chain, as Linux reads it: some phones end theirs with start and size 0,
                    # which would otherwise lead back to the first extended MBR
                    continue

                if not ebr_offset:
                    ebr_offset = part_offset
                else:
                    # Chained extended MBRs are relative to the first one
                    part_offset = ebr_offset + partition.sector_ofs * self.sector_size

                # Stop following the chain where it loops or grows too long, keeping the partitions already found,
                # as Linux does
                if part_offset in seen:
                    log.warning("Extended partition chain loops back to the extended MBR at offset %d", part_offset)
                    continue
                if len(seen) >= MAX_EXTENDED_MBRS:
                    log.warning("More than %d extended MBRs, the rest are not read", MAX_EXTENDED_MBRS)
                    continue
                seen.add(part_offset)

                self.fh.seek(part_offset)
                e_mbr = c_mbr.mbr_s(self.fh)
                yield from self._partitions(e_mbr, part_offset, num_start + num, ebr_offset=ebr_offset, seen=seen)

                continue

            yield Partition(
                disk=self,
                number=num_start + num + 1,  # partitions are 1-indexed
                offset=part_offset,
                size=partition.sector_size * self.sector_size,
                type=partition.type,
                flags=partition.bootable,
                raw=partition,
            )


def _is_fat_boot_sector(sector: bytes) -> bool:
    """Return whether ``sector`` starts with a FAT boot sector, whatever its OEM ID.

    A FAT volume without a partition table starts with a boot sector that has the same boot signature as an MBR,
    and its boot code takes up the space of the MBR partition table. Its OEM ID can be anything, such as
    ``mkfs.fat`` or a vendor's own.

    To keep this check cheap, only check the single-byte fields of its BIOS parameter block. This should be
    accurate enough for the purposes of this check.
    """
    return (
        # Jump (+0): a jump to the boot code, EB xx 90 or E9 xx xx
        ((sector[0] == 0xEB and sector[2] == 0x90) or sector[0] == 0xE9)
        # SectorsPerCluster (+13): a power of two
        and sector[13] in (1, 2, 4, 8, 16, 32, 64, 128)
        # Fats (+16): the number of FATs
        and sector[16] != 0
        # Media (+21): the media descriptor
        and sector[21] in (0xF0, 0xF8, 0xF9, 0xFA, 0xFB, 0xFC, 0xFD, 0xFE, 0xFF)
    )
