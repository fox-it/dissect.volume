from __future__ import annotations

import itertools
from typing import TYPE_CHECKING, BinaryIO

from dissect.cstruct import cstruct

from dissect.volume.disk.partition import Partition
from dissect.volume.exceptions import DiskError

if TYPE_CHECKING:
    from collections.abc import Iterator

mbr_def = """
typedef struct part_s {
    uint8   bootable;       // +0: 0x80/0x00 - bootable/not bootable
    uint8   start_head;     // +1: head (start)
    uint16  start_cyl_sec;  // +2: cyl+sect (start)
    uint8   type;           // +4: type
    uint8   end_head;       // +5: head (end)
    uint16  end_cyl_sec;    // +6: cyl+sec (end)
    uint32  sector_ofs;     // +8: offset in sectors
    uint32  sector_size;    // +12: size in sectors
} part;

typedef struct mbr_s {
    char    bootcode[0x1b8];
    uint32  vol_no;
    uint16  pad1;
    part    part[4];
    uint16  bootsig;
} mbr;
"""

c_mbr = cstruct().load(mbr_def)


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
        ebr_offset: int | None = None,
        logical_numbers: Iterator[int] | None = None,
    ) -> Iterator[Partition]:
        is_primary = logical_numbers is None
        if is_primary:
            # Logical partitions are numbered from 5 in the order of the EBR chain, like Linux and fdisk do
            logical_numbers = itertools.count(5)

        links = []
        for num, partition in enumerate(mbr.part):
            if partition.type == 0x00:
                continue

            part_offset = offset + partition.sector_ofs * self.sector_size

            if partition.type in (0x05, 0x0F, 0x85):  # Extended
                if not ebr_offset:
                    ebr_offset = part_offset
                else:
                    # Chained extended MBRs are relative to the first one
                    part_offset = ebr_offset + partition.sector_ofs * self.sector_size

                if is_primary:
                    yield from self._extended_partitions(part_offset, ebr_offset, logical_numbers)
                else:
                    # The data partitions of an EBR come before the next EBR in the chain, whatever the entry order
                    links.append(part_offset)

                continue

            yield Partition(
                disk=self,
                number=num + 1 if is_primary else next(logical_numbers),  # partitions are 1-indexed
                offset=part_offset,
                size=partition.sector_size * self.sector_size,
                type=partition.type,
                flags=partition.bootable,
                raw=partition,
            )

        for link in links:
            yield from self._extended_partitions(link, ebr_offset, logical_numbers)

    def _extended_partitions(self, offset: int, ebr_offset: int, logical_numbers: Iterator[int]) -> Iterator[Partition]:
        self.fh.seek(offset)
        e_mbr = c_mbr.mbr_s(self.fh)
        yield from self._partitions(e_mbr, offset, ebr_offset, logical_numbers)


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
