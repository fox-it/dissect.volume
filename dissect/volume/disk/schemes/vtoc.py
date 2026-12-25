# Reference:
# - https://github.com/illumos/illumos-gate/blob/e9ca1bbb26cad8329c3ee8858b7c5482600f15e8/usr/src/uts/common/io/cmlb.c
from __future__ import annotations

from typing import TYPE_CHECKING, BinaryIO

from dissect.volume.disk.partition import Partition
from dissect.volume.disk.schemes.c_vtoc import TAG_NAMES, c_vtoc, c_vtoc_be
from dissect.volume.exceptions import DiskError

if TYPE_CHECKING:
    from collections.abc import Iterator

# Slices without data, or with data that is not a filesystem or part of a volume
OTHER_TAGS = (c_vtoc.V_BOOT, c_vtoc.V_BACKUP, c_vtoc.V_ALTSCTR, c_vtoc.V_RESERVED, c_vtoc.V_BIOS_BOOT)


class VTOC:
    """Solaris disk label, which is also called an SMI label.

    On x86 systems the label is part of an MBR partition, and divides that in at most 16 slices. On SPARC systems it is
    at the start of the disk, and has at most 8 slices.

    The name of every partition is the one that Solaris uses, such as ``s0``.
    """

    TYPES = (
        # MBR Solaris (older versions), which is also Linux swap
        0x82,
        # MBR Solaris
        0xBF,
    )

    def __init__(self, fh: BinaryIO, sector_size: int = 512):
        self.fh = fh
        self.sector_size = sector_size

        offset = fh.tell()
        buf = fh.read(c_vtoc.DK_LABEL_SIZE)
        if buf[508:510] == c_vtoc.DKL_MAGIC.to_bytes(2, "big"):
            self.label = c_vtoc_be.dk_label_8(buf)
        else:
            fh.seek(offset + sector_size)
            buf = fh.read(c_vtoc.DK_LABEL_SIZE)
            if buf[508:510] != c_vtoc.DKL_MAGIC.to_bytes(2, "little"):
                raise DiskError(f"Invalid Solaris disk label magic, expected {c_vtoc.DKL_MAGIC:#x}.")
            self.label = c_vtoc.dk_label_16(buf)

        checksum = 0
        for word in memoryview(buf).cast("H"):
            checksum ^= word
        if checksum != 0:
            raise DiskError("Invalid Solaris disk label checksum.")

        self.partitions = list(self._partitions())

    def _partitions(self) -> Iterator[Partition]:
        slices = []
        for i, part in enumerate(self.label.dkl_vtoc.v_part):
            if isinstance(self.label, c_vtoc_be.dk_label_8):
                entry = self.label.dkl_map[i]
                start = entry.dkl_cylno * self.label.dkl_nhead * self.label.dkl_nsect
                size = entry.dkl_nblk
            else:
                start, size = part.p_start, part.p_size

            if size != 0:
                slices.append((i, part, start, size))

        has_data = any(part.p_tag not in OTHER_TAGS for _, part, _, _ in slices)
        for i, part, start, size in slices:
            if part.p_tag == c_vtoc.V_BACKUP and has_data:
                # This slice is the whole disk, so it overlaps with all others
                continue

            yield Partition(
                disk=self,
                number=i + 1,  # partitions are 1-indexed
                offset=start * self.sector_size,
                size=size * self.sector_size,
                type=part.p_tag,
                name=f"s{i}",
                flags=part.p_flag,
                type_str=TAG_NAMES.get(part.p_tag, "?"),
                raw=part,
            )
