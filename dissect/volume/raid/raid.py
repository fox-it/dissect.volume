from __future__ import annotations

from typing import BinaryIO

from dissect.util.stream import RangeStream

from dissect.volume.raid.stream import (
    Level,
    LinearStream,
    RAID0Stream,
    RAID10Stream,
    RAID456Stream,
)

DiskMap = dict[int, tuple[int, "PhysicalDisk"]]
"""A dict of the structure: {disk_idx: {data_offset: PhysicalDisk}}"""


class RAID:
    def __init__(self, configurations: list[Configuration]):
        self.configurations = configurations


class Configuration:
    def __init__(self, physical_disks: list[PhysicalDisk], virtual_disks: list[VirtualDisk]):
        self.physical_disks = physical_disks
        self.virtual_disks = virtual_disks


class PhysicalDisk:
    def __init__(self, fh: BinaryIO, offset: int, size: int):
        self.fh = fh
        self.offset = offset
        self.size = size

    def open(self) -> BinaryIO:
        """Return a file-like object of the data section of the disk."""
        return RangeStream(self.fh, self.offset, self.size)


class VirtualDisk:
    """A virtual disk of a RAID configuration.

    Args:
        name: The name of the virtual disk.
        uuid: The identifier of the virtual disk.
        size: The size of the virtual disk in bytes.
        level: The RAID level, see :class:`~dissect.volume.raid.stream.Level`.
        layout: The layout for the RAID level, with the same values as Linux MD.
        stripe_size: The number of bytes in a stripe on a single disk.
        num_disks: The number of disks in the set, including missing disks.
        disk_map: The available disks, with the offset of the data of this virtual disk on each of them.
        used_dev_size: The number of bytes this virtual disk uses on each disk, which can be less than the size of the
            disk. Only required for RAID10 with far copies, to find those copies. Called "Used Dev Size" by mdadm.
    """

    def __init__(
        self,
        name: str,
        uuid: str,
        size: int,
        level: int,
        layout: int,
        stripe_size: int,
        num_disks: int,
        disk_map: DiskMap,
        *,
        used_dev_size: int | None = None,
    ):
        self.name = name
        self.uuid = uuid
        self.size = size
        self.level = level
        self.layout = layout
        self.stripe_size = stripe_size
        self.num_disks = num_disks
        self.disk_map = disk_map
        self.used_dev_size = used_dev_size

    def open(self) -> BinaryIO:
        """Return a file-like object of the RAID volume in this set."""
        if self.level == Level.LINEAR:
            return LinearStream(self)
        if self.level == Level.RAID0:
            return RAID0Stream(self)
        if self.level == Level.RAID1:
            # Don't really care which mirror to read from, so just open the first disk we have.
            # We don't know if we have the first disk or the n-th disk so we select the first
            # available disk using an iterable.
            _, (_, disk) = next(iter(self.disk_map.items()))
            return disk.open()
        if self.level in (Level.RAID4, Level.RAID5, Level.RAID6):
            return RAID456Stream(self)
        if self.level == Level.RAID10:
            return RAID10Stream(self)
        raise NotImplementedError(f"Unsupported RAID level: {self.level}")
