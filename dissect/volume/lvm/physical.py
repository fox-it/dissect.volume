from __future__ import annotations

import ast
import logging
import os
import re
import zlib
from bisect import bisect_right
from functools import cached_property
from typing import TYPE_CHECKING, Any, BinaryIO, NamedTuple

from dissect.util.stream import RunlistStream

from dissect.volume.exceptions import LVM2Error
from dissect.volume.lvm.c_lvm2 import (
    FMTT_MAGIC,
    INITIAL_CRC,
    LABEL_SCAN_SECTORS,
    MDA_HEADER_SIZE,
    SECTOR_SIZE,
    c_lvm,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

log = logging.getLogger(__name__)
log.setLevel(os.getenv("DISSECT_LOG_LVM", "CRITICAL"))


class MetadataCopy(NamedTuple):
    """A copy of the volume group metadata read from one metadata area."""

    metadata: dict
    seqno: int
    checksum_ok: bool
    ignored: bool


class LVM2Device:
    def __init__(self, fh: BinaryIO):
        self.fh = fh

        for i in range(LABEL_SCAN_SECTORS):
            fh.seek(i * SECTOR_SIZE)
            lbl = c_lvm.label_header(fh)
            if lbl.id == b"LABELONE":
                self.label = lbl
                self.label_offset = i * SECTOR_SIZE
                break
        else:
            raise LVM2Error("Can't find physical volume label header")

        fh.seek(self.label_offset + self.label.offset)

        self.header = c_lvm.pv_header(fh)
        self.id = self.header.pv_uuid.decode()
        self.size = self.header.device_size

        self._data_area_descriptors = _read_descriptors(fh, c_lvm.disk_locn)

        if len(self._data_area_descriptors) != 1:
            # According to the LVM2 code, there should only be 1 data area descriptor for each Physical Volume
            raise RuntimeError(f"There should be 1 data area descriptor, found {len(self._data_area_descriptors)}")

        self._metadata_area_descriptors = _read_descriptors(fh, c_lvm.disk_locn)

        self._metadata_areas = []
        for desc in self._metadata_area_descriptors:
            self.fh.seek(desc.offset)
            header = c_lvm.mda_header(self.fh)
            raw_location_descriptors = _read_descriptors(self.fh, c_lvm.raw_locn)
            self._metadata_areas.append((header, raw_location_descriptors))

        self._data_area_offsets = []

        offset = 0
        for area in self._data_area_descriptors:
            if offset != 0:
                self._data_area_offsets.append(offset)
            offset += area.size

    def __repr__(self) -> str:
        return f"<LVMDevice id={self.id}, size={self.size:#x}>"

    @property
    def metadata(self) -> dict | None:
        """The volume group metadata stored on this device, or ``None`` if it holds none.

        This is ``None`` for a device without metadata areas and for an orphan physical volume.
        """
        return self.metadata_copy.metadata if self.metadata_copy else None

    @cached_property
    def metadata_copy(self) -> MetadataCopy | None:
        """The best copy of the volume group metadata in the metadata areas of this device.

        Like LVM2, only the committed location (the first ``raw_locn``) of every metadata area is used, and
        of all areas the copy with the highest sequence number wins. Copies with a valid checksum are preferred,
        and areas that LVM2 flags as ignored are only used when no other area holds metadata, since LVM2 stops
        updating them.
        """
        copies = []
        for desc, (mda_header, raw_locns) in zip(self._metadata_area_descriptors, self._metadata_areas, strict=True):
            if mda_header.magic != FMTT_MAGIC or not raw_locns:
                # Damaged area or no metadata (e.g. an orphan physical volume)
                continue

            raw_locn = raw_locns[0]
            if not raw_locn.offset and not raw_locn.size:
                continue

            text = self._read_metadata_text(desc.offset, mda_header.size, raw_locn)
            try:
                metadata = parse_metadata(text.rstrip(b"\x00").decode())
                seqno = _volume_group(metadata)["seqno"]
            except Exception as e:
                log.warning("Unable to parse metadata area at %#x of %s", desc.offset, self)
                log.debug("", exc_info=e)
                continue

            copies.append(
                MetadataCopy(
                    metadata,
                    seqno,
                    calc_crc(text) == raw_locn.checksum,
                    bool(raw_locn.flags & c_lvm.RAW_LOCN_IGNORED),
                )
            )

        if not copies:
            return None

        return max(copies, key=lambda copy: (not copy.ignored, copy.checksum_ok, copy.seqno))

    def _read_metadata_text(self, area_offset: int, area_size: int, raw_locn: c_lvm.raw_locn) -> bytes:
        """Read the metadata text of a ``raw_locn``, which may wrap around the end of the circular buffer."""
        size = raw_locn.size
        if raw_locn.offset + size > area_size:
            # The text continues directly after the mda_header at the start of the area
            wrap = raw_locn.offset + size - area_size
            size -= wrap
        else:
            wrap = 0

        self.fh.seek(area_offset + raw_locn.offset)
        text = self.fh.read(size)
        if wrap:
            self.fh.seek(area_offset + MDA_HEADER_SIZE)
            text += self.fh.read(wrap)
        return text

    def read_sectors(self, sector: int, count: int) -> bytes:
        r = []
        area_idx = bisect_right(self._data_area_offsets, sector * SECTOR_SIZE)

        while count > 0:
            area = self._data_area_descriptors[area_idx]

            area_size = area.size or self.size
            area_remaining_sectors = (area_size // SECTOR_SIZE) - (sector - area.offset // SECTOR_SIZE)
            read_sectors = min(area_remaining_sectors, count)

            self.fh.seek(area.offset + sector * SECTOR_SIZE)
            r.append(self.fh.read(read_sectors * SECTOR_SIZE))
            sector += read_sectors
            count -= read_sectors

            area_idx += 1

        return b"".join(r)

    def open(self) -> BinaryIO:
        # Only accounts for one data area descriptor
        # When multiple descriptors get allowed in the future, this code should be adjusted to reflect that
        area = self._data_area_descriptors[0]
        runlist = [(area.offset // SECTOR_SIZE, self.size // SECTOR_SIZE)]
        return RunlistStream(self.fh, runlist, self.size, SECTOR_SIZE)


def _read_descriptors(
    fh: BinaryIO, ctype: type[c_lvm.disk_locn | c_lvm.raw_locn]
) -> list[c_lvm.disk_locn | c_lvm.raw_locn]:
    # Read an unspecified number of descriptors from the file handle, stopping on all zeros
    return ctype[None](fh)


def calc_crc(buf: bytes, initial: int = INITIAL_CRC) -> int:
    """Calculate the checksum LVM2 uses for its on-disk structures.

    This is a CRC-32 with a custom initial value and without the final inversion.
    """
    return ~zlib.crc32(buf, ~initial & 0xFFFFFFFF) & 0xFFFFFFFF


def _volume_group(metadata: dict) -> dict:
    """Return the volume group section of parsed metadata."""
    return next(value for value in metadata.values() if isinstance(value, dict))


def parse_metadata(string: str) -> dict:
    root = {}
    current = root
    parents = {}

    s = re.sub(r"(#[^\"]+?)$", "", string, flags=re.MULTILINE)

    it = iter(s.split("\n"))
    for line in it:
        line = line.strip()
        if not line or line[0] == "#":
            continue

        if line[-1] == "{":
            name = line[:-1].strip()

            child = {}
            parent = current
            parents[id(child)] = parent
            parent[name] = child
            current = child
            continue

        if line[-1] == "}":
            current = parents[id(current)]
            continue

        k, v = _parse_key_value(line, it)
        current[k] = v

    root["_raw"] = string
    return root


def _parse_key_value(s: str, it: Iterator[str]) -> tuple[str, Any]:
    key, value = s.strip().split("=", 1)
    key = key.strip()
    value = value.strip()

    if value[0] == "[" and value[-1] != "]":
        lines = [value]
        for line in it:
            lines.append(line)
            if line[-1] == "]":
                break
        value = "".join(lines)

    value = ast.literal_eval(value)

    return key, value
