from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING, BinaryIO

from dissect.util import ts

from dissect.volume.exceptions import LVM2Error
from dissect.volume.lvm.metadata import VolumeGroup
from dissect.volume.lvm.physical import LVM2Device, _volume_group

if TYPE_CHECKING:
    from datetime import datetime

log = logging.getLogger(__name__)
log.setLevel(os.getenv("DISSECT_LOG_LVM", "CRITICAL"))


class LVM2:
    """Logical Volume Manager."""

    def __init__(self, fh: list[BinaryIO | LVM2Device] | BinaryIO | LVM2Device):
        self.fh = [fh] if not isinstance(fh, list) else fh
        if not self.fh:
            raise ValueError("At least one file-like object is required")

        devices = [LVM2Device(fh) if not isinstance(fh, LVM2Device) else fh for fh in self.fh]
        self.devices = {device.id: device for device in devices}

        copies = [device.metadata_copy for device in devices if device.metadata_copy is not None]
        if not copies:
            raise LVM2Error("No volume group metadata found on any of the physical volumes")

        # Use the newest metadata of the volume group of the first device that has metadata, like LVM2 does
        vg_id = _volume_group(copies[0].metadata)["id"]
        copy = max(
            (copy for copy in copies if _volume_group(copy.metadata)["id"] == vg_id),
            key=lambda copy: (copy.checksum_ok, copy.seqno),
        )
        if copy.ignored:
            log.warning("Using metadata from a metadata area that LVM2 ignores, it may be outdated")
        if not copy.checksum_ok:
            log.warning("Using metadata with an invalid checksum")

        self.metadata = copy.metadata
        self.contents: str = self.metadata["contents"]
        self.version: int = self.metadata["version"]
        self.description: str | None = self.metadata.get("description")
        self.creation_host: str | None = self.metadata.get("creation_host")
        self.creation_time: datetime | None = None
        if creation_time := self.metadata.get("creation_time"):
            self.creation_time: datetime | None = ts.from_unix(creation_time)

        vg = [VolumeGroup.from_dict(value, name=key) for key, value in self.metadata.items() if isinstance(value, dict)]
        if len(vg) != 1:
            raise LVM2Error(f"Found multiple volume groups, expected only one: {vg}")
        self.volume_group = vg[0]
        self.volume_group.attach(self.devices)

    def __repr__(self) -> str:
        return f"<LVM2 vg={self.vg}>"

    @property
    def vg(self) -> VolumeGroup:
        return self.volume_group
