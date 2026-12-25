# Reference:
# - https://github.com/illumos/illumos-gate/blob/e9ca1bbb26cad8329c3ee8858b7c5482600f15e8/usr/src/uts/common/sys/dklabel.h
# - https://github.com/illumos/illumos-gate/blob/e9ca1bbb26cad8329c3ee8858b7c5482600f15e8/usr/src/uts/common/sys/vtoc.h
from __future__ import annotations

from dissect.cstruct import cstruct

vtoc_def = """
#define DKL_MAGIC           0xDABE              /* magic number */
#define VTOC_SANE           0x600DDEEE          /* Indicates a sane VTOC */

#define LEN_DKL_ASCII       128                 /* length of dkl_asciilabel */
#define LEN_DKL_VVOL        8                   /* length of v_volume */
#define DK_LABEL_SIZE       512                 /* size of disk label */

/*
 * Partition identification tags
 */
#define V_UNASSIGNED        0x00                /* unassigned partition */
#define V_BOOT              0x01                /* Boot partition */
#define V_ROOT              0x02                /* Root filesystem */
#define V_SWAP              0x03                /* Swap filesystem */
#define V_USR               0x04                /* Usr filesystem */
#define V_BACKUP            0x05                /* full disk */
#define V_STAND             0x06                /* Stand partition */
#define V_VAR               0x07                /* Var partition */
#define V_HOME              0x08                /* Home partition */
#define V_ALTSCTR           0x09                /* Alternate sector partition */
#define V_CACHE             0x0a                /* CacheFS partition (obsolete) */
#define V_RESERVED          0x0b                /* SMI reserved data */
#define V_SYSTEM            0x0c                /* EFI/GPT system partition */
#define V_VXVM_PUB          0x0e                /* VxVM public region */
#define V_VXVM_PRIV         0x0f                /* VxVM private region */
#define V_BIOS_BOOT         0x18                /* GRUB2 BIOS Boot partition */

/*
 * x86: _SUNOS_VTOC_16, in the second sector of the Solaris partition
 */
struct dkl_partition {
    uint16  p_tag;                              /* ID tag of partition */
    uint16  p_flag;                             /* permission flags */
    uint32  p_start;                            /* start sector no of partition */
    uint32  p_size;                             /* # of blocks in partition */
};

struct dk_vtoc_16 {
    uint32  v_bootinfo[3];                      /* info for mboot (unsupported) */
    uint32  v_sanity;                           /* to verify vtoc sanity */
    uint32  v_version;                          /* layout version */
    char    v_volume[LEN_DKL_VVOL];             /* volume name */
    uint16  v_sectorsz;                         /* sector size in bytes */
    uint16  v_nparts;                           /* number of partitions */
    uint32  v_reserved[10];                     /* free space */
    struct dkl_partition v_part[16];            /* partition headers */
    uint32  timestamp[16];                      /* partition timestamp (unsupported) */
    char    v_asciilabel[LEN_DKL_ASCII];        /* for compatibility */
};

struct dk_label_16 {
    struct dk_vtoc_16 dkl_vtoc;                 /* vtoc inclusions from AT&T SVr4 */
    uint32  dkl_pcyl;                           /* # of physical cylinders */
    uint32  dkl_ncyl;                           /* # of data cylinders */
    uint16  dkl_acyl;                           /* # of alternate cylinders */
    uint16  dkl_bcyl;                           /* cyl offset (for fixed head area) */
    uint32  dkl_nhead;                          /* # of heads */
    uint32  dkl_nsect;                          /* # of data sectors per track */
    uint16  dkl_intrlv;                         /* interleave factor */
    uint16  dkl_skew;                           /* skew factor */
    uint16  dkl_apc;                            /* alternates per cyl (SCSI only) */
    uint16  dkl_rpm;                            /* revolutions per minute */
    uint16  dkl_write_reinstruct;               /* # sectors to skip, writes */
    uint16  dkl_read_reinstruct;                /* # sectors to skip, reads */
    uint16  dkl_extra[4];                       /* for compatible expansion */
    char    dkl_pad[DK_LABEL_SIZE - 500];       /* unused part of 512 bytes */
    uint16  dkl_magic;                          /* identifies this label format */
    uint16  dkl_cksum;                          /* xor checksum of sector */
};

/*
 * SPARC: _SUNOS_VTOC_8, in the first sector of the disk
 */
struct dk_map2 {
    uint16  p_tag;                              /* ID tag of partition */
    uint16  p_flag;                             /* permission flag */
};

struct dk_map32 {
    uint32  dkl_cylno;                          /* starting cylinder */
    uint32  dkl_nblk;                           /* number of blocks; if == 0, partition is undefined */
};

struct dk_vtoc_8 {
    uint32  v_version;                          /* layout version */
    char    v_volume[LEN_DKL_VVOL];             /* volume name */
    uint16  v_nparts;                           /* number of partitions */
    struct dk_map2 v_part[8];                   /* partition hdrs, sec 2 */
    uint16  v_pad;                              /* due to alignment of v_bootinfo */
    uint32  v_bootinfo[3];                      /* info needed by mboot */
    uint32  v_sanity;                           /* to verify vtoc sanity */
    uint32  v_reserved[10];                     /* free space */
    uint32  v_timestamp[8];                     /* partition timestamp */
};

struct dk_label_8 {
    char    dkl_asciilabel[LEN_DKL_ASCII];      /* for compatibility */
    struct dk_vtoc_8 dkl_vtoc;                  /* vtoc inclusions from AT&T SVr4 */
    uint16  dkl_write_reinstruct;               /* # sectors to skip, writes */
    uint16  dkl_read_reinstruct;                /* # sectors to skip, reads */
    char    dkl_pad[DK_LABEL_SIZE - 360];       /* unused part of 512 bytes */
    uint16  dkl_rpm;                            /* rotations per minute */
    uint16  dkl_pcyl;                           /* # physical cylinders */
    uint16  dkl_apc;                            /* alternates per cylinder */
    uint16  dkl_obs1;                           /* obsolete */
    uint16  dkl_obs2;                           /* obsolete */
    uint16  dkl_intrlv;                         /* interleave factor */
    uint16  dkl_ncyl;                           /* # of data cylinders */
    uint16  dkl_acyl;                           /* # of alternate cylinders */
    uint16  dkl_nhead;                          /* # of heads in this partition */
    uint16  dkl_nsect;                          /* # of sectors per track */
    uint16  dkl_obs3;                           /* obsolete */
    uint16  dkl_obs4;                           /* obsolete */
    struct dk_map32 dkl_map[8];                 /* logical partition headers */
    uint16  dkl_magic;                          /* identifies this label format */
    uint16  dkl_cksum;                          /* xor checksum of sector */
};
"""

c_vtoc = cstruct().load(vtoc_def)
c_vtoc_be = cstruct(endian=">").load(vtoc_def)

TAG_NAMES = {
    c_vtoc.V_UNASSIGNED: "unassigned",
    c_vtoc.V_BOOT: "boot",
    c_vtoc.V_ROOT: "root",
    c_vtoc.V_SWAP: "swap",
    c_vtoc.V_USR: "usr",
    c_vtoc.V_BACKUP: "backup",
    c_vtoc.V_STAND: "stand",
    c_vtoc.V_VAR: "var",
    c_vtoc.V_HOME: "home",
    c_vtoc.V_ALTSCTR: "alternates",
    c_vtoc.V_CACHE: "cache",
    c_vtoc.V_RESERVED: "reserved",
    c_vtoc.V_SYSTEM: "system",
    c_vtoc.V_VXVM_PUB: "VxVM public",
    c_vtoc.V_VXVM_PRIV: "VxVM private",
    c_vtoc.V_BIOS_BOOT: "BIOS_boot",
}
