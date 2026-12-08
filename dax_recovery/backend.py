"""Low-level mmap/msync/locking backend and real-DAX detection.

The engine talks to the file only through :class:`MmapFile`, which uses a real
``MAP_SHARED`` mmap and the ``msync(2)`` syscall via libc.  On a DAX-mounted
filesystem (ext4/xfs with ``dax`` over PMEM/virtio-pmem) these are the exact
DAX page-fault and cache-flush paths the acceptance targets.  On an ordinary
ext4/tmpfs file the same mmap/msync protocol runs, with writeback providing
the persistence boundary; fault injection uses real ``SIGKILL`` of worker
processes so crash ordering is exercised end to end.
"""

from __future__ import annotations

import ctypes
import fcntl
import os
from contextlib import contextmanager
from dataclasses import dataclass

from .format import PAGE_SIZE, align_up

MS_SYNC = 2
MS_ASYNC = 1

_libc = ctypes.CDLL(None, use_errno=True)
_libc.msync.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
_libc.msync.restype = ctypes.c_int


class MmapError(OSError):
    pass


def _msync(addr: int, length: int, flags: int = MS_SYNC) -> None:
    result = _libc.msync(ctypes.c_void_p(addr), ctypes.c_size_t(length), flags)
    if result != 0:
        err = ctypes.get_errno()
        raise MmapError(err, os.strerror(err))


@dataclass(frozen=True)
class DaxInfo:
    path: str
    is_dax: bool
    mountpoint: str | None
    fstype: str | None
    mount_options: str | None
    sysfs_dax_flag: int | None
    reason: str

    def as_dict(self) -> dict:
        return {
            "path": self.path,
            "is_dax": self.is_dax,
            "mountpoint": self.mountpoint,
            "fstype": self.fstype,
            "mount_options": self.mount_options,
            "sysfs_dax_flag": self.sysfs_dax_flag,
            "reason": self.reason,
        }


def _parse_mountinfo(path: str) -> tuple[str, str, str, str] | None:
    """Return ``(mountpoint, fstype, super_options, dev_major:minor)`` for path."""

    try:
        real = os.path.realpath(path)
        best = None
        with open("/proc/self/mountinfo", "r", encoding="utf-8") as handle:
            for line in handle:
                parts = line.split()
                if len(parts) < 7:
                    continue
                dev = parts[2]
                mountpoint = parts[4]
                # mountinfo: ... mountpoint options optional-fields - fstype source superopts
                separator = parts.index("-") if "-" in parts else None
                if separator is None or separator + 3 >= len(parts):
                    continue
                fstype = parts[separator + 1]
                super_opts = parts[-1]
                mp_real = os.path.realpath(mountpoint)
                if real == mp_real or real.startswith(mp_real.rstrip("/") + "/"):
                    if best is None or len(mountpoint) > len(best[0]):
                        best = (mountpoint, fstype, super_opts, dev)
        return best
    except OSError:
        return None


def detect_dax(path: str) -> DaxInfo:
    """Detect whether ``path`` lives on a DAX-capable mounted filesystem."""

    info = _parse_mountinfo(path)
    if info is None:
        return DaxInfo(path, False, None, None, None, None, "mountinfo unavailable")
    mountpoint, fstype, super_opts, dev = info
    options = super_opts.split(",")
    mount_has_dax = "dax" in options

    sysfs_flag: int | None = None
    try:
        major, minor = dev.split(":")
        candidates = [
            f"/sys/dev/block/{major}:{minor}/queue/dax",
            f"/sys/class/block/{os.path.basename(mountpoint)}/queue/dax",
        ]
        for candidate in candidates:
            if os.path.exists(candidate):
                with open(candidate, "r", encoding="ascii") as handle:
                    sysfs_flag = int(handle.read().strip() or "0")
                break
    except (OSError, ValueError):
        sysfs_flag = None

    is_dax = bool(mount_has_dax or sysfs_flag == 1)
    if is_dax:
        reason = "path is on a DAX-mounted filesystem; mmap/msync use the real DAX path"
    elif fstype in ("ext4", "xfs"):
        reason = f"{fstype} mounted without the dax option; using mmap/msync on a regular file"
    else:
        reason = f"filesystem {fstype} is not a DAX mount; using mmap/msync file backend"
    return DaxInfo(path, is_dax, mountpoint, fstype, super_opts, sysfs_flag, reason)


class MmapFile:
    """A page-aligned shared mmap of a file with precise ``msync`` ranges."""

    def __init__(self, path: str, *, create: bool = False, size: int | None = None):
        self.path = path
        flags = os.O_RDWR | (os.O_CREAT if create else 0)
        self.fd = os.open(path, flags, 0o644)
        try:
            if size is not None:
                os.ftruncate(self.fd, size)
            self.size = os.fstat(self.fd).st_size
            if self.size % PAGE_SIZE != 0:
                # Our format always uses page-aligned sizes; pad defensively.
                os.ftruncate(self.fd, align_up(self.size, PAGE_SIZE))
                self.size = os.fstat(self.fd).st_size
            import mmap as _mmap

            self._mm = _mmap.mmap(self.fd, 0, access=_mmap.ACCESS_WRITE)
            self._cbuf = (ctypes.c_char * self.size).from_buffer(self._mm)
            self.addr = ctypes.addressof(self._cbuf)
        except BaseException:
            os.close(self.fd)
            raise

    def read(self, offset: int, length: int) -> bytes:
        return bytes(self._mm[offset : offset + length])

    def write(self, offset: int, data: bytes | bytearray) -> None:
        self._mm[offset : offset + len(data)] = data

    def read_slot(self, slot: int, arena_off: int) -> bytes:
        off = arena_off + slot * PAGE_SIZE
        return bytes(self._mm[off : off + PAGE_SIZE])

    def write_slot(self, slot: int, arena_off: int, data: bytes | bytearray) -> None:
        if len(data) != PAGE_SIZE:
            raise ValueError(f"slot data must be {PAGE_SIZE} bytes, got {len(data)}")
        off = arena_off + slot * PAGE_SIZE
        self._mm[off : off + PAGE_SIZE] = data

    def msync(self, offset: int, length: int, flags: int = MS_SYNC) -> None:
        """Flush ``[offset, offset+length)``; internally page-aligns the range."""

        if length <= 0:
            return
        start = self.addr + offset
        aligned_start = start & ~(PAGE_SIZE - 1)
        end = start + length
        aligned_end = (end + PAGE_SIZE - 1) & ~(PAGE_SIZE - 1)
        _msync(aligned_start, aligned_end - aligned_start, flags)

    def msync_page(self, offset: int, flags: int = MS_SYNC) -> None:
        """Flush the single page containing ``offset`` (offset need not align)."""

        page_off = offset & ~(PAGE_SIZE - 1)
        self.msync(page_off, PAGE_SIZE, flags)

    def fsync(self) -> None:
        os.fsync(self.fd)

    def close(self) -> None:
        try:
            del self._cbuf
        except AttributeError:
            pass
        try:
            self._mm.close()
        except BufferError:
            pass
        os.close(self.fd)

    def __enter__(self) -> "MmapFile":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


@contextmanager
def file_lock(path: str):
    """Cross-process exclusive lock via ``flock(2)`` on a side fd.

    The kernel releases the lock automatically when the process dies (including
    ``SIGKILL``), which is essential for crash injection.
    """

    lock_fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        yield lock_fd
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)
