"""A file, or a folder as the archive that workers read back as one."""
import os
import shutil
import stat
import tarfile

# A stored directory is a tar whose root entry has fixed metadata: no owner and
# no time. Ops name the root "." (archive.rs) and edits "./" (below). The
# archives people make record an owner and a time, so they stay files.
_ROOT = b"0000755\0" + b"0000000\0" * 2 + b"00000000000\0" * 2
_ROOT_KIND = (b"5".ljust(101, b"\0") + b"ustar  ").ljust(356, b"\0")

def stored_directory(header):
    # The checksum in bytes 148 to 155 follows from the rest.
    return (header[:100].rstrip(b"\0") in (b".", b"./")
            and header[100:148] == _ROOT and header[156:] == _ROOT_KIND)


def check_file(source):
    """Refuse a file that a reader could not tell from a stored directory."""
    if stored_directory(source.read(512)):
        raise ValueError("this archive would be read back as a directory: pass the directory itself")
    source.seek(0)


def snapshot(path, out):
    budget = 16384

    def append(parent, name, relative, depth, archive=None):
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        try:
            before = os.fstat(fd)
            if stat.S_ISREG(before.st_mode):
                with os.fdopen(fd, "rb", closefd=False) as source:
                    if archive is None:
                        check_file(source)
                        shutil.copyfileobj(source, out, 1 << 20)
                    else:
                        info = tarfile.TarInfo(relative)
                        info.size = before.st_size
                        archive.addfile(info, source)
            elif stat.S_ISDIR(before.st_mode) and depth <= 64:
                if archive is None:
                    with tarfile.open(fileobj=out, mode="w", format=tarfile.GNU_FORMAT) as root:
                        directory(fd, relative, depth, root)
                else:
                    directory(fd, relative, depth, archive)
            else:
                raise ValueError("expected a regular file or directory within the depth limit")
            if before.st_ctime_ns != os.fstat(fd).st_ctime_ns:
                raise ValueError("blob changed during upload")
        finally:
            os.close(fd)

    def directory(fd, relative, depth, archive):
        nonlocal budget
        info = tarfile.TarInfo(relative)
        info.mode = 0o755
        info.type = tarfile.DIRTYPE
        archive.addfile(info)
        names = []
        with os.scandir(fd) as entries:
            for entry in entries:
                budget -= 1
                if budget < 0:
                    raise ValueError("too many directory blob entries")
                names.append(entry.name)
        for name in sorted(names, key=os.fsencode):
            append(fd, name, f"{relative}/{name}", depth + 1, archive)

    append(None, path, ".", 1)
