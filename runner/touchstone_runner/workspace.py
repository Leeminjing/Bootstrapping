"""Exchange regular files under the mounted workspace without following links."""

import base64
import os
import stat
from contextlib import contextmanager
from itertools import islice
from pathlib import Path

# JSON base64 expansion and envelope overhead fit inside the 32 MiB RPC limit.
FILE_BUDGET = 20 * 1024 * 1024
_FILE_COUNT_LIMIT = 10_000
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_REGULAR = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


def _parts(path: str) -> list[str]:
    if not isinstance(path, str) or "\\" in path or "\x00" in path:
        raise ValueError("workspace paths must use relative POSIX syntax")
    parts = path.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError(f"invalid workspace path {path!r}")
    return parts


class Workspace:
    def __init__(self, root: Path):
        self.root = root
        self._fd = os.open(root, _DIRECTORY)

    def close(self) -> None:
        os.close(self._fd)

    @contextmanager
    def _directory(self, parts: list[str], create: bool = False):
        directory = os.dup(self._fd)
        try:
            for part in parts:
                if create:
                    try:
                        os.mkdir(part, mode=0o700, dir_fd=directory)
                    except FileExistsError:
                        pass
                child = os.open(part, _DIRECTORY, dir_fd=directory)
                os.close(directory)
                directory = child
            yield directory
        finally:
            os.close(directory)

    def write(self, files: dict[str, str]) -> None:
        if len(files) > _FILE_COUNT_LIMIT:
            raise ValueError("too many workspace files")
        decoded = []
        total = 0
        for name, value in files.items():
            parts = _parts(name)
            if not isinstance(value, str) or len(value) > 4 * ((FILE_BUDGET + 2) // 3):
                raise ValueError("workspace file exceeds the transfer limit")
            data = base64.b64decode(value, validate=True)
            total += len(data)
            if total > FILE_BUDGET:
                raise ValueError("workspace files exceed the transfer limit")
            decoded.append((parts, data))
        for parts, data in decoded:
            with self._directory(parts[:-1], create=True) as directory:
                self._replace(directory, parts[-1], data)

    @staticmethod
    def _replace(directory: int, name: str, contents: bytes) -> None:
        # An exclusive temporary file and an atomic relative replacement avoid
        # following either a file symlink or an exchanged parent path.
        scratch = f".touchstone-{os.getpid()}-{os.urandom(12).hex()}"
        fd = os.open(scratch, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
        try:
            with os.fdopen(fd, "wb") as target:
                target.write(contents)
            os.replace(scratch, name, src_dir_fd=directory, dst_dir_fd=directory)
        finally:
            try:
                os.unlink(scratch, dir_fd=directory)
            except FileNotFoundError:
                pass

    def read(self, paths: list[str]) -> dict[str, str]:
        if len(paths) > _FILE_COUNT_LIMIT:
            raise ValueError("too many workspace files")
        total = 0
        files = {}
        for path in sorted(set(paths)):
            parts = _parts(path)
            with self._directory(parts[:-1]) as directory:
                data = self._read_file(directory, parts[-1], FILE_BUDGET - total)
            total += len(data)
            files[path] = base64.b64encode(data).decode("ascii")
        return files

    def snapshot(self) -> dict[str, str]:
        paths = list(islice(self._paths(self._fd, ""), _FILE_COUNT_LIMIT + 1))
        return self.read(paths)

    def _paths(self, directory: int, prefix: str):
        for entry in os.listdir(directory):
            path = prefix + entry
            info = os.stat(entry, dir_fd=directory, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                child = os.open(entry, _DIRECTORY, dir_fd=directory)
                try:
                    yield from self._paths(child, path + "/")
                finally:
                    os.close(child)
            elif stat.S_ISREG(info.st_mode):
                yield path
            else:
                raise ValueError(f"cannot seal unsupported workspace entry {path!r}")

    @staticmethod
    def _read_file(directory: int, name: str, limit: int) -> bytes:
        fd = os.open(name, _REGULAR, dir_fd=directory)
        with os.fdopen(fd, "rb") as source:
            info = os.fstat(source.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError(f"workspace entry {name!r} is not a regular file")
            if info.st_size > limit:
                raise ValueError("workspace files exceed the transfer limit")
            data = source.read(limit + 1)
            if len(data) > limit:
                raise ValueError("workspace files exceed the transfer limit")
            return data
