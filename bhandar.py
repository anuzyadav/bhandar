"""Bhandar: a small database that does not lose what it promised to keep.

    from bhandar import Store

    with Store("shop.db") as shop:
        shop["tea"] = b"250"
        with shop.batch() as b:      # all of it is saved, or none of it
            b["tea"] = b"249"
            b["sold/1"] = b"tea"
        for key, value in shop.scan("sold/"):
            print(key, value)

Every change is added to the end of one file. A frame looks like this:

    length  4 bytes   how long the changes are
    check   4 bytes   CRC-32 of the length
    check   4 bytes   CRC-32 of the changes
    changes           one or more of: kind, key length, value length, key, value

Developed by Anuz Yadav, https://www.instagram.com/anuzz_yadu
"""

from __future__ import annotations

import argparse
import os
import struct
import sys
import threading
import time
import zlib
from bisect import bisect_left, insort
from collections.abc import Iterator, MutableMapping
from pathlib import Path

try:
    import fcntl
except ImportError:  # Windows
    fcntl = None

MAGIC = b"BHANDAR1"
FRAME = struct.Struct("<III")
CHANGE = struct.Struct("<BII")
PUT, DELETE = 1, 2
BIGGEST = 1 << 30


class CorruptError(Exception):
    """The file is damaged in a way that a crash cannot explain."""


def sync_folder(path: Path) -> None:
    """A renamed file is only safe once its folder is on the disk too."""
    if os.name == "posix":
        folder = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(folder)
        finally:
            os.close(folder)


def pack(changes: dict[str, bytes | None]) -> bytes:
    body = b"".join(
        CHANGE.pack(DELETE if value is None else PUT, len(name), len(value or b"")) + name + (value or b"")
        for name, value in ((key.encode(), value) for key, value in changes.items()))
    if len(body) > BIGGEST:
        raise ValueError("Too much for one batch.")
    size = struct.pack("<I", len(body))
    return FRAME.pack(len(body), zlib.crc32(size), zlib.crc32(body)) + body


def unpack(body: bytes, start: int) -> Iterator[tuple[str, tuple[int, int] | None]]:
    """The changes in a frame. A value is given as its place in the file, not as its bytes."""
    at = 0
    while at < len(body):
        kind, key_size, value_size = CHANGE.unpack_from(body, at)
        at += CHANGE.size
        key = body[at:at + key_size].decode()
        at += key_size
        yield key, (start + at, value_size) if kind == PUT else None
        at += value_size


class Store(MutableMapping):
    """Keys are text, values are bytes. Safe to use from several threads."""

    def __init__(self, path: str | os.PathLike[str], *, sync: bool = True):
        self.path, self.sync = Path(path), sync
        self._guard = threading.RLock()
        self._places: dict[str, tuple[int, int]] = {}
        self._keys: list[str] = []
        self._broken = False
        self._lock = open(self.path.with_name(self.path.name + ".lock"), "w")
        try:
            if fcntl:
                try:
                    fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise RuntimeError(f"{self.path} is open in another program.") from None
            self._file = open(self.path, "a+b")
            try:
                self._recover()
            except BaseException:
                self._file.close()
                raise
        except BaseException:
            self._lock.close()
            raise

    def _recover(self) -> None:
        """Rebuilds the index. A half-written frame at the very end is what a crash leaves, so it is cut off."""
        size = self._file.seek(0, os.SEEK_END)
        self._file.seek(0)
        head = self._file.read(len(MAGIC))
        if head != MAGIC:
            if not MAGIC.startswith(head):
                raise CorruptError(f"{self.path} is not a Bhandar file.")
            self._file.truncate(0)
            self._file.write(MAGIC)
            self._flush()
            sync_folder(self.path)
            self._end = len(MAGIC)
            return
        at = len(MAGIC)
        while at < size:
            header = self._file.read(FRAME.size)
            torn = len(header) < FRAME.size
            if not torn:
                length, size_check, body_check = FRAME.unpack(header)
                if zlib.crc32(header[:4]) != size_check:
                    torn = not any(header) and self._only_zeros()
                    if not torn:
                        raise CorruptError(f"Damaged frame at byte {at}.")
                else:
                    body = self._file.read(length)
                    after = at + FRAME.size + length
                    if len(body) < length or (zlib.crc32(body) != body_check and after == size):
                        torn = True
                    elif zlib.crc32(body) != body_check:
                        raise CorruptError(f"Damaged frame at byte {at}.")
                    else:
                        self._apply(body, at + FRAME.size)
                        at = after
            if torn:
                self._file.truncate(at)
                self._flush()
                break
        self._end = at

    def _only_zeros(self) -> bool:
        while piece := self._file.read(1 << 16):
            if any(piece):
                return False
        return True

    def _apply(self, body: bytes, start: int) -> None:
        for key, place in unpack(body, start):
            if place is None:
                if self._places.pop(key, None) is not None:
                    del self._keys[bisect_left(self._keys, key)]
            else:
                if key not in self._places:
                    insort(self._keys, key)
                self._places[key] = place

    def _flush(self) -> None:
        self._file.flush()
        if self.sync:
            os.fsync(self._file.fileno())

    def write(self, changes: dict[str, bytes | None]) -> None:
        """Saves all the changes or none. None as a value deletes the key."""
        for key, value in changes.items():
            if not isinstance(key, str) or not (value is None or isinstance(value, bytes)):
                raise TypeError("Keys are text and values are bytes.")
        if not changes:
            return
        frame = pack(changes)
        with self._guard:
            self._ready()
            try:
                self._file.seek(0, os.SEEK_END)
                self._file.write(frame)
                self._flush()
            except BaseException:
                # The disk may hold part of the frame. Refuse more work, because opening again will repair it.
                self._broken = True
                raise
            self._apply(frame[FRAME.size:], self._end + FRAME.size)
            self._end += len(frame)

    def _ready(self) -> None:
        if self._file.closed or self._broken:
            raise RuntimeError("The store is closed." if self._file.closed else "A write failed. Open the store again.")

    def __getitem__(self, key: str) -> bytes:
        with self._guard:
            self._ready()
            start, size = self._places[key]
            self._file.seek(start)
            return self._file.read(size)

    def __setitem__(self, key: str, value: bytes) -> None:
        self.write({key: value})

    def __delitem__(self, key: str) -> None:
        with self._guard:
            if key not in self._places:
                raise KeyError(key)
            self.write({key: None})

    def __contains__(self, key: object) -> bool:
        return key in self._places

    def __len__(self) -> int:
        return len(self._places)

    def __iter__(self) -> Iterator[str]:
        with self._guard:
            return iter(list(self._keys))

    def scan(self, prefix: str = "") -> Iterator[tuple[str, bytes]]:
        """Keys that start with a prefix, in order, found by binary search."""
        with self._guard:
            first = last = bisect_left(self._keys, prefix)
            while last < len(self._keys) and self._keys[last].startswith(prefix):
                last += 1
            found = [(key, self[key]) for key in self._keys[first:last]]
        return iter(found)

    def batch(self) -> Batch:
        return Batch(self)

    def compact(self) -> int:
        """Writes a fresh file without old values and swaps it in. Returns the bytes saved."""
        with self._guard:
            self._ready()
            before, fresh = self._end, self.path.with_name(self.path.name + ".new")
            with open(fresh, "wb") as out:
                out.write(MAGIC)
                for key in self._keys:
                    out.write(pack({key: self[key]}))
                out.flush()
                os.fsync(out.fileno())
            self._file.close()
            os.replace(fresh, self.path)
            sync_folder(self.path)
            self._file = open(self.path, "a+b")
            self._places, self._keys = {}, []
            self._recover()
            return before - self._end

    def close(self) -> None:
        with self._guard:
            self._file.close()
            self._lock.close()

    def __enter__(self) -> Store:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class Batch:
    """Collects changes and saves them together. An error inside the "with" saves nothing."""

    def __init__(self, store: Store):
        self._store, self._changes = store, {}

    def __setitem__(self, key: str, value: bytes) -> None:
        self._changes[key] = value

    def __delitem__(self, key: str) -> None:
        self._changes[key] = None

    def __enter__(self) -> Batch:
        return self

    def __exit__(self, problem: type[BaseException] | None, *_: object) -> None:
        if problem is None:
            self._store.write(self._changes)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="bhandar", description="A small crash-safe database.")
    parser.add_argument("file")
    parser.add_argument("action", choices=["get", "set", "delete", "list", "compact", "speed"])
    parser.add_argument("words", nargs="*", help="a key, and a value for set")
    args = parser.parse_args(argv)
    wanted = {"get": 1, "set": 2, "delete": 1, "compact": 0, "speed": 0}.get(args.action)
    if wanted is not None and len(args.words) != wanted:
        parser.error(f"{args.action} needs {wanted} more word{'' if wanted == 1 else 's'}")
    try:
        with Store(args.file, sync=args.action != "speed") as store:
            if args.action == "get":
                sys.stdout.buffer.write(store[args.words[0]] + b"\n")
            elif args.action == "set":
                store[args.words[0]] = args.words[1].encode()
            elif args.action == "delete":
                del store[args.words[0]]
            elif args.action == "list":
                for key, value in store.scan(args.words[0] if args.words else ""):
                    print(key, value.decode(errors="replace"), sep="\t")
            elif args.action == "compact":
                print(f"Saved {store.compact()} bytes.")
            else:
                count = 50_000
                start = time.perf_counter()
                for n in range(count):
                    store[f"speed/{n % 5000}"] = b"x" * 100
                middle = time.perf_counter()
                for n in range(count):
                    store[f"speed/{n % 5000}"]
                end = time.perf_counter()
                print(f"{count / (middle - start):,.0f} writes and {count / (end - middle):,.0f} reads a second, without waiting for the disk.")
    except KeyError as error:
        print(f"bhandar: no key called {error}", file=sys.stderr)
        return 1
    except (CorruptError, RuntimeError, OSError) as error:
        print(f"bhandar: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
