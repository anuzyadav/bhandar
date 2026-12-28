# Bhandar भण्डार

[![tests](https://github.com/anuzyadav/bhandar/actions/workflows/tests.yml/badge.svg)](https://github.com/anuzyadav/bhandar/actions/workflows/tests.yml)

A small database that does not lose what it promised to keep, even if the power goes out in the middle of a write.

It is one Python file with no dependencies. It needs Python 3.9 or newer.

```python
from bhandar import Store

with Store("shop.db") as shop:
    shop["tea"] = b"250"
    with shop.batch() as b:        # all of it is saved, or none of it
        b["tea"] = b"249"
        b["sold/1"] = b"tea"
    for key, value in shop.scan("sold/"):
        print(key, value)
```

## How it works

- Every change is added to the end of one file, in a frame with two CRC-32 checks, and pushed to the disk before `write` returns.
- When the file is opened, the frames are read from the start to rebuild an index in memory. A half-written frame at the very end is what a crash leaves, so it is cut off.
- Damage anywhere else is reported and never repaired in silence.
- `compact` writes a fresh file next to the old one and swaps them in one step.

## How it is tested

- A file is cut at **every single byte**, and each time all finished batches must still be there.
- Bits are flipped in every byte, and older data must never vanish without an error.
- A program that writes without a pause is killed with `SIGKILL`, and everything it was told is saved must be there.
- 4,000 random steps, with reopening and compacting in between, must agree with a Python dictionary.

## Limits

All keys live in memory, one program can use a file at a time, and there are no queries beyond a key prefix. On macOS, `fsync` does not force the drive to empty its own cache. For real work, use SQLite. This project shows how such a promise is kept.

```
python bhandar.py shop.db set tea 250
python bhandar.py shop.db list
python -m unittest
```

Developed by [Anuz Yadav](https://www.instagram.com/anuzz_yadu/). MIT licence.
