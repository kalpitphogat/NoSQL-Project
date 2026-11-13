"""Cuts the raw input into batches of N log records.

The input files are read as one continuous stream, in the order given, so a batch may span a file
boundary.  A record is one '\n'-terminated line.  Lines are copied byte for byte: nothing is
cleaned, filtered, decoded or converted here -- all parsing happens inside the selected engine.
"""
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, List


@dataclass
class Batch:
    batch_id: int          # 1, 2, 3, ...
    path: Path             # local staging file holding the raw lines of this batch
    records: int           # number of input records in this batch (<= batch size)


def iter_batches(inputs: List[str], batch_size: int, stage_dir: Path) -> Iterator[Batch]:
    if batch_size <= 0:
        raise ValueError("batch size must be a positive number of records")
    stage_dir.mkdir(parents=True, exist_ok=True)
    batch_id, count, out, path = 0, 0, None, None

    def open_next():
        nonlocal batch_id, count, out, path
        batch_id += 1
        count = 0
        path = stage_dir / f"batch_{batch_id:06d}.log"
        out = open(path, "wb")

    for name in inputs:
        with open(name, "rb") as src:
            for line in src:                      # binary mode: splits on b'\n' only
                if out is None:
                    open_next()
                if not line.endswith(b"\n"):      # last line of a file without a newline
                    line += b"\n"
                out.write(line)
                count += 1
                if count == batch_size:
                    out.close()
                    out = None
                    yield Batch(batch_id, path, count)
    if out is not None:                           # final, smaller batch is still a valid batch
        out.close()
        yield Batch(batch_id, path, count)
