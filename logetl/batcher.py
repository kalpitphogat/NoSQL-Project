"""Cuts the raw input into batches of N log records.

A record is one line ending in LF (b'\\n').  The last line of a source file may have no LF; it is
still one record, and it never continues into the next file: the end of a file always ends a
record.  A batch is staged as one piece per source file, and every piece holds the exact bytes of
its source range, so nothing is appended, cleaned, decoded or converted here.  All parsing happens
inside the selected engine.
"""
import hashlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator, List


@dataclass
class Piece:
    path: Path             # staged file with the exact bytes of source lines first_line..last_line
    source: str            # source file name
    first_line: int        # 1-based line numbers inside the source file
    last_line: int
    records: int
    nbytes: int
    unterminated: bool     # the last line of this piece has no LF (end of the source file)


@dataclass
class Batch:
    batch_id: int          # 1, 2, 3, ...
    records: int           # number of input records in this batch (<= batch size)
    pieces: List[Piece] = field(default_factory=list)

    @property
    def paths(self):
        return [p.path for p in self.pieces]


def file_manifest(inputs: List[str]):
    """Ordered list of (name, size, sha256, line records) of the input files."""
    out = []
    for name in inputs:
        h, size, lines, last = hashlib.sha256(), 0, 0, b""
        with open(name, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
                size += len(chunk)
                lines += chunk.count(b"\n")
                last = chunk[-1:]
        if size and last != b"\n":
            lines += 1
        out.append({"name": Path(name).name, "size": size, "sha256": h.hexdigest(), "records": lines})
    return out


def iter_batches(inputs: List[str], batch_size: int, stage_dir: Path) -> Iterator[Batch]:
    if batch_size <= 0:
        raise ValueError("batch size must be a positive number of records")
    stage_dir.mkdir(parents=True, exist_ok=True)
    batch, batch_id = None, 0

    for name in inputs:
        out, piece, line_no = None, None, 0
        with open(name, "rb") as src:
            for line in src:                      # binary mode: splits on b'\n' only
                line_no += 1
                if batch is None:
                    batch_id += 1
                    batch = Batch(batch_id, 0)
                if out is None:
                    path = stage_dir / f"batch_{batch.batch_id:06d}_{len(batch.pieces) + 1}.log"
                    out = open(path, "wb")
                    piece = Piece(path, Path(name).name, line_no, line_no, 0, 0, False)
                out.write(line)
                piece.last_line = line_no
                piece.records += 1
                piece.nbytes += len(line)
                piece.unterminated = not line.endswith(b"\n")
                batch.records += 1
                if batch.records == batch_size:
                    out.close()
                    batch.pieces.append(piece)
                    out, piece = None, None
                    yield batch
                    batch = None
        if out is not None:                       # end of this file: the piece ends, the batch goes on
            out.close()
            batch.pieces.append(piece)
    if batch is not None:                         # final, smaller batch is still a valid batch
        yield batch
