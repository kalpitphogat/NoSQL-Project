import hashlib

import pytest

from logetl.batcher import file_manifest, iter_batches


def write(tmp_path, name, data):
    p = tmp_path / name
    p.write_bytes(data)
    return str(p)


def batches(tmp_path, files, size):
    return list(iter_batches(files, size, tmp_path / "stage"))


def joined(batch):
    return b"".join(p.path.read_bytes() for p in batch.pieces)


def test_sequential_batches_cover_the_input_exactly(tmp_path):
    data = b"".join(f"line {n}\n".encode() for n in range(7))
    out = batches(tmp_path, [write(tmp_path, "a", data)], 3)
    assert [b.records for b in out] == [3, 3, 1]
    assert [b.batch_id for b in out] == [1, 2, 3]
    assert b"".join(joined(b) for b in out) == data


def test_batch_size_one(tmp_path):
    out = batches(tmp_path, [write(tmp_path, "a", b"x\ny\nz\n")], 1)
    assert [b.records for b in out] == [1, 1, 1]


def test_batch_larger_than_input(tmp_path):
    out = batches(tmp_path, [write(tmp_path, "a", b"x\ny\n")], 1000)
    assert [b.records for b in out] == [2]


def test_batch_crosses_files(tmp_path):
    a, b = write(tmp_path, "a", b"1\n2\n"), write(tmp_path, "b", b"3\n4\n")
    out = batches(tmp_path, [a, b], 3)
    assert [x.records for x in out] == [3, 1]
    first = out[0]
    assert [(p.source, p.first_line, p.last_line, p.records) for p in first.pieces] == \
        [("a", 1, 2, 2), ("b", 1, 1, 1)]
    assert joined(first) == b"1\n2\n3\n"


def test_unterminated_last_line_never_continues_into_next_file(tmp_path):
    a, b = write(tmp_path, "a", b"1\n2"), write(tmp_path, "b", b"3\n")
    out = batches(tmp_path, [a, b], 10)
    assert out[0].records == 3
    pieces = out[0].pieces
    assert pieces[0].unterminated and not pieces[1].unterminated
    assert pieces[0].path.read_bytes() == b"1\n2"          # nothing appended
    assert pieces[1].path.read_bytes() == b"3\n"


def test_unterminated_line_is_its_own_record(tmp_path):
    out = batches(tmp_path, [write(tmp_path, "a", b"1\n2\n3")], 2)
    assert [b.records for b in out] == [2, 1]
    assert out[1].pieces[0].unterminated


def test_cr_and_crlf_are_data(tmp_path):
    data = b"a\r\nb\rc\nd\r\n"
    out = batches(tmp_path, [write(tmp_path, "a", data)], 10)
    assert out[0].records == 3 and joined(out[0]) == data


def test_bytes_are_not_decoded_or_cleaned(tmp_path):
    data = b"caf\xe9\n\x01\x02\t\xff\xfe\n"
    out = batches(tmp_path, [write(tmp_path, "a", data)], 10)
    assert joined(out[0]) == data


def test_empty_file_gives_no_batch(tmp_path):
    assert batches(tmp_path, [write(tmp_path, "a", b"")], 5) == []


def test_empty_file_between_files(tmp_path):
    files = [write(tmp_path, "a", b"1\n"), write(tmp_path, "e", b""), write(tmp_path, "b", b"2\n")]
    out = batches(tmp_path, files, 5)
    assert len(out) == 1 and out[0].records == 2 and len(out[0].pieces) == 2


def test_blank_lines_count_as_records(tmp_path):
    out = batches(tmp_path, [write(tmp_path, "a", b"\n\n\n")], 10)
    assert out[0].records == 3


@pytest.mark.parametrize("size", [0, -1, -100])
def test_invalid_batch_size(tmp_path, size):
    with pytest.raises(ValueError):
        batches(tmp_path, [write(tmp_path, "a", b"x\n")], size)


def test_piece_byte_counts_and_line_numbers(tmp_path):
    out = batches(tmp_path, [write(tmp_path, "a", b"aa\nbbb\ncccc\n")], 2)
    assert [(p.first_line, p.last_line, p.nbytes) for b in out for p in b.pieces] == \
        [(1, 2, 7), (3, 3, 5)]


def test_manifest_counts_records_and_hash(tmp_path):
    data = b"x\ny\nz"                                    # unterminated last line counts
    m = file_manifest([write(tmp_path, "a", data), write(tmp_path, "b", b"")])
    assert m[0]["records"] == 3 and m[0]["size"] == 5
    assert m[0]["sha256"] == hashlib.sha256(data).hexdigest()
    assert m[1]["records"] == 0 and m[1]["size"] == 0


def test_manifest_matches_batches(tmp_path):
    files = [write(tmp_path, "a", b"1\n2\n3"), write(tmp_path, "b", b"4\n5\n")]
    total = sum(f["records"] for f in file_manifest(files))
    assert total == sum(b.records for b in batches(tmp_path, files, 2)) == 5
