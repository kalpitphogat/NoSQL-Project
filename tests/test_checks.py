import pytest

from logetl.checks import conservation


def good():
    return {
        "q1": [["1995-07-01", "200", "8", "100"], ["1995-07-01", "404", "2", "0"]],
        "q2": [["/a", "6", "60", "2"], ["/b", "4", "40", "1"]],
        "q3": [["1995-07-01", "0", "2", "10", "0.200000", "1"]],
    }


def test_consistent_results_pass():
    conservation(good(), 10)


def test_q1_total_must_equal_valid():
    with pytest.raises(RuntimeError, match="Q1 request_count"):
        conservation(good(), 11)


def test_q3_total_must_equal_valid():
    r = good()
    r["q3"][0][3] = "9"
    with pytest.raises(RuntimeError, match="Q3 total_request_count"):
        conservation(r, 10)


def test_q3_errors_must_equal_q1_error_statuses():
    r = good()
    r["q3"][0][2] = "1"
    with pytest.raises(RuntimeError, match="Q3 error requests"):
        conservation(r, 10)


def test_error_hosts_cannot_exceed_error_requests():
    r = good()
    r["q3"][0][5] = "3"
    with pytest.raises(RuntimeError, match="more error hosts"):
        conservation(r, 10)


def test_more_than_20_resources_fail():
    r = good()
    r["q2"] = [[f"/p{n:02d}", "1", "1", "1"] for n in range(21)]
    with pytest.raises(RuntimeError, match="more than 20"):
        conservation(r, 10)


def test_q2_order_is_checked():
    r = good()
    r["q2"] = [["/b", "4", "40", "1"], ["/a", "6", "60", "2"]]
    with pytest.raises(RuntimeError, match="ordered"):
        conservation(r, 10)


def test_q2_tie_order_is_checked_by_bytes():
    r = good()
    r["q2"] = [["/～", "5", "1", "1"], ["/\U00010000", "5", "1", "1"]]
    conservation(r, 10)                            # UTF-8 order: U+FF5E first
    r["q2"].reverse()
    with pytest.raises(RuntimeError, match="ordered"):
        conservation(r, 10)


def test_q2_cannot_exceed_valid():
    r = good()
    r["q2"] = [["/a", "11", "1", "1"]]
    with pytest.raises(RuntimeError, match="exceed"):
        conservation(r, 10)


def test_label_in_message():
    with pytest.raises(RuntimeError, match="batch 3"):
        conservation(good(), 99, "batch 3")
