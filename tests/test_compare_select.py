from logetl.compare import _run_problems, _select


class FakeCursor:
    """Answers the experiment query from an in-memory runs list."""

    def __init__(self, runs):
        self.runs = runs  # (run_id, pipeline, experiment, repeat_no, batch_size)
        self.rows = []

    def execute(self, sql, args):
        exp, rest = args[0], list(args[1:])
        rep = rest.pop(0) if "repeat_no" in sql else None
        bs = rest.pop(0) if "batch_size" in sql else None
        self.rows = [(p, r) for r, p, e, n, b in sorted(self.runs)
                     if e == exp and (rep is None or n == rep) and (bs is None or b == bs)]

    def fetchall(self):
        return self.rows


RUNS = [(1, "pig", "x", 1, 500000), (2, "hive", "x", 1, 500000),
        (3, "pig", "x", 1, 100000), (4, "hive", "x", 1, 100000)]


def test_experiment_select_filters_batch_size():
    chosen, problems = _select(FakeCursor(RUNS), None, "x", 1, 100000, ["pig", "hive"])
    assert chosen == {"pig": 3, "hive": 4}
    assert problems == []


def test_experiment_select_flags_ambiguous_runs():
    chosen, problems = _select(FakeCursor(RUNS), None, "x", 1, None, ["pig", "hive"])
    assert len(problems) == 2


def row(run_id, mode="cold", parser="v1"):
    # pipeline, run_id, mode, status, batch_size, ..., records, malformed, ..., manifest, parser
    return ("pig", run_id, mode, "success", 500000, 7, 0, 100, 1, 0, 0, 0, 0, 0, 0, 1, parser)


def test_run_checks_pass_for_matching_runs():
    assert _run_problems([row(1), row(2)]) == []


def test_run_checks_flag_mixed_modes():
    assert _run_problems([row(1), row(2, mode="warm")]) == ["the runs mix cold and warm mode"]


def test_run_checks_flag_parser_versions():
    assert _run_problems([row(1), row(2, parser="v2")]) == ["the runs use different parser versions"]
