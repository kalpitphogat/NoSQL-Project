import pytest

from logetl import config, runner


def check(**kw):
    args = dict(pipeline="mongodb", batch_size=10, inputs=[], mode="cold", scope="global")
    args.update(kw)
    runner.validate(args["pipeline"], args["batch_size"], args["inputs"], args["mode"], args["scope"])


def test_valid_arguments_pass(tmp_path):
    f = tmp_path / "x"
    f.write_bytes(b"x\n")
    check(inputs=[str(f)])


@pytest.mark.parametrize("pipeline", ["", "spark", "Hive", None])
def test_unknown_pipeline(pipeline):
    with pytest.raises(ValueError, match="unknown pipeline"):
        check(pipeline=pipeline)


@pytest.mark.parametrize("size", [0, -1, 2.5, "10", None, True * 0])
def test_invalid_batch_size(size):
    with pytest.raises(ValueError, match="batch size"):
        check(batch_size=size)


@pytest.mark.parametrize("mode", ["", "hot", "WARM"])
def test_unknown_mode(mode):
    with pytest.raises(ValueError, match="mode"):
        check(mode=mode)


@pytest.mark.parametrize("scope", ["", "batch", "all"])
def test_unknown_scope(scope):
    with pytest.raises(ValueError, match="scope"):
        check(scope=scope)


def test_missing_input_file(tmp_path):
    with pytest.raises(ValueError, match="cannot read input file"):
        check(inputs=[str(tmp_path / "nothing")])


def test_pipeline_list_and_defaults():
    assert sorted(config.PIPELINES) == ["hive", "mapreduce", "mongodb", "pig"]
    assert config.DEFAULT_BATCH_SIZE == 500000
    assert [p.rsplit("/", 1)[1] for p in config.DEFAULT_INPUTS] == \
        ["NASA_access_log_Jul95", "NASA_access_log_Aug95"]
