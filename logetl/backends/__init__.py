"""Backend registry: the only place where a pipeline name is mapped to an implementation."""


def get_backend(name, run_id, log_path, snapshot=None):
    if name == "mapreduce":
        from .mapreduce import MapReduceBackend as cls
    elif name == "pig":
        from .pig import PigBackend as cls
    elif name == "hive":
        from .hive import HiveBackend as cls
    elif name == "mongodb":
        from .mongodb import MongoBackend as cls
    else:
        raise ValueError(f"unknown pipeline: {name}")
    return cls(run_id, log_path, snapshot)
