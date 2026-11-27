"""Facts about the machine and the software stack, stored with every run."""
import os
import platform
import subprocess
import sys
from pathlib import Path

from . import config, spec


def git_sha():
    try:
        sha = subprocess.run(["git", "-C", str(config.APP_DIR), "rev-parse", "--short", "HEAD"],
                             capture_output=True, text=True, timeout=10).stdout.strip()
        dirty = subprocess.run(["git", "-C", str(config.APP_DIR), "status", "--porcelain"],
                               capture_output=True, text=True, timeout=10).stdout.strip()
        return (sha or "unknown") + ("-dirty" if dirty else "")
    except Exception:
        return "unknown"


def _tool_version(env_name):
    """Version taken from the name of the installed directory, e.g. HADOOP_HOME -> hadoop-3.3.6."""
    home = os.environ.get(env_name)
    return Path(home).resolve().name if home and Path(home).exists() else "not installed"


def _read(path, key):
    try:
        for line in open(path):
            if line.startswith(key):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return "unknown"


def _yarn_settings():
    out = {}
    conf = os.environ.get("HADOOP_CONF_DIR", "")
    for fname in ("yarn-site.xml", "mapred-site.xml"):
        try:
            text = open(os.path.join(conf, fname)).read()
        except OSError:
            continue
        for key in ("yarn.nodemanager.resource.memory-mb", "yarn.nodemanager.resource.cpu-vcores",
                    "mapreduce.map.memory.mb", "mapreduce.reduce.memory.mb",
                    "mapreduce.client.completion.pollinterval", "mapreduce.job.reduces"):
            i = text.find(f"<name>{key}</name>")
            if i >= 0:
                j = text.find("<value>", i) + 7
                out[key] = text[j:text.find("</value>", j)]
    out["reducers_used_by_mapreduce_pipeline"] = config.MR_REDUCERS
    return out


def collect():
    mem_kb = _read("/proc/meminfo", "MemTotal").split()[0]
    return {
        "host": platform.node(),
        "os": platform.platform(),
        "cpu": _read("/proc/cpuinfo", "model name"),
        "cpu_threads": os.cpu_count(),
        "ram_gb": round(int(mem_kb) / 1024 / 1024, 1) if mem_kb.isdigit() else None,
        "python": sys.version.split()[0],
        "hadoop": _tool_version("HADOOP_HOME"),
        "pig": _tool_version("PIG_HOME"),
        "hive": _tool_version("HIVE_HOME"),
        "mongodb": _tool_version("MONGO_HOME"),
        "jdk": _tool_version("JAVA_HOME"),
        "postgresql": "16 (conda)",
        "yarn": _yarn_settings(),
        "parser_version": spec.PARSER_VERSION,
        "parser_fingerprint": spec.fingerprint(),
        "encoding_policy": spec.ENCODING_POLICY,
    }
