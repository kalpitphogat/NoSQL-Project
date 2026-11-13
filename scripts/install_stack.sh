#!/bin/bash
# One-time, user-space installation of everything the tool needs besides Hadoop + JDK 8:
#   Apache Pig 0.18.0, Apache Hive 3.1.3, MongoDB 7.0, PostgreSQL 16 (+ Python env with drivers).
# Nothing needs root. Re-running skips what is already installed.
# Installation time is NOT part of any measured runtime.
set -u
source "$(dirname "${BASH_SOURCE[0]}")/../conf/env.sh"
OPT="$ET_HOME/opt"; DL="$ET_HOME/downloads"
mkdir -p "$OPT" "$DL" "$ET_HOME/data" "$ET_HOME/logs"
cd "$DL" || exit 1

fetch() { # url file
  if [ ! -s "$2" ]; then echo "downloading $2"; curl -fL --retry 3 -o "$2.part" "$1" && mv "$2.part" "$2"; fi
}

# ---------------- Pig ----------------
if [ ! -x "$OPT/pig/bin/pig" ]; then
  fetch https://archive.apache.org/dist/pig/pig-0.18.0/pig-0.18.0.tar.gz pig-0.18.0.tar.gz
  tar -xzf pig-0.18.0.tar.gz -C "$OPT" && ln -sfn "$OPT/pig-0.18.0" "$OPT/pig"
fi
echo "PIG: $(ls -d "$OPT"/pig-* 2>/dev/null)"

# ---------------- Hive ----------------
if [ ! -x "$OPT/hive/bin/hive" ]; then
  fetch https://archive.apache.org/dist/hive/hive-3.1.3/apache-hive-3.1.3-bin.tar.gz apache-hive-3.1.3-bin.tar.gz
  tar -xzf apache-hive-3.1.3-bin.tar.gz -C "$OPT" && ln -sfn "$OPT/apache-hive-3.1.3-bin" "$OPT/hive"
  # Hive 3.1.3 ships guava 19, Hadoop 3.3.6 needs guava 27: use Hadoop's jar in Hive as well.
  rm -f "$OPT"/hive/lib/guava-19*.jar
  cp "$HADOOP_HOME"/share/hadoop/common/lib/guava-27*.jar "$OPT/hive/lib/"
  # Avoid the duplicate SLF4J binding warning.
  rm -f "$OPT"/hive/lib/log4j-slf4j-impl-*.jar
fi
echo "HIVE: $(ls -d "$OPT"/apache-hive-* 2>/dev/null)"

# ---------------- MongoDB ----------------
if [ ! -x "$OPT/mongodb/bin/mongod" ]; then
  fetch https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-rhel8-7.0.14.tgz mongodb-7.0.14.tgz
  tar -xzf mongodb-7.0.14.tgz -C "$OPT" && ln -sfn "$(ls -d "$OPT"/mongodb-linux-x86_64-* | head -1)" "$OPT/mongodb"
fi
echo "MONGO: $("$OPT/mongodb/bin/mongod" --version 2>/dev/null | head -1)"

# ---------------- Python env + PostgreSQL ----------------
if [ ! -x "$ET_PYENV/bin/pg_ctl" ]; then
  CONDA="${CONDA_EXE:-$HOME/miniconda3/bin/conda}"
  "$CONDA" create -y -p "$ET_PYENV" --override-channels -c conda-forge \
      python=3.11 postgresql=16 psycopg2 pymongo tabulate flask
fi
echo "PG: $("$ET_PYENV/bin/postgres" --version 2>/dev/null)"
echo "PY: $("$ET_PYENV/bin/python" --version 2>/dev/null)"

# ---------------- Dataset (official raw files; only decompression is applied) ----------------
cd "$ET_HOME/data" || exit 1
for m in Jul95 Aug95; do
  f="NASA_access_log_$m"
  if [ ! -s "$f" ]; then
    fetch "https://ita.ee.lbl.gov/traces/$f.gz" "$f.gz"
    gunzip -k "$f.gz"
  fi
done
wc -l NASA_access_log_Jul95 NASA_access_log_Aug95
echo "INSTALL DONE"
