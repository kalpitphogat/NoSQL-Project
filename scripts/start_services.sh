#!/bin/bash
# Starts (or checks) everything the tool needs. Safe to run repeatedly.
#   Hadoop (HDFS + YARN), PostgreSQL, MongoDB; first run also initialises PostgreSQL and the Hive metastore.
source "$(dirname "${BASH_SOURCE[0]}")/../conf/env.sh"
mkdir -p "$ET_HOME/tmp" "$ET_HOME/logs" "$ET_HOME/hive/conf"

# ---------------- Hadoop ----------------
bash "$(dirname "${BASH_SOURCE[0]}")/setup_hadoop.sh" || exit 1
for d in "hdfs namenode" "hdfs datanode" "yarn resourcemanager" "yarn nodemanager" "mapred historyserver"; do
  set -- $d; $1 --daemon start $2 2>&1 | grep -v "Running as process" || true
done
hdfs dfsadmin -safemode wait >/dev/null 2>&1
hdfs dfs -mkdir -p "$ET_HDFS_BASE"
echo "Hadoop : $(jps | grep -c -E 'NameNode|DataNode|ResourceManager|NodeManager') of 4 core daemons running"

# ---------------- PostgreSQL ----------------
PGDATA="$ET_HOME/pgdata"
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  initdb -D "$PGDATA" -U "$USER" --auth=trust -E UTF8 --locale=C >/dev/null
fi
if ! pg_ctl -D "$PGDATA" status >/dev/null 2>&1; then
  pg_ctl -D "$PGDATA" -l "$ET_HOME/logs/postgres.log" -w \
         -o "-p $ET_PG_PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories=$ET_HOME/tmp" start >/dev/null
fi
psql -h 127.0.0.1 -p "$ET_PG_PORT" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$ET_PG_DB'" | grep -q 1 \
  || createdb -h 127.0.0.1 -p "$ET_PG_PORT" "$ET_PG_DB"
psql -h 127.0.0.1 -p "$ET_PG_PORT" -d "$ET_PG_DB" -q -f "$ET_APP/sql/schema.sql" >/dev/null
echo "Postgres: $(psql -h 127.0.0.1 -p "$ET_PG_PORT" -d "$ET_PG_DB" -tAc 'select version()' | cut -d' ' -f1-2) on port $ET_PG_PORT, database $ET_PG_DB"

# ---------------- MongoDB ----------------
mkdir -p "$ET_HOME/mongodata"
if ! pgrep -u "$USER" -f "mongod .*--port $ET_MONGO_PORT" >/dev/null; then
  mongod --dbpath "$ET_HOME/mongodata" --port "$ET_MONGO_PORT" --bind_ip 127.0.0.1 \
         --fork --logpath "$ET_HOME/logs/mongod.log" --wiredTigerCacheSizeGB 4 >/dev/null
fi
echo "MongoDB : $(mongod --version | head -1) on port $ET_MONGO_PORT"

# ---------------- Hive (embedded Derby metastore, MapReduce execution engine) ----------------
if [ ! -s "$HIVE_CONF_DIR/hive-site.xml" ]; then
  sed -e "s|@ET_HOME@|$ET_HOME|g" -e "s|@ET_HDFS_BASE@|$ET_HDFS_BASE|g" \
      "$ET_APP/conf/hive-site.template.xml" > "$HIVE_CONF_DIR/hive-site.xml"
fi
if [ ! -d "$ET_HOME/hive/metastore_db" ]; then
  (cd "$ET_HOME/hive" && schematool -dbType derby -initSchema > "$ET_HOME/logs/hive_schematool.log" 2>&1)
fi
echo "Hive    : metastore at $ET_HOME/hive/metastore_db"
echo "Pig     : $(pig -version 2>/dev/null | head -1)"
