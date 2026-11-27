#!/bin/bash
# Stops PostgreSQL and MongoDB started by start_services.sh. Hadoop is left running
# (stop it with:  yarn --daemon stop nodemanager|resourcemanager ; hdfs --daemon stop datanode|namenode).
source "$(dirname "${BASH_SOURCE[0]}")/../conf/env.sh"
pg_ctl -D "$ET_HOME/pgdata" -m fast stop
mongod --dbpath "$ET_HOME/mongodata" --shutdown
