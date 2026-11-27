#!/bin/bash
# Writes the pseudo-distributed Hadoop configuration into $ET_HADOOP_CONF_DIR and formats HDFS once.
# All ports are non-default and bound to 127.0.0.1 so that the tool can share a busy machine.
source "$(dirname "${BASH_SOURCE[0]}")/../conf/env.sh"
C="$HADOOP_CONF_DIR"
mkdir -p "$C" "$ET_HOME"/{hdfs/name,hdfs/data,yarn/local,yarn/logs,pids,tmp/hadoop}
# default files that are not generated below (capacity-scheduler.xml, log4j.properties, ...)
cp -n "$HADOOP_HOME"/etc/hadoop/* "$C"/ 2>/dev/null || true
cp -n "$HADOOP_HOME"/etc/hadoop/{log4j.properties,workers} "$C"/ 2>/dev/null || true
echo "127.0.0.1" > "$C/workers"

cat > "$C/hadoop-env.sh" <<EOT
export JAVA_HOME="$JAVA_HOME"
export HADOOP_LOG_DIR="$ET_HOME/logs/hadoop"
export HADOOP_PID_DIR="$ET_HOME/pids"
export HADOOP_OPTS="\$HADOOP_OPTS -Djava.io.tmpdir=$ET_HOME/tmp"
EOT

prop() { echo "  <property><name>$1</name><value>$2</value></property>"; }
xml() { { echo '<?xml version="1.0"?>'; echo '<configuration>'; cat; echo '</configuration>'; } > "$C/$1"; }

xml core-site.xml <<EOT
$(prop fs.defaultFS "hdfs://127.0.0.1:$ET_HDFS_PORT")
$(prop hadoop.tmp.dir "$ET_HOME/tmp/hadoop")
EOT

xml hdfs-site.xml <<EOT
$(prop dfs.replication 1)
$(prop dfs.namenode.name.dir "file://$ET_HOME/hdfs/name")
$(prop dfs.datanode.data.dir "file://$ET_HOME/hdfs/data")
$(prop dfs.namenode.rpc-bind-host 127.0.0.1)
$(prop dfs.namenode.http-address 127.0.0.1:$((ET_HDFS_PORT + 870)))
$(prop dfs.namenode.secondary.http-address 127.0.0.1:$((ET_HDFS_PORT + 868)))
$(prop dfs.datanode.address 127.0.0.1:$((ET_HDFS_PORT + 866)))
$(prop dfs.datanode.http.address 127.0.0.1:$((ET_HDFS_PORT + 864)))
$(prop dfs.datanode.ipc.address 127.0.0.1:$((ET_HDFS_PORT + 867)))
$(prop dfs.permissions.enabled false)
EOT

R=$ET_YARN_PORT
xml yarn-site.xml <<EOT
$(prop yarn.resourcemanager.hostname 127.0.0.1)
$(prop yarn.resourcemanager.address 127.0.0.1:$R)
$(prop yarn.resourcemanager.scheduler.address 127.0.0.1:$((R + 1)))
$(prop yarn.resourcemanager.resource-tracker.address 127.0.0.1:$((R + 2)))
$(prop yarn.resourcemanager.admin.address 127.0.0.1:$((R + 3)))
$(prop yarn.resourcemanager.webapp.address 127.0.0.1:$((R + 56)))
$(prop yarn.nodemanager.address 127.0.0.1:$((R + 9)))
$(prop yarn.nodemanager.localizer.address 127.0.0.1:$((R + 10)))
$(prop yarn.nodemanager.webapp.address 127.0.0.1:$((R + 11)))
$(prop yarn.nodemanager.aux-services mapreduce_shuffle)
$(prop yarn.nodemanager.local-dirs "$ET_HOME/yarn/local")
$(prop yarn.nodemanager.log-dirs "$ET_HOME/yarn/logs")
$(prop yarn.nodemanager.resource.memory-mb 28672)
$(prop yarn.nodemanager.resource.cpu-vcores 20)
$(prop yarn.scheduler.minimum-allocation-mb 512)
$(prop yarn.scheduler.maximum-allocation-mb 8192)
$(prop yarn.nodemanager.vmem-check-enabled false)
$(prop yarn.nodemanager.pmem-check-enabled false)
$(prop yarn.nodemanager.env-whitelist "JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME")
EOT

xml mapred-site.xml <<EOT
$(prop mapreduce.framework.name yarn)
$(prop textinputformat.record.delimiter "&#10;")
$(prop yarn.app.mapreduce.am.env "HADOOP_MAPRED_HOME=$HADOOP_HOME")
$(prop mapreduce.map.env "HADOOP_MAPRED_HOME=$HADOOP_HOME")
$(prop mapreduce.reduce.env "HADOOP_MAPRED_HOME=$HADOOP_HOME")
$(prop mapreduce.map.memory.mb 1536)
$(prop mapreduce.reduce.memory.mb 3072)
$(prop mapreduce.map.java.opts "-Xmx1100m -Dfile.encoding=UTF-8")
$(prop mapreduce.reduce.java.opts "-Xmx2400m -Dfile.encoding=UTF-8")
$(prop yarn.app.mapreduce.am.command-opts "-Xmx1024m -Dfile.encoding=UTF-8")
$(prop yarn.app.mapreduce.am.resource.mb 1536)
$(prop mapreduce.shuffle.port $((R + 12)))
$(prop mapreduce.jobhistory.address 127.0.0.1:$((R + 20)))
$(prop mapreduce.jobhistory.webapp.address 127.0.0.1:$((R + 21)))
$(prop mapreduce.jobhistory.admin.address 127.0.0.1:$((R + 22)))
EOT

if [ ! -s "$ET_HOME/hdfs/name/current/VERSION" ]; then
  hdfs namenode -format -force -nonInteractive > "$ET_HOME/logs/hdfs_format.log" 2>&1
fi
echo "Hadoop conf: $C (HDFS port $ET_HDFS_PORT, YARN port $ET_YARN_PORT)"
