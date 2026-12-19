#!/bin/bash
set -e
mkdir -p /opt/hadoop/data/nameNode
if [ ! -f /opt/hadoop/data/nameNode/current/VERSION ]; then
  /opt/hadoop/bin/hdfs namenode -format -nonInteractive
fi
exec /opt/hadoop/bin/hdfs namenode
