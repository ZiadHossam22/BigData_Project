#!/bin/bash
set -e
mkdir -p /opt/hadoop/data/dataNode
for i in $(seq 1 30); do
  if (echo > /dev/tcp/namenode/9000) >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
exec /opt/hadoop/bin/hdfs datanode
