#!/bin/bash

# check marker file before formatting namenode metadata
NAMENODE_DIR=/opt/hadoop/dfs
MARKER=$NAMENODE_DIR/.bootstrapped

if [ ! -f "$MARKER" ]; then
  echo "Bootstrapping NameNode..."
  hdfs namenode -bootstrapStandby -force
  touch "$MARKER"
fi

hdfs --daemon start namenode
hdfs --daemon start zkfc
exec yarn resourcemanager