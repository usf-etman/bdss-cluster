#!/bin/bash

# check marker file before formatting namenode metadata
NAMENODE_DIR=/opt/hadoop/dfs
MARKER=$NAMENODE_DIR/.formatted

if [ ! -f "$MARKER" ]; then
  echo "Formatting NameNode..."
  hdfs namenode -format -force
  touch "$MARKER"
  hdfs zkfc -formatZK -force
fi

hdfs --daemon start namenode
hdfs --daemon start zkfc
exec yarn resourcemanager