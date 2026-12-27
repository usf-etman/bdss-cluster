#!/bin/bash

# marker for configuration restart
MARKER_DIR=/opt/hive
MARKER=$MARKER_DIR/.marker

if [ ! -f "$MARKER" ]; then
  # upload tez so YARN containers can extract it and use its JARs
  hdfs dfs -mkdir -p /apps/tez
  hdfs dfs -put /opt/apache-tez-0.10.5-bin.tar.gz /apps/tez # copy the tarball
  hdfs dfs -put /opt/tez /apps/tez						    # copy the whole folder

  # create hive directories
  hdfs dfs -mkdir -p /user/hive/warehouse
  hdfs dfs -mkdir /user/hive/external
  hdfs dfs -mkdir /tmp
  hdfs dfs -chmod 1777 /tmp
  
  # create iceberg directory
  hdfs dfs -mkdir -p hdfs:///user/iceberg/warehouse/default
  
  # initialize schema
  schematool -dbType postgres -initSchema
  
  # scp hive jars to spark workers
  scp -o StrictHostKeyChecking=no -r /opt/hive/lib/* worker1:/opt/spark/hive/jars
  scp -o StrictHostKeyChecking=no -r /opt/hive/lib/* worker2:/opt/spark/hive/jars
  scp -o StrictHostKeyChecking=no -r /opt/hive/lib/* worker3:/opt/spark/hive/jars
  scp -o StrictHostKeyChecking=no -r /opt/hive/lib/* worker4:/opt/spark/hive/jars
  touch "$MARKER"
fi

hive --service metastore 2>&1 | tee /opt/hive/logs/metastore.log &
rm -f /opt/hive/hiveserver2.pid 2>/dev/null || true
exec hive --service hiveserver2
