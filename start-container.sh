#!/bin/bash

# Wait for namenode to be ready using curl (HTTP interface)
echo "Waiting for namenode to be ready..."
until curl -s http://nn:9870 > /dev/null; do
    echo "Namenode not ready yet, retrying..."
    sleep 5
done

echo "Namenode is ready!"

# Set CLASSPATH
export CLASSPATH=`$HADOOP_HOME/bin/hdfs classpath --glob`
echo "CLASSPATH set successfully"

# Start datanode in background
echo "Starting datanode..."
hdfs datanode -D dfs.datanode.data.dir=/var/datanode -fs hdfs://nn:9000 &

# Wait a bit for datanode to initialize
# sleep 5

# Start the worker
echo "Starting worker..."
python3 -u /worker.py > logs.txt