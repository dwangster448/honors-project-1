#!/bin/bash
CONTAINER_HOSTNAME=$(hostname)
echo "Starting services on container: $CONTAINER_HOSTNAME"

echo "Starting HDFS DataNode..."
export CLASSPATH=`$HADOOP_HOME/bin/hdfs classpath --glob`
/hadoop-3.3.6/bin/hdfs datanode &
DN_PID=$!

echo "Starting YARN NodeManager (mrworker equivalent)..."
/hadoop-3.3.6/bin/yarn nodemanager &
NM_PID=$!

function check_pids {
    if ! kill -0 $DN_PID > /dev/null 2>&1; then
        echo "DataNode process has stopped."
        exit 1
    fi
    if ! kill -0 $NM_PID > /dev/null 2>&1; then
        echo "NodeManager process has stopped."
        exit 1
    fi
}

echo "DataNode (PID: $DN_PID) and NodeManager (PID: $NM_PID) started on $CONTAINER_HOSTNAME"

while true; do
    check_pids
    sleep 5
done

#docker compose exec combined_worker jps