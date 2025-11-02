#!/bin/sh

#RUN python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. mr_messages.proto
python3 -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. mr_messages.proto
docker build . -f Dockerfile.hdfs -t h1-hdfs
docker build . -f Dockerfile.namenode -t h1-nn
docker build . -f Dockerfile.datanode -t h1-dn
docker build . -f Dockerfile.mrworker -t h1-mrworker
docker build . -f Dockerfile.resourcemanager -t h1-resourcemanager
