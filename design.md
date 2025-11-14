## CS544 Honors Project 1

## Core Implementation
Design Decisions
### Client Interface
File upload from local to HDFS
```
python3 client.py upload -- source input.txt -- dest /data.txt --repl_factor 3
```
Workflow begins with a copy of the local data on the HDFS cluster. 

Submitting MapReduce Jobs
```
python3 client.py submit \
    --map_script mapper.py \
    --reduce_script reducer.py \
    --input_path /data.txt \
    --output_path /results.txt \
    --map_tasks 4 \
    --reduce_tasks 2
```

- Implementation Language - Python 3.12+
- Communication Protocol - gRPC (Client => Boss), (Boss => Workers), (Workers => Workers)
- Shared Storage - HDFS shared across all containers
- Data formats

| Data Type| Format |
| ------ | ------ |
| Input | Text files |
| Output | <Key, SUM(count)> txt files|
| Intermediate | protobuf messages |

Protobuf format:
```
syntax = "proto3";

message Key {
  string word = 1;
}

message Value {
  int32 count = 1;
}
```

## Tests
I will first test the consistency of a simple test file across the full pipeline within the MapReduce program.

I will also test the performance of the MapReduce program at various file sizes. 

I will also test the performance of the MapReduce program given different worker specification in the submission phase.

I will also test the performance of the MapReduce program given various replication sizes of the input file.

## Special Feature: Implementation of Same Container DataNode and Workers
I will implement a combined container of datanode and MapReduce worker. 
The said mentioned three performance tests can be ran between the default and special featured version of mapreduce architecture

Measurements:
Total Job Latency (Execution Time): Time from Boss receiving client job to final output being written

#### Plots 
Job Latency (Execution Time) vs. File Input Size between each MapReduce architecture

Job Latency (Execution Time) vs. Worker Allocation Size

Job Latency (Execution Time) vs. Replication size

