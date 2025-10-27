## CS544 Honors Project 1

## Core Implementation
Design Decisions
### Client Interface
File upload from local to HDFS
```
./client.py upload \
    -- source ./input.txt 
    -- dest hdfs://namenode:9000/data.txt
```
Workflow begins with a copy of the local data on the HDFS cluster. 

Submitting MapReduce Jobs
```
./client.py submit submit \
    --map_script ./mapper.py \
    --reduce_script ./reducer.py \
    --input_path hdfs://namenode:9000/data.txt \
    --output_path hdfs://namenode:9000/results.txt \
    --map_tasks 8 \
    --reduce_tasks 4
```

- Implementation Language - Python 3.12+
- Communication Protocol - gRPC (Client => Boss), (Boss => Workers), (Workers => Workers)
- Shared Storage - HDFS shared across all containers
- Data formats

| Data Type| Format |
| ------ | ------ |
| Input | Text files |
| Output | <Key, (Value)> text files|
| Intermediate | <Key*, Value> pair text files |

## Tests
I will be using the WordCount job with a large input file. This test checks consistency with a predetermined expected output. Certain tests will manually kill workers to determine whether workers can properly reassign tasks.

## Special Feature: Implementation of Combiners
Depending on what you are making, it can be a good idea to include screenshots or even a video (you'll frequently see GIFs rather than actual videos). Tools like ttygif can help, but check out Asciinema for a more sophisticated method.

I will execute the job across varying input sizes (100MB, 500MB, 1GB) with and without the Combiner enabled.

Measurements:
Total Job Latency: Time from Boss receiving client job to final output being written
Shuffle Data Volume: Total bytes transferred between Map Workers and Reduce Workers during the Shuffle phase.

#### Plots 
Job Latency vs. Input Size

Data Reduction in Shuffle Phase vs. Input Size
