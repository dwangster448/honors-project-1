#!/bin/bash

# Define HDFS output path
OUTPUT_PATH="/user/output/wordcount_results"

echo "Submitting MapReduce WordCount job..."
python3 client.py submit \
    --map_script ./mapper.py \
    --reduce_script ./reducer.py \
    --input_path /user/input/input.txt \
    --output_path "$OUTPUT_PATH" \
    --map_tasks 1 \
    --reduce_tasks 1

echo "Job submitted. Waiting for completion and checking output..."

# Give a moment for the job to truly complete and output to HDFS
sleep 5

# List output files
docker compose exec nn hdfs dfs -ls "$OUTPUT_PATH"

# Cat the output file (assuming single reducer output 'part-r-00000')
echo "Contents of the MapReduce output:"
docker compose exec nn hdfs dfs -cat "$OUTPUT_PATH"/part-r-00000

echo "Test complete."
