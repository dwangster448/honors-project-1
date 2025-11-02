#!/bin/bash

# Ensure input.txt exists locally before attempting to upload
if [ ! -f "input.txt" ]; then
    echo "Error: input.txt not found in the current directory. Please create it."
    exit 1
fi

echo "Uploading input.txt to HDFS..."
python3 client.py upload --source ./input.txt --dest /user/input/input.txt

echo "Verifying input.txt in HDFS:"
docker compose exec nn hdfs dfs -cat /user/input/input.txt
echo "Setup complete."
