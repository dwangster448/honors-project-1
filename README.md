# Distributed Systems Honors Project - Custom MapReduce System

# Install necessary packages in venv using 'requirements.txt'
`pip3 install -r requirements.txt`

# Shell script to build all necessary images and resources before 
`./build.sh`
NOTE: may need to chmod u+x build.sh

Just build with: 
`docker compose up -d`

upload files input files before running client

```
docker cp ./input.txt h1-nn-1:/input.txt

docker exec -it h1-nn-1 hdfs dfs -cp -f /input.txt hdfs://nn:9000/input.txt
```

`./input.txt` is the file locally. `h1-nn-1:/[location]` is the location of the file on namenode container

`/input.txt` will just be location of file on namenode container while `hdfs://nn:9000/input.txt` is location on hdfs where `/input.txt` is the input location when running client program.

Run with:

```
python3 client.py submit --mr_location=mr.py --source=/input.txt --output=/output --map=4 --reduce=2
```

`--source` is the input just mentioned

`--output` is output directory

`--map` is number of mappers and `--reduce` is number of reducers in mapreduce


# Tests
```
python3 correctness_tester.py

python3 performance_tester.py
```
