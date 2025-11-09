# Install necessary packages in venv using 'requirements.txt'
`pip3 install -r requirements.txt`

# Shell script to build all necessary images and resources before 
`./build.sh`
NOTE: may need to chmod u+x build.sh

# client program commands
```
python3 client.py upload --source large_input.txt --dest /large_test_data.txt --repl_factor 3

python3 client.py submit --map_script mapper.py --reduce_script reducer.py --input_path /large_test_data.txt --output_path /large_output --map_tasks 4 --reduce_tasks 2
```

# Before testing, compose using
`docker compose --profile combined up -d`
# OR
`docker compose --profile separated up -d`

May need to wait a couple of seconds before running tests to allow containers to fully start up

# Test whether a simple input.txt is can be properly ran through MapReduce
```
python3 correctness_tester.py
```

# Test performance based on data size
## Test combined architecture
Test the performance of either architecture. Note: --profile is just convenient for outputting plots and files

```
python3 performance_tester.py --sizes 10,50,100 --map_tasks 4 --reduce_tasks 2 --profile combined
```

## Test separated architecture  
```
python3 performance_tester.py --sizes 10,50,100 --map_tasks 4 --reduce_tasks 2 --profile separated
```

Note: actual sizes vary based on an aggregate of predicted total word count. Using the same sizes for either architecture will yield same ending sizes

## Compare the two results in one plot
Note: --combined-file and --separated-file are file paths. --output is the output file name
```
python3 compare_results.py --combined-file performance_plots/performance_data_combined_M4_R2.csv --separated-file performance_plots/performance_data_separated_M4_R2.csv --output performance_comparison
```

# Test performance based on different replication sizes
Use --profile to distinguish output name of current architecture

```
python3 replication_tester.py --profile combined --file_size_mb 25.0 --factors 1,2,3 --map_tasks 4 --reduce_tasks 2
```

# Test peformance based on worker allocation
Test the performance of either architecture. NOTE: --profile is just convenient for outputting plots and files

```
python3 scaling_tester.py --profile combined --fixed_size 20 --map_tasks 1,2,4 --reduce_tasks 1,2
```

# NOTE: Check between switching architectures
`docker compose --profile combined down` or `docker compose --profile separated down` removes specificed architecture containers