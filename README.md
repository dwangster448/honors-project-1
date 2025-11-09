# Install necessary packages in venv using 'requirements.txt'

# Shell script to build all necessary images and resources before 
./build.sh

# client program commands
python3 client.py upload --source large_input.txt --dest /large_test_data.txt

python3 client.py submit --map_script mapper.py --reduce_script reducer.py --input_path /large_test_data.txt --output_path /large_output --map_tasks 4 --reduce_tasks 2


# Before testing, compose using
docker compose --profile combined up -d
# OR
docker compose --profile separated up -d

# Test performance based on data size
## Test combined architecture
python3 performance_tester.py --sizes 10,50,100 --map_tasks 4 --reduce_tasks 2 --architecture combined

## Test separated architecture  
python3 performance_tester.py --sizes 10,50,100 --map_tasks 4 --reduce_tasks 2 --architecture separated

## Compare the two results in one plot
python3 compare_results.py --combined-file performance_plots/performance_data_combined_M4_R2.csv --separated-file performance_plots/performance_data_separated_M4_R2.csv --output performance_comparison

# Test peformance based on worker allocation
python3 scaling_tester.py --profile combined --fixed_size 20 --map_tasks 1,2,4 --reduce_tasks 1,2

# NOTE: Before running any tests
docker compose --profile combined down or docker compose --profile separated down before composing up