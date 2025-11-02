python3 client.py submit \
    --map_script ./mapper.py \
    --reduce_script ./reducer.py \
    --input_path /user/input/input.txt \
    --output_path /user/output/wordcount_results \
    --map_tasks 1 \
    --reduce_tasks 1

docker compose exec nn hdfs dfs -ls /user/output/wordcount_results
#docker compose exec nn hdfs dfs -cat /user/output/wordcount_results/part-00000

#python3 client.py submit --map_script ./mapper.py --reduce_script ./reducer.py --input_path /user/input/input.txt --output_path /user/output/wordcount_results --map_tasks 1 --reduce_tasks 1