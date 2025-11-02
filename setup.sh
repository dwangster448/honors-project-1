#! /usr/bin/bash

./build.sh          

docker compose up -d                                                                      
echo "hello world" > input.txt                                                            
echo "world is beautiful" >> input.txt                                                    
echo "hello again" >> input.txt                                                           
python3 client.py upload --source ./input.txt --dest /user/input/input.txt  

docker compose exec nn hdfs dfs -cat /user/input/input.txt

HDFS_FILE_PATH="/user/input/input.txt"
docker compose exec nn hdfs fsck "${HDFS_FILE_PATH}" -files -blocks -locations

#./test.sh

