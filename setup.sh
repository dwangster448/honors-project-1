#! /bin/bash
#docker compose down docker stop honors1-combined_worker-1 honors1-combined_worker-2 honors1-combined_worker-3 honors1-combined_worker-4
docker compose down
./build.sh          
#docker compose up -d       

#sleep 10
