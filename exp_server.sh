#!/bin/bash
mkdir -p ./results/server/
mkdir -p ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients/
rm ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients/serverPIDs

let "maxSId = $2 - 1"

# #Update server_config
# rm ../../server_config
# echo ${2} >> ../../server_config

# for s in $(seq 0 "$maxSId");
# do
#     let "cPort = 5000 + $s*1000"
#     let "sPort = $cPort +1"
#     echo "$s  localhost $cPort $sPort" >> ../../server_config
# done

echo "Server Config has been updated"

#Delete old logs
for s in $(seq 0 "$maxSId");
do
    rm ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients/server$s.out
done

#Start server
# for s in $(seq 0 "$maxSId");
# do
echo "Starting server $6 8 8"
nohup ./server $6 8 8 > ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients/server$6.out 2>&1 &
echo $! >> ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients/serverPIDs
# done

echo "server PIDs have been saved"


