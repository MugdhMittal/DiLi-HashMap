#!/bin/bash

echo "Killing servers..."
cat ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients/serverPIDs | while read line
do
    kill -9 "$line"
done

tar -zcf ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients.tar.gz ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients/
rm -rf ./logs/serverlogs_${1}_${2}_${3}_${4}_${5}_clients/