#!/bin/bash
mkdir -p ./results/load/
mkdir -p ./results/experiment/
mkdir -p ./logs/logs_${1}_${2}_${3}_${4}_${5}_clients/
let "maxCId = $1 - 1"

echo "Waiting for servers to start"

sleep 10

for i in $(seq 0 255);
do
    rm ./logs/logs_${1}_${2}_${3}_${4}_${5}_clients/client${i}_load.out
done

sed -i "10s/.*/256/" ../../parameters

echo "Doing load on servers..."

DIR=$(pwd)
nohup ssh compute03 "cd $DIR; ./exp_highload.sh $1 $2 $3 $4 $5 256" &

for i in $(seq 0 127);
do
    nohup ./client $i 1 >./logs/logs_${1}_${2}_${3}_${4}_${5}_clients/client${i}_load.out 2>&1 &
done

wait

sleep 10

for i in $(seq 0 "$maxCId");
do
    rm ./logs/logs_${1}_${2}_${3}_${4}_${5}_clients/client${i}_expt.out
done

echo "Doing the experiment now..."
sed -i "10s/.*/$1/" ../../parameters

let "maxCId = $1 - 1"

let "startId = 0"
let "endId = ($1/4) - 1"

nohup ssh compute01 "cd $DIR; ./exp_high.sh $1 $2 $3 $4 $5 $startId $endId" &

let "startId = $endId + 1"
let "endId = ($1/2) - 1"

nohup ssh compute02 "cd $DIR; ./exp_high.sh $1 $2 $3 $4 $5 $startId $endId" &

let "startId = $endId + 1"
let "endId = ((3*$1)/4) - 1"

nohup ssh compute03 "cd $DIR; ./exp_high.sh $1 $2 $3 $4 $5 $startId $endId" &

let "startId = $endId + 1"
let "endId = maxCId"

./exp_high.sh $1 $2 $3 $4 $5 $startId $endId

# for i in $(seq 0 "$lastId");
# do
#     nohup ./client $i 2 >./logs/logs_${1}_${2}_${3}_${4}_clients/client${i}_expt.out  2>&1 &
# done

wait

tar -zcf ./logs/logs_${1}_${2}_${3}_${4}_${5}_clients.tar.gz ./logs/logs_${1}_${2}_${3}_${4}_${5}_clients/
rm -rf ./logs/logs_${1}_${2}_${3}_${4}_${5}_clients/
