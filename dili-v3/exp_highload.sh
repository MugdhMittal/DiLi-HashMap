#!/bin/bash

let "startId = $6 / 2"
let "endId = $6 - 1"

for i in $(seq "$startId" "$endId");
do
    nohup ./client $i 1 >./logs/logs_${1}_${2}_${3}_${4}_${5}_clients/client${i}_load.out  2>&1 &
done

wait