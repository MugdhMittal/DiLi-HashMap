#!/bin/bash

for i in $(seq "$6" "$7");
do
    nohup ./client $i 2 >./logs/logs_${1}_${2}_${3}_${4}_${5}_clients/client${i}_expt.out  2>&1 &
done

wait