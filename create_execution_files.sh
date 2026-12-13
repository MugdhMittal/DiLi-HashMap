#!/bin/bash

rm -rf ./dili
rm ./dili.zip

mkdir -p ./dili/cmake/build

cp exp_client.sh ./dili/cmake/build/
cp exp_server.sh ./dili/cmake/build/
cp exp_high.sh ./dili/cmake/build/
cp exp_highload.sh ./dili/cmake/build/
cp exp.sh ./dili/cmake/build/
cp kill_servers.sh ./dili/cmake/build/
cp cmake/build/server ./dili/cmake/build/
cp cmake/build/client ./dili/cmake/build/
cp constants.txt ./dili/cmake/build/
cp parameters ./dili/
cp server_config ./dili/
cp server_list ./dili/

zip -r dili.zip ./dili/