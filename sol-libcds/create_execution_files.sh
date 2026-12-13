#!/bin/bash

rm -rf ./skip
rm ./skip.zip

mkdir -p ./skip/cmake/build

cp exp_client.sh ./skip/cmake/build/
cp exp_server.sh ./skip/cmake/build/
cp exp_high.sh ./skip/cmake/build/
cp exp_highload.sh ./skip/cmake/build/
cp exp.sh ./skip/cmake/build/
cp kill_servers.sh ./skip/cmake/build/
cp cmake/build/server ./skip/cmake/build/
cp cmake/build/client ./skip/cmake/build/
cp constants.txt ./skip/cmake/build/
cp parameters ./skip/
cp server_config ./skip/
cp server_list ./skip/

zip -r skip.zip ./skip/