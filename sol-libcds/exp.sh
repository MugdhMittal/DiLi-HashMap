#!/bin/bash

# Client Counts
client_counts=("200" "400" "600" "800" "1000")
workloads=("10" "50" "90")
let "repC = 750"
let "repW = 50"
server_counts=("1")
lbvals=("1")
warmup_itrs=("98" "99")

#copy workload
cp ../../../ycsb_workload/ycsb_load_1m.txt ./ycsb_load.txt
cp ../../../ycsb_workload/ycsb_run_2m_${repW}read.txt ./ycsb_run.txt
#Warm up first
for witr in ${warmup_itrs[@]};
do
    #Update parameters file
    sed -i "10s/.*/$c/" ../../parameters

    for line in $(cat ../../server_list)
    do
        ssh -i "~/raaghav.pem" ubuntu@$line "sed -i \"10s/.*/$repC/\" ~/skip/parameters"
    done
    

    #For each server count
    for s in ${server_counts[@]};
    do

        # For each LB value
        for lb in ${lbvals[@]};
        do
            #Update parameters file
            sed -i "15s/.*/$lb/" ../../parameters

            for line in $(cat ../../server_list)
            do
                ssh -i "~/raaghav.pem" ubuntu@$line "sed -i \"15s/.*/$lb/\" ~/skip/parameters"
            done
            
            
            echo "Warmup experiment with #c = $repC, #s = $s, itr = $witr, LB = $lb and WL = $repW"

            #Start servers
            let "sId = 0"
            for line in $(cat ../../server_list)
            do
                ssh -i "~/raaghav.pem" ubuntu@$line "ulimit -n 99999; cd skip/cmake/build; ./exp_server.sh $repC $s $lb $witr $repW $sId" > server${sId}Launch.log &
                let "sId = $sId + 1"
            done
            wait

            #Start Clients

            ./exp_client.sh $repC $s $lb $witr $repW
            #Kill servers
            sleep 25

            for line in $(cat ../../server_list)
            do
                ssh -i "~/raaghav.pem" ubuntu@$line "cd skip/cmake/build; ./kill_servers.sh $repC $s $lb $witr $repW"
            done

            # ./kill_servers.sh $c $s $lb $itr

            #Move results

            sleep 5

            tar -zcf results_${repC}_${s}_${lb}_${witr}_${repW}_clients.tar.gz ./results/

            for line in $(cat ../../server_list)
            do
                ssh -i "~/raaghav.pem" ubuntu@$line "cd skip/cmake/build; tar -zcf results_${repC}_${s}_${lb}_${witr}_${repW}_clients.tar.gz ./results/"
            done

            rm -rf ./results/

            for line in $(cat ../../server_list)
            do
                ssh -i "~/raaghav.pem" ubuntu@$line "cd skip/cmake/build; rm -rf ./results/"
            done
            
            #Sleep before next iteration
            echo "Finished experiment with #c = $repC, #s = $s, itr = $witr, LB = $lb and WL = $repW"
            sleep 10
        
        done
    done
done

#For each workload
for wl in ${workloads[@]};
    do
    cp ../../../ycsb_workload/ycsb_run_2m_${wl}read.txt ./ycsb_run.txt
    #For each client count
    for c in ${client_counts[@]};
    do
        #Update parameters file
        sed -i "10s/.*/$c/" ../../parameters

        for line in $(cat ../../server_list)
        do
            ssh -i "~/raaghav.pem" ubuntu@$line "sed -i \"10s/.*/$c/\" ~/skip/parameters"
        done
        

        #For each server count
        for s in ${server_counts[@]};
        do

            # For each LB value
            for lb in ${lbvals[@]};
            do
                #Update parameters file
                sed -i "15s/.*/$lb/" ../../parameters

                for line in $(cat ../../server_list)
                do
                    ssh -i "~/raaghav.pem" ubuntu@$line "sed -i \"15s/.*/$lb/\" ~/skip/parameters"
                done
                
                for itr in $(seq 1 "$1");
                do
                    echo "Starting experiment with #c = $c, #s = $s, itr = $itr, LB = $lb and WL = $wl"

                    #Start servers
                    let "sId = 0"
                    for line in $(cat ../../server_list)
                    do
                    ssh -i "~/raaghav.pem" ubuntu@$line "ulimit -n 99999; cd skip/cmake/build; ./exp_server.sh $c $s $lb $itr $wl $sId" > server${sId}Launch.log &
                    let "sId = $sId + 1"
                    done
                    wait

                    #Start Clients

                    ./exp_client.sh $c $s $lb $itr $wl
                    #Kill servers
                    sleep 5

                    for line in $(cat ../../server_list)
                    do
                        ssh -i "~/raaghav.pem" ubuntu@$line "cd skip/cmake/build; ./kill_servers.sh $c $s $lb $itr $wl"
                    done

                    # ./kill_servers.sh $c $s $lb $itr

                    #Move results

                    sleep 5

                    tar -zcf results_${c}_${s}_${lb}_${itr}_${wl}_clients.tar.gz ./results/

                    for line in $(cat ../../server_list)
                    do
                        ssh -i "~/raaghav.pem" ubuntu@$line "cd skip/cmake/build; tar -zcf results_${c}_${s}_${lb}_${itr}_${wl}_clients.tar.gz ./results/"
                    done

                    rm -rf ./results/

                    for line in $(cat ../../server_list)
                    do
                        ssh -i "~/raaghav.pem" ubuntu@$line "cd skip/cmake/build; rm -rf ./results/"
                    done
                    
                    #Sleep before next iteration
                    echo "Finished experiment with #c = $c, #s = $s, itr = $itr, LB = $lb and WL = $wl"
                    sleep 10
                done
            done
        done
    done
done