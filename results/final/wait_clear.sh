#!/bin/bash
# Gate before each experiment: no other process above 50 % of one CPU (top, 2 samples of 3 s, own pid excluded) and at least
# 4 GB available. Waits while not clear, printing a status line every 15 min. Prints CLEAR when it may start.
t0=$(date +%s); last=-1
while true; do
  busy=$(top -b -n 2 -d 3 | awk '/^top -/ {s++} s == 2 && $1 ~ /^[0-9]+$/ && $9 + 0 > 50 {print $1":"$12":"$9"%"}' | tr '\n' ' ')
  avail=$(awk '/MemAvailable/ {printf "%d", $2 / 1024}' /proc/meminfo)
  if [ -z "$busy" ] && [ "$avail" -ge 4096 ]; then echo "CLEAR $(date +%T) avail ${avail} MB"; exit 0; fi
  m=$(( ($(date +%s) - t0) / 900 )); [ $m -ne $last ] && { echo "WAIT $(date +%T) busy [$busy] avail ${avail} MB"; last=$m; }
  sleep 30
done
