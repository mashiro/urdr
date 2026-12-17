#!/bin/sh
# Run in a disposable Linux container with CPU 0 available.
set -eu
gcc -O2 -Wall -Werror raw/leader-sample.c -o /tmp/sample
sleep 10 & idle=$!
taskset -c 0 yes >/dev/null & one=$!
taskset -c 0 yes >/dev/null & two=$!
trap 'kill "$idle" "$one" "$two" 2>/dev/null || true' EXIT
/tmp/sample "$idle" "$one" | head -100 >/tmp/samples
awk '
    NR==1 {u=$7; w=$8; i=$3}
    NF!=13 || $6!="S" || $1<=p {exit 1}
    {p=$1}
    END {if(NR!=100 || $7-u<100000000 || $8-w<100000000 || $3-i>10000000)exit 1}
' /tmp/samples
if /tmp/sample "$idle" 99999999; then exit 1; fi
