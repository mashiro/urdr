#!/bin/bash
# Three distinct FDB localities on an isolated bridge. The caller
# registers every container for cleanup before publishing the cluster.
start_quorum() {
  local rank id addr bridge=$1 directory=$2
  local addresses=() limit=1280m
  if [[ $3 == 2 ]]; then limit=800m; fi
  for rank in 1 2 3; do
    id=$(docker run --rm -d --network "$bridge" --pull=never --memory="$limit" --cpus=1.25 \
      -v "$directory:/out:ro" -w /tmp -e RANK="$rank" urdr-fdb748 timeout 660 bash -ec '
      until [[ -s /out/cluster ]]; do sleep 0.05; done
      cp /out/cluster /tmp/fdb.cluster
      host=$(hostname -i)
      for port in 4500 4501; do
        role=transaction
        if [[ $port == 4501 ]]; then role=storage; fi
        fdbserver -C /tmp/fdb.cluster -p "$host:$port" -i "$(printf %016x "$RANK")" \
          -c "$role" -d "/tmp/$role" -L /tmp -m 2GiB -M 256MB --cache-memory 128MiB \
          --knob_storage_commit_interval 0.09 --knob_min_shard_bytes=1000000 \
          --knob_max_shard_bytes=4000000 --knob_shard_bytes_per_sqrt_bytes=30 &
      done
      wait -n')
    peers+=("$id")
    addr=$(docker exec "$id" hostname -i)
    [[ $addr =~ ^[0-9.]+$ ]] || return 1
    addresses+=("$addr:4500")
  done
  local IFS=,
  echo "trial:first@${addresses[*]}" >"$directory/new-cluster"
  mv "$directory/new-cluster" "$directory/cluster"
}
