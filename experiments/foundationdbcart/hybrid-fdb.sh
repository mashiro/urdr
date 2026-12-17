#!/bin/bash
# Sourced inside the isolated FDB container or the local comparison.
host=${HYBRID_FDB_HOST:-127.0.0.1}
echo trial:first@"${host}:4500" >/tmp/fdb.cluster
args=()
if [[ $HYBRID_ROLES == 1 ]]; then args=(-c storage); fi
if [[ $FDB_WHOLE_KEY == 1 ]]; then args+=(--knob_rocksdb_bloom_whole_key_filtering 1); fi
fdbserver "${args[@]}" -C /tmp/fdb.cluster -p "${host}:4500" -i 0000000000000001 \
  -d /tmp/data -L /tmp -m 2GiB -M 256MB --cache-memory 128MiB --knob_storage_commit_interval 0.09 &
export FDB_PID=$!
if [[ $HYBRID_ROLES == 1 ]]; then
  fdbserver -C /tmp/fdb.cluster -p "${host}:4501" -i 0000000000000001 -c transaction \
    -d /tmp/txn -L /tmp -m 1500MiB -M 256MB --cache-memory 128MiB --knob_storage_commit_interval 0.09 &
  export TXN_PID=$!
fi
