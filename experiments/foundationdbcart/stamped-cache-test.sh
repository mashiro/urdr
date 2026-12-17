#!/bin/bash
# Exercise the storage command without Docker or a built test binary.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp "$(dirname "$0")/stamped.sh" "$tmp"
cd "$tmp"
mkdir -p .local/dense
touch .local/dense/systemtest-first
chmod +x .local/dense/systemtest-first

docker() {
  case $1 in
    run)
      if [[ $3 == -d ]]; then
        printf '%s\n' "$@" >pg-options
        echo pg
      else
        printf '%s\n' "$@" >options
        cat >body
      fi ;;
    stop) ;;
    *) exit 1 ;;
  esac
}
export -f docker
fdbserver() { printf '%s\n' "$@" >server-args; }
export FDB_SPLIT=1 FDB_WHOLE_KEY=0 FDB_ENGINE=ssd-rocksdb-v1
unset FDB_BLOCK_CACHE_MIB FDB_PG_SHARED_BUFFERS_MIB
bash stamped.sh direct-built
grep -qx 'shared_buffers=32MB' pg-options
grep -qx FDB_BLOCK_CACHE_MIB=1024 options || { echo "missing split cache bound"; exit 1; }
FDB_SPLIT=0 bash stamped.sh direct-built
grep -qx FDB_BLOCK_CACHE_MIB=0 options
FDB_ENGINE=ssd bash stamped.sh direct-built
grep -qx FDB_BLOCK_CACHE_MIB=0 options
for size in 0 1024; do
  FDB_BLOCK_CACHE_MIB=$size bash stamped.sh direct-built
  grep -qx "FDB_BLOCK_CACHE_MIB=$size" options
  grep -qx 'FDB_CACHE=512MiB' options
  sed -n '/^storage_args=()/,/^storage=\$!/p' body >storage
  FDB_CACHE=512MiB FDB_BLOCK_CACHE_MIB=$size source ./storage
  wait "$storage"
  grep -qx '512MiB' server-args
  if [[ $size == 0 ]]; then
    if grep -q rocksdb_block_cache_size server-args; then exit 1; fi
  else
    grep -A1 -- '--knob_rocksdb_block_cache_size' server-args | grep -qx '1073741824'
  fi
done
for size in -1 02 1mb '1+1'; do
  if FDB_BLOCK_CACHE_MIB=$size bash stamped.sh direct-built; then exit 1; fi
done
if FDB_ENGINE=ssd FDB_BLOCK_CACHE_MIB=1024 bash stamped.sh direct-built; then exit 1; fi

FDB_PG_SHARED_BUFFERS_MIB=256 bash stamped.sh direct-built
grep -qx 'shared_buffers=256MB' pg-options
grep -qx -- '--memory=900m' pg-options
for size in 0 -1 02 256MB '1+1'; do
  if FDB_PG_SHARED_BUFFERS_MIB=$size bash stamped.sh direct-built; then exit 1; fi
done
if FDB_SPLIT=0 FDB_PG_SHARED_BUFFERS_MIB=256 bash stamped.sh stamped-built; then exit 1; fi

FDB_BOUNDED_OFFER=320 bash stamped.sh direct-built
grep -qx FDB_BOUNDED_OFFER=320 options
if FDB_BOUNDED_OFFER=321 bash stamped.sh direct-built; then exit 1; fi
