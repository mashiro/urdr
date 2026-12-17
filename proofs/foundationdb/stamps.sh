#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
mkdir -p scratch/tuple
printf 'package tuple\ntype Versionstamp struct { TransactionVersion [10]byte; UserVersion uint16 }\n' >scratch/tuple/tuple.go
d=experiments/foundationdbcart/_dense
cp "$d/head_cache.go" "$d/decision_index.go" scratch/
{
 cat proofs/foundationdb/stamps_test.go.txt
 sed -n '20,31p;109,122p' "$d/batch.go"
 sed -n '38,57p' "$d/stamped.go"
 sed -n '19,30p;58,82p' "$d/hybrid.go"
} >scratch/stamps_test.go
go test -mod=readonly -count=1 -v scratch/stamps_test.go scratch/head_cache.go scratch/decision_index.go
