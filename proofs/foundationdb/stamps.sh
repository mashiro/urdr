#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
mkdir -p scratch/tuple
printf 'package tuple\ntype Versionstamp struct { TransactionVersion [10]byte; UserVersion uint16 }\n' >scratch/tuple/tuple.go
d=store/foundationdb
for name in decision_index; do
 sed '/^\/\/go:build/d;s/package foundationdb/package main/' "$d/$name.go" >"scratch/$name.go"
done
{
 cat proofs/foundationdb/stamps_test.go.txt
 sed -n '/^const deletedHead /p' "$d/delete.go"
 sed -n '/^type streamMessage interface/,/^}/p; /^func streamRef(/,/^}/p; /^type answer struct/,/^}/p; /^type job struct/,/^}/p; /^func width(/,/^}/p' "$d/batch.go"
 sed -n '/^func (g .* token(/,/^}/p; /^func (g .* stamp(/,/^}/p; /^func decodeStamp(/,/^}/p' "$d/stamped.go"
 sed -n '/^const entryBytes/p; /^func (g .* blockEnd(/,/^}/p; /^func (g .* blockPositions(/,/^}/p' "$d/hybrid.go"
} >scratch/stamps_test.go
go test -mod=readonly -count=1 -v scratch/stamps_test.go scratch/decision_index.go
