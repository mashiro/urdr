#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
mkdir -p scratch
{
 cat proofs/subscriber/cursor_test.go.txt
 sed -n '/^const readShardAfterSQL = /,/LIMIT [$]3/p; /^func scanRecords(/,/^}/p; /^func (s [*]Store) ReadAfter(/,/^}/p' store/postgres/followers.go
 sed -n '/^func scanRecord(/,/^}/p' store/postgres/events.go
} > scratch/cursor_test.go
go test -mod=readonly -count=1 -v scratch/cursor_test.go
