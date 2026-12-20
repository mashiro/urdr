#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
mkdir -p scratch
{
 cat proofs/subscriber/cursor_test.go.txt
 sed -n '41,47p;62,160p' store/postgres/followers.go
 sed -n '206,230p' store/postgres/events.go
} > scratch/cursor_test.go
go test -mod=readonly -count=1 -v scratch/cursor_test.go
