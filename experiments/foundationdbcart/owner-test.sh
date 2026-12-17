#!/bin/bash
# Compile the dense package against a local transaction double and real tuple codec.
set -euo pipefail
cd "$(dirname "$0")"
export GOTOOLCHAIN=local GOPROXY=off GONOPROXY=none GOSUMDB=off GOWORK=off GOTELEMETRY=off GOVCS='*:off' GOFLAGS=-mod=readonly
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mod=github.com/apple/foundationdb/bindings/go
version=v0.0.0-20260924201714-3ce230b69616
src="$(go env GOMODCACHE)/$mod@$version"
cp ../../go.{mod,sum} "$tmp/"
mkdir -p "$tmp/binding/src/fdb/tuple"
cp "$src/go.mod" "$tmp/binding/"
cp "$src/src/fdb/tuple/tuple.go" "$tmp/binding/src/fdb/tuple/"
cp _ownerfake/fdb.go "$tmp/binding/src/fdb/"
go mod edit -modfile="$tmp/go.mod" -require="$mod@$version" -replace="$mod=$tmp/binding"
go test -modfile="$tmp/go.mod" -tags ownerfake -run '^TestOwner' -count=1 "$@" ./_dense
python3 -B -c 'from read_contract import overlay, Path; import sys; overlay(Path(sys.argv[1]))' "$tmp"
go test -modfile="$tmp/go.mod" -tags ownerfake,readcontract,ownernative \
  -overlay="$tmp/overlay.json" -run '^TestOwner' -skip '^TestOwnerNative$' -count=1 "$@" ./_dense
# Run the same grant tests with test-only history markers.
python3 -IB boundary_cost.py "$tmp"
go test -modfile="$tmp/go.mod" -tags ownerfake,boundarycost \
  -overlay="$tmp/cost.json" -run '^TestOwner(Move|BoundaryCost)' -count=1 "$@" ./_dense

# Opt into ordered predecessor windows only in the offline Pull comparison.
python3 -IB -c '
import json, sys
from pathlib import Path
tmp = Path(sys.argv[1])
src = Path("_dense/delivery.go").resolve()
dst = tmp / "pipeline.go"
call = "g.movePage(tx, records)"
text = src.read_text()
if text.count(call) != 1:
    raise ValueError(call)
dst.write_text(text.replace(call, "g.pipelinePage(tx, records)"))
(tmp / "pipeline.json").write_text(json.dumps({"Replace": {str(src): str(dst)}}))
' "$tmp"
go test -modfile="$tmp/go.mod" -tags ownerfake,boundarypipeline \
  -overlay="$tmp/pipeline.json" -run '^TestOwner(Move|Pipeline)' -count=1 "$@" ./_dense
