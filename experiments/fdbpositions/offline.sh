#!/bin/bash
# Run from this directory. The output directory is private to this trial.
set -euo pipefail
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOWORK=off
mkdir -p .local
out="$PWD/.local"
binding=github.com/apple/foundationdb/bindings/go
version=v0.0.0-20260924201714-3ce230b69616
test -d "$(go env GOMODCACHE)/$binding@$version"
cp ../../go.mod "$out/trial.mod"
cp ../../go.sum "$out/trial.sum"
go mod edit -modfile="$out/trial.mod" -require="$binding@$version"
printf '%s\n' \
  "$binding $version h1:MsuFFr1aXjGvAdMWdyHZ94MCDDDvDM/6ImGGxgOwvUE=" \
  "$binding $version/go.mod h1:OMVSB21p9+xQUIqlGizHPZfjK+SHws1ht+ZytVDoz9U=" >> "$out/trial.sum"
printf '{"Replace":{"%s/_trial/fdb.go":"%s/_driver/fdb.go"}}\n' "$PWD" "$PWD" > "$out/overlay.json"
args=(-mod=readonly -modfile="$out/trial.mod" -overlay="$out/overlay.json")
case "$1" in
  list) go list "${args[@]}" -f '{{.GoFiles}} {{.Imports}}' ./_trial ;;
  build) go build -p=1 "${args[@]}" -o "$out/positions" ./_trial ;;
  probe) go test -p=1 "${args[@]}" -tags=fdbnative -c -o "$out/probe" ./_trial ;;
  *) exit 2 ;;
esac
