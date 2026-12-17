#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
: "${TLA_JAR:=$PWD/proofs/consistency/tla2tools.jar}"
case "$TLA_JAR" in /*) ;; *) TLA_JAR=$PWD/$TLA_JAR ;; esac
export TLA_JAR GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
expected=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
printf '%s  %s\n' "$expected" "$TLA_JAR" | shasum -a 256 -c -

out=$(mktemp -d "${TMPDIR:-/tmp}/urdr-proofs.XXXXXXXX")
echo "Run directory: $out"
manifest=proofs/inputs.sha256
verify() {
  shasum -a 256 -c "$manifest" > "$out/$1" || {
    grep -v ': OK$' "$out/$1" >&2
    exit 1
  }
}
verify before
cut -c 67- "$manifest" | tar cf "$out/source.tar" -T -
tar xf "$out/source.tar" -C "$out"
for area in consistency consistency/read commands handoff subscriber foundationdb integration; do
  dir=proofs/$area
  mkdir -p "$out/$dir"
  for file in "$dir"/*.cfg "$dir"/*.tla "$dir"/*.go.txt "$dir"/*.sh; do
    if [ -f "$file" ]; then cp "$file" "$out/$dir/"; fi
  done
done
cp "$manifest" "$out/proofs/"
cp proofs/integration/overlay.json proofs/integration/cases "$out/proofs/integration/"
verify after
goroot=$(go env GOROOT)
export PATH="$goroot/bin:$PATH"
cd "$out"
verify copied
run() {
  log=$1
  shift
  "$@" >"$log" 2>&1 || { cat "$log"; exit 1; }
  cat "$log"
}
run paths.log go test -mod=readonly -overlay=proofs/integration/overlay.json -count=1 -run '^TestProof' -v .
for name in Race Move LostReply Delivery Empty Read CachedConversion; do
  grep -q "^--- PASS: TestProof$name " paths.log
done
run stamps.log sh proofs/foundationdb/stamps.sh
run cursor.log sh proofs/subscriber/cursor.sh
sh proofs/integration/tlc.sh
verify final
