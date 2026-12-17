#!/bin/bash
set -euo pipefail
mkdir -p .local/amd
for rev in cf21140 f7bcf80; do
  dir=$(mktemp -d "$PWD/.local/build-XXXXXXXX")
  git -C ../.. archive "$rev" | tar -x -C "$dir"
  dest="$dir/experiments/foundationdbcart"
  cp _probe/spot.go "$dest/_trial/"
  python3 - "$dest/_trial/main.go" <<'PY'
import sys
from pathlib import Path

file = Path(sys.argv[1])
src = file.read_text()
for handler in ("handler", "app.Handler(h)"):
    old = f"http.ListenAndServe(addr, {handler})"
    assert src.count(old) == 1
    src = src.replace(old, f"http.ListenAndServe(addr, monitored({handler}))")
file.write_text(src)
PY
  (cd "$dest"; bash build.sh; bash spot-build.sh)
  cp "$dest/.local/amd/cart" ".local/amd/$rev"
  cp "$dest/.local/cart" ".local/$rev"
  shasum -a 256 ".local/amd/$rev"
done
