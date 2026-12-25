#!/usr/bin/env bash
# Copy out of the shared cache before verification. Concurrent installers
# may replace an entry, but never run or extract it from the shared path.
fdb_download() {
    local url=$1 sha=$2 dest=$3 cache=${URDR_FDB_CACHE:-} tmp
    if [[ -n $cache && -f $cache/$sha ]] && cp "$cache/$sha" "$dest" &&
        echo "$sha  $dest" | sha256sum -c --status -; then
        echo "Verified cached ${url##*/}"
        return 0
    fi
    curl -fsSL --retry 3 --max-time 120 "$url" -o "$dest"
    echo "$sha  $dest" | sha256sum -c -
    if [[ -n $cache ]]; then
        mkdir -p "$cache"
        tmp=$(mktemp "$cache/download.XXXXXXXX")
        cp "$dest" "$tmp"
        mv -f "$tmp" "$cache/$sha"
    fi
}
