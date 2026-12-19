#!/usr/bin/env bash
# Runs once as the unprivileged Ubuntu user in the private bundle directory.
set -euo pipefail
umask 077
if [[ -f collector.yaml ]]; then bash collector.sh; fi
if [[ -f fdb ]]; then
    # shellcheck source=tools/fleet/fdb-release.sh
    . ./fdb-release.sh
    url=https://github.com/apple/foundationdb/releases/download/${fdb_version}
    curl -fsSL --retry 3 --retry-all-errors --max-time 120 "$url/foundationdb-clients_${fdb_version}-1_amd64.deb" -o clients.deb
    curl -fsSL --retry 3 --retry-all-errors --max-time 120 "$url/fdbserver.x86_64" -o fdbserver
    echo "$fdb_server_amd64  fdbserver" | sha256sum -c -
    echo "$fdb_client_amd64  clients.deb" | sha256sum -c -
    dpkg-deb -x clients.deb client
    chmod 700 fdbserver
fi
if [[ -f mise.toml ]]; then
    curl -fsSL --retry 3 --max-time 120 -o mise \
        https://github.com/jdx/mise/releases/download/v2026.12.6/mise-v2026.12.6-linux-x64
    echo '78c52668fc94bc7e4b82a902f9a192f80296edd7a04990c4ff4da47d174ccdef  mise' | sha256sum -c -
    chmod 700 mise
    ./mise trust
    ./mise install
fi
