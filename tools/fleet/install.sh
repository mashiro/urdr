#!/usr/bin/env bash
# Runs once as the unprivileged Ubuntu user in the private bundle directory.
set -euo pipefail
umask 077
if [[ -f collector.yaml ]]; then bash collector.sh; fi
if [[ -f fdb ]]; then
    url=https://github.com/apple/foundationdb/releases/download/7.4.8
    curl -fsSL --max-time 120 "$url/foundationdb-clients_7.4.8-1_amd64.deb" -o clients.deb
    curl -fsSL --max-time 120 "$url/fdbserver.x86_64" -o fdbserver
    echo 'ab61eba47af65c960ccf1aa0f317af1790bf1c601cbd3d6659237bdce8c69120  fdbserver' | sha256sum -c -
    echo '4a97efef549c583c3938266cfa71a17199421be5747c2cf0a4cca65b8e64fb63  clients.deb' | sha256sum -c -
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
