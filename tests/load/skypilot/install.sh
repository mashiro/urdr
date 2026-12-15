#!/usr/bin/env bash
# Install the Linux x86_64 job tools into the staged task's private PATH.
set -euo pipefail
mkdir -m 700 .tools
cd .tools
curl -fsSL --retry 3 --max-time 120 -o mise \
    https://github.com/jdx/mise/releases/download/v2026.12.6/mise-v2026.12.6-linux-x64
echo '78c52668fc94bc7e4b82a902f9a192f80296edd7a04990c4ff4da47d174ccdef  mise' | sha256sum -c -
chmod 700 mise
curl -fsSL --retry 3 --max-time 120 -o pitchfork.tar.gz \
    https://github.com/jdx/pitchfork/releases/download/v2.38.0/pitchfork-x86_64-unknown-linux-gnu.tar.gz
echo '96f88a8634b887f723d2d53f3abbb0cac56ac8690f886012b3ab2699d0aac8bc  pitchfork.tar.gz' | sha256sum -c -
tar xzf pitchfork.tar.gz pitchfork
rm pitchfork.tar.gz
./mise --version
./pitchfork --version
