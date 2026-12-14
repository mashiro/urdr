#!/usr/bin/env bash
# SkyPilot runs setup and run in separate shells in the same fresh workdir.
set -euo pipefail
umask 077
export LOAD_OUTPUT="$HOME/urdr-results"
# Give this job its own supervisor, socket, logs, config, tools and state.
export HOME="$PWD/.home" PATH="$PWD/.tools:$PATH"
unset XDG_CONFIG_HOME XDG_STATE_HOME XDG_DATA_HOME XDG_RUNTIME_DIR XDG_CACHE_HOME
unset "${!PITCHFORK_@}"
for key in "${!MISE_@}"; do
    if [[ $key != MISE_OFFLINE ]]; then unset "$key"; fi
done
export MISE_EXPERIMENTAL=1 PITCHFORK_STOP_TIMEOUT=40s
case "$1" in
    setup)
        unset PGPASSWORD
        mkdir "$HOME"
        env -i HOME="$HOME" PATH="$PATH" bash install.sh
        if [[ -n ${HOST_OTLP:-} ]]; then
            env -i HOME="$HOME" PATH="$PATH" bash collector.sh
            # A dependency must be in the same table as the run command.
            case "$LOAD_ROLE" in
                app|db) echo 'depends = ["collector"]' >> mise.toml ;;
            esac
            cat collector.toml >> mise.toml
            if [[ $LOAD_ROLE == otelop ]]; then
                echo 'depends = ["otelop"]' >> mise.toml
            fi
        fi
        mise trust
        mise install
        if [[ $LOAD_ROLE == otelop ]]; then
            mise exec -- otelop --version
            python3 -c 'from cryptography.hazmat.primitives.ciphers.aead import AESGCM'
        fi
        ;;
    run)
        export MISE_OFFLINE=1
        mise trust
        exec mise exec -- python3 node.py
        ;;
    logs)
        export MISE_OFFLINE=1
        exec mise daemons logs "${2:?expected a daemon name}" -n 50
        ;;
    *) exit 2 ;;
esac
