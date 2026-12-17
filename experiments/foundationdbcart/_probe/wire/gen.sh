#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../../../.."
path=experiments/foundationdbcart/_probe/wire/proto
buf generate --config "{\"version\":\"v2\",\"modules\":[{\"path\":\"proto\"},{\"path\":\"$path\"}]}" --path "$path/wire" --template '{
  "version": "v2",
  "plugins": [
    {"local":["go","tool","protoc-gen-go"],"out":".","opt":["module=github.com/mashiro/urdr","default_api_level=API_OPAQUE"]},
    {"local":["go","tool","protoc-gen-connect-go"],"out":".","opt":["module=github.com/mashiro/urdr"]}
  ]
}'
