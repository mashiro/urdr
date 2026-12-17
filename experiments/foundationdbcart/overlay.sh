#!/bin/bash
# Generate the trial protocol and client in the private build directory.
# Go sees both replacements only inside the trial's Docker builds.
set -euo pipefail
dir=$1
mkdir -p "$dir/proto/urdr/v1"
cp ../../proto/urdr/v1/cluster.proto "$dir/proto/urdr/v1/"
cp ../../cluster_client.go "$dir/"
patch -l -s -d "$dir" -p0 <command.patch
buf generate "$dir/proto" --template '{"version":"v2","plugins":[{"local":["go","tool","protoc-gen-go"],"out":".","opt":["module=github.com/mashiro/urdr","default_api_level=API_OPAQUE"]}]}' -o "$dir"
cat >"$dir/overlay.json" <<'JSON'
{
  "Replace": {
    "/repo/cluster_client.go": "/out/cluster_client.go",
    "/repo/gen/urdr/v1/cluster.pb.go": "/out/gen/urdr/v1/cluster.pb.go"
  }
}
JSON
