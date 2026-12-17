"""Build a private Go overlay. Never write to the module root."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

here = Path(__file__).resolve().parent
root = here.parents[1]


def edit(src, old, new):
    if src.count(old) != 1:
        raise ValueError(old)
    return src.replace(old, new)


def overlay(tmp):
    client = root / "cluster_client.go"
    src = edit(client.read_text(), "type remoteClient struct {", """type remoteClient struct {
    mode string
    combined denseCombined""")
    src = edit(src, "s.app.remote.ReadHistory(ctx, v1.ReadHistoryRequest_builder{StreamId: id, AfterVersion: version, ThroughVersion: through}.Build())",
               "s.app.remote.denseHistory(ctx, ref, version, through)")
    src = edit(src, "lookup, err := c.app.remote.LookupDecision(ctx, req)",
               "var lookup *v1.LookupDecisionResponse\nvar err error\nlookup, foldCtx, err = c.app.remote.denseLookup(ctx, refs[0], req, c.load == nil && expected == 0)")
    (tmp / client.name).write_text(src)
    # Share the exact dense history bounds, keys and record validation.
    gateway = here / "_dense/gateway.go"
    (tmp / gateway.name).write_text(gateway.read_text())
    subprocess.run(["gofmt", "-w", tmp / client.name, tmp / gateway.name], check=True)
    path = tmp / "overlay.json"
    path.write_text(json.dumps({"Replace": {
        str(gateway): str(tmp / gateway.name),
        str(client): str(tmp / client.name),
        str(root / "dense_reads.go"): str(here / "_read/client.go"),
    }}))
    return path


def test(tmp, prepare=None):
    # Reuse the actual dense command, messages and lost-reply double.
    app = (here / "_dense/app_test.go").read_text()
    helpers = app[app.index("type cart "):app.index("func start(")]
    helpers = edit(helpers, "capacityClient(url)", "url, nil")
    imports = ("context", "fmt", "sync/atomic", "connectrpc.com/connect/v2",
               "github.com/mashiro/urdr", "github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect")
    src = 'package main\nimport (\n' + ''.join(f'"{p}"\n' for p in imports)
    src += '''v "github.com/mashiro/urdr/gen/urdr/v1"
load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)
''' + helpers
    (tmp / "app_test.go").write_text(src)
    files = ["app_test.go", "read.go", "read_contract_test.go"]
    for name in files[1:]:
        (tmp / name).write_bytes((here / "_dense" / name).read_bytes())
    if prepare:
        files.extend(prepare(tmp))
    subprocess.run(["go", "test", "-p", "1", "-mod=readonly", "-tags=readcontract",
                    "-timeout=15s", "-overlay", str(overlay(tmp)), *sys.argv[1:],
                    *(str(tmp / name) for name in files)], cwd=here, check=True,
                   env=dict(os.environ, GOPROXY="off", GOSUMDB="off",
                            GOTOOLCHAIN="local", GOWORK="off", GOMAXPROCS="2"))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(dir=here) as directory:
        test(Path(directory))
