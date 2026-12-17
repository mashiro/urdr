"""Offline private Connect bindings and #48 command overlay."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

from read_contract import edit, here, root, test

package = "github.com/mashiro/urdr/experiments/foundationdbcart"
transport = here / "_read/transport"


def bindings(tmp):
    source = tmp / "src"
    (source / "urdr/v1").mkdir(parents=True)
    (source / "urdr/v1/cluster.proto").write_bytes((root / "proto/urdr/v1/cluster.proto").read_bytes())
    private = f"{package}/{tmp.name}"
    schema = (transport / "read.proto.in").read_text()
    (source / "read.proto").write_text(edit(schema, package + "/_read", private))
    plugins = []
    for tool in ("protoc-gen-go", "protoc-gen-connect-go"):
        options = ["module=" + private]
        if tool == "protoc-gen-go":
            options.append("default_api_level=API_OPAQUE")
        plugins.append(dict(local=["go", "tool", tool], out=".", opt=options))
    (tmp / "buf.yaml").write_text("version: v2\nmodules:\n  - path: src\n")
    subprocess.run(["buf", "generate", "--path", "src/read.proto", "--template",
                    json.dumps(dict(version="v2", plugins=plugins))], cwd=tmp, check=True)
    src = (transport / "rpc.go").read_text()
    (tmp / "rpc.go").write_text(src.replace(package + "/_read/rpc", private + "/rpc"))


def prepare(tmp):
    bindings(tmp)
    for name in ("rpc_test.go", "native.go", "native_test.go"):
        (tmp / name).write_bytes((transport / name).read_bytes())
    contract = tmp / "read_contract_test.go"
    src = contract.read_text()
    src = edit(src, 'app := urdr.Connect("http://unused", nil)\n\turdr.DenseReads(app, client, mode, m.readBoth)',
               'app := rpcApp(m, client, mode)')
    # Measure only the final command of each table case. Preserve the
    # original assertions, including the exact logical work on parallel hits.
    start, end = src.index("func TestReads("), src.index("func TestLostAndPinnedRetry(")
    cases = edit(src[start:end], "decisions := 0", """w := newWire(m, m.readBoth)
                if mode == "parallel" { w.historyDone = make(chan struct{}, 1) }
                stream := urdr.NewStream[cart, *load.CartEvent](w.app(mode), "cart")
                decisions := 0""")
    cases = edit(cases, "m.stream(mode, m)", "stream")
    cases = edit(cases, "res, err := cmd.Execute", "w.reset()\nres, err := cmd.Execute")
    cases = edit(cases, "t.Log(m.counts)", "w.report(t, m.counts)")
    contract.write_text(src[:start] + cases + src[end:])
    gateway = (here / "_dense/gateway.go").read_text()
    helpers = [gateway.split("func " + name, 1)[1].split("\n", 1)[0]
               for name in ("valid", "invalid")]
    limit = next(line.strip() for line in gateway.splitlines() if line.strip().startswith("maxValue "))
    (tmp / "limits.go").write_text('package main\nimport "connectrpc.com/connect/v2"\nconst ' +
                                   limit + '\nfunc valid' + helpers[0] + '\nfunc invalid' + helpers[1] + '\n')
    return ["rpc.go", "rpc_test.go", "native.go", "native_test.go", "limits.go"]


if __name__ == "__main__":
    os.environ.update(GOPROXY="off", GOSUMDB="off", GOTOOLCHAIN="local", GOWORK="off",
                      GOMAXPROCS="2", BUF_DISABLE_VERSION_CHECK="1")
    with tempfile.TemporaryDirectory(dir=here) as directory:
        test(Path(directory), prepare)
