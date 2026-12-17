"""Private local build and functional test. Run under lock.py after admission."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

import read_contract
from read_rpc import bindings, edit, here, root, transport
from rotation import read, watch

image = "urdr-fdb748"
module = "github.com/apple/foundationdb/bindings/go"
version = "v0.0.0-20260924201714-3ce230b69616"


def prepare(tmp, extra=()):
    bindings(tmp)
    overlay = read_contract.overlay(tmp)
    gateway = tmp / "gateway.go"
    gateway.write_text(edit(gateway.read_text(), "srv := connect.NewServer()", """srv := connect.NewServer()
    if owner, ok := g.(*gateway); ok {
        return privateHandler(srv, owner, owner.readBoth, connecthttp.WithReadMaxBytes(1<<20))
    }"""))
    paths = json.loads(overlay.read_text())["Replace"]
    for src in (tmp / "rpc.go", transport / "native.go", transport / "native_test.go", transport / "native_fdb_test.go", *extra):
        paths[str(here / "_dense" / src.name)] = str(src)
    # Docker sees the same tree at /repo, including the temporary bindings.
    def local(path):
        return str(Path("/repo") / Path(path).relative_to(root))
    overlay.write_text(json.dumps({"Replace": {local(k): local(v) for k, v in paths.items()}}))
    (tmp / "mod").mkdir()
    for name in ("go.mod", "go.sum"):
        (tmp / "mod" / name).write_bytes((root / name).read_bytes())
    read("go", "mod", "edit", f"-modfile={tmp}/mod/go.mod", f"-require={module}@{version}",
         f"-replace={module}=/go/pkg/mod/{module}@{version}")


def guard(cid):
    host = int(read("df", "-Pk", ".").splitlines()[1].split()[3])
    free = int(read("memory_pressure", "-Q").split()[-1].rstrip("%"))
    vm = read("docker", "exec", cid, "bash", "-ec",
              "grep MemAvailable /proc/meminfo; grep '^full ' /proc/pressure/memory; df -Pk /").splitlines()
    avail = int(vm[0].split()[1])
    psi = float(vm[1].split()[1].split("=")[1])
    disk = int(vm[-1].split()[3])
    print("guard", host, free, avail, psi, disk, flush=True)
    if min(host, disk) < 13631488 or free < 15 or avail < 1048576 or not 0 <= psi < 5:
        raise SystemExit("GUARD")


script = """
pkg=./experiments/foundationdbcart/_dense
args=(-p=1 -mod=readonly -modfile=/out/mod/go.mod -overlay=/out/overlay.json -tags=readcontract)
go build "${args[@]}" -o /out/gateway "$pkg"
go test "${args[@]}" -c -o /out/test "$pkg"
echo native:trial@127.0.0.1:4500 >/tmp/fdb.cluster
fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 -i 0000000000000001 \
  -d /data -L /tmp -m 960MiB -M 128MB --cache-memory 128MiB &
sleep 2
fdbcli -C /tmp/fdb.cluster --timeout 15 --exec "configure new single ssd"
/out/test -test.run '^TestNativeReads$' -test.v -test.timeout=60s
"""


def main(extra=(), trial=script):
    if not Path(os.environ["LOAD_LOCK"]).is_file():
        raise SystemExit("missing shared lock")
    if not os.environ.get("DOCKER_HOST", "").startswith("unix://") or os.environ.get("DOCKER_CONTEXT"):
        raise SystemExit("select the local Docker socket")
    if not read("docker", "image", "inspect", image, "--format", "{{.Id}}").startswith("sha256:b2c50fa27daf"):
        raise SystemExit("unexpected image")
    cache = Path(read("go", "env", "GOMODCACHE"))
    if not (cache / f"{module}@{version}/go.mod").is_file():
        raise SystemExit("missing cached binding")
    env = dict(GOPROXY="off", GONOPROXY="none", GOSUMDB="off", GOTOOLCHAIN="local",
               GOTELEMETRY="off", GOWORK="off", GOMAXPROCS="2", BUF_DISABLE_VERSION_CHECK="1")
    os.environ.update(env)
    watch()
    with tempfile.TemporaryDirectory(dir=here) as directory:
        tmp = Path(directory)
        cid = read("docker", "run", "--pull=never", "--network=none", "--init", "-d",
                   "--memory=2g", "--cpus=2", "-v", f"{root}:/repo:ro", "-v", f"{tmp}:/out",
                   "-v", f"{cache}:/go/pkg/mod:ro", "-w", "/repo", "-e", "GOCACHE=/out/cache",
                   *(arg for key in env for arg in ("-e", key)), image, "sleep", "360")
        try:
            guard(cid)
            prepare(tmp, extra)
            guard(cid)
            proc = subprocess.Popen(["docker", "exec", cid, "bash", "-ec", trial])
            previous = time.monotonic()
            while proc.poll() is None:
                try:
                    proc.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    pass
                guard(cid)
                now = time.monotonic()
                if now - previous > 4:
                    raise SystemExit("monitor gap")
                previous = now
            if proc.returncode:
                raise SystemExit(proc.returncode)
        finally:
            subprocess.run(["docker", "rm", "-fv", cid], check=True)


if __name__ == "__main__":
    main()
