"""Run exactly one local dense system arm with offline dependencies."""
import argparse
import fcntl
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
from contextlib import ExitStack

from rotation import read, watch

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
IMAGE = "urdr-fdb748"
SQL = "postgres:19.0"
MODULE = "github.com/apple/foundationdb/bindings/go"
VERSION = "v0.0.0-20260924201714-3ce230b69616"
ARMS = ("base", "apps", "gateways", "kill-gateway", "kill-fdb")
ENV = dict(GOPROXY="off", GONOPROXY="none", GOSUMDB="off", GOTOOLCHAIN="local",
           GOWORK="off", GOMAXPROCS="2", GOTELEMETRY="off", OTEL_SDK_DISABLED="true")

SAMPLE = """
grep MemAvailable /proc/meminfo
grep '^full ' /proc/pressure/memory
df -Pk / | tail -1
cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/io.stat
for p in /proc/[0-9]*; do
  case "$(cat "$p/comm" 2>/dev/null)" in
    gateway|fdbserver|systemtest)
      cat "$p/stat" "$p/io" 2>/dev/null || true;;
  esac
done
"""
BUILD = """
pkg=./experiments/foundationdbcart/_dense
flags=(-modfile=/out/go.mod -mod=readonly -p=1)
go build "${flags[@]}" -o /out/gateway "$pkg"
go test "${flags[@]}" -tags=densesystem -c -o /out/systemtest "$pkg"
"""
EXECUTE = """
exec /out/systemtest -test.v -test.timeout=110s -test.run '^TestDenseSystem$'
"""


TRIAL = BUILD + EXECUTE
STANDARD = (2048, 512)
MEMORY = """
echo memory.current $(cat /sys/fs/cgroup/memory.current)
echo memory.peak $(cat /sys/fs/cgroup/memory.peak)
echo memory.max $(cat /sys/fs/cgroup/memory.max)
cat /sys/fs/cgroup/memory.events
"""


def phases(arm, split):
    if not split:
        return (STANDARD,)
    if arm not in ("base", "kill-gateway"):
        raise ValueError("split mode supports only base and kill-gateway")
    return ((2048, 0), (1536, 512))


def check_oom(text):
    events = dict(line.split() for line in text.splitlines()
                  if line.startswith(("oom ", "oom_kill ")))
    if events != {"oom": "0", "oom_kill": "0"}:
        raise SystemExit("OOM or missing memory events")


def budget(host, free, available, psi, disk, initial, limits=STANDARD):
    floor = 15 if initial else 13
    reserve = sum(limits) + 1024 if initial else 1024
    if (min(host, disk) < floor * 1024**2 or available < reserve * 1024
            or free < 15 or not 0 <= psi < 5 or initial and psi >= 1):
        raise SystemExit("resource stop")


def sample(cid, pg=None, initial=False, limits=STANDARD):
    extra = MEMORY if limits != STANDARD else ""
    host = shutil.disk_usage(HERE).free // 1024
    free = int(read("memory_pressure", "-Q").split()[-1].rstrip("%"))
    lines = read("docker", "exec", cid, "bash", "-ec", SAMPLE + extra).splitlines()
    print("SAMPLE", time.time(), host, free, *lines, sep="\n", flush=True)
    budget(host, free, int(lines[0].split()[1]), float(lines[1].split()[1].split("=")[1]),
           int(lines[2].split()[3]), initial, limits)
    if extra:
        check_oom("\n".join(lines))
    if pg:
        sql = read("docker", "exec", pg, "sh", "-ec",
                   "cat /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/io.stat\n" + extra)
        print("SQL", sql, flush=True)
        if extra:
            check_oom(sql)


def container(stack, socket, memory, cpus, *args):
    mount = ("-v", socket + ":/var/run/postgresql") if socket else ()
    cid = read("docker", "run", "--pull=never", "--network=none", "--init", "-d",
               "--memory", memory, "--cpus", cpus, *mount, *args)
    stack.callback(subprocess.run, ["docker", "rm", "-fv", cid], check=True)
    print("CONTAINER", cid, flush=True)
    return cid


def run(arm, split=False):
    os.chdir(HERE)
    os.environ.update(ENV)
    os.environ.pop("DOCKER_CONTEXT", None)
    sock = Path.home() / ".docker/run/docker.sock"
    if not sock.is_socket():
        raise SystemExit("local Docker socket unavailable")
    os.environ["DOCKER_HOST"] = "unix://" + str(sock)
    lock = Path(os.environ["LOAD_LOCK"])
    if not lock.is_file():
        raise SystemExit("existing host lock required")
    with lock.open("r+") as handle, ExitStack() as stack:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if shutil.disk_usage(HERE).free < 15 * 1024**3:
            raise SystemExit("insufficient host scratch")
        for image, prefix in ((IMAGE, "b2c50fa27daf"), (SQL, "4ea94de574c1")):
            if not read("docker", "image", "inspect", image, "--format", "{{.Id}}").startswith("sha256:" + prefix):
                raise SystemExit("unexpected image")
        cache = Path(read("go", "env", "GOMODCACHE"))
        binding = f"{MODULE}@{VERSION}"
        if not (cache / binding / "go.mod").is_file():
            raise SystemExit("missing cached binding")
        out = Path(stack.enter_context(tempfile.TemporaryDirectory(dir=HERE)))
        for file in ("go.mod", "go.sum"):
            shutil.copyfile(ROOT / file, out / file)
        read("go", "mod", "edit", f"-modfile={out}/go.mod", f"-require={binding}",
             f"-replace={MODULE}=/go/pkg/mod/{binding}")
        if split:
            split_smoke(arm, cache, out)
        else:
            watch()
            stage(stack, STANDARD, arm, cache, out)


def split_smoke(arm, cache, out):
    for limits in phases(arm, True):
        print("PHASE", arm, limits, "MiB plus 1024 MiB reserve", flush=True)
        watch()
        with ExitStack() as stack:
            stage(stack, limits, arm, cache, out)


def stage(stack, limits, arm, cache, out):
    workload, sql = limits
    socket = None
    if sql:
        socket = read("docker", "volume", "create")
        stack.callback(subprocess.run, ["docker", "volume", "rm", socket], check=True)

    def swap(mib):
        return () if limits == STANDARD else ("--memory-swap", f"{mib}m")

    if limits == STANDARD or not sql:
        mounts = ("-v", f"{ROOT}:/repo:ro", "-v", f"{cache}:/go/pkg/mod:ro",
                  "-v", f"{out}:/out", "-w", "/repo", "-e", "GOCACHE=/out/cache")
        script = TRIAL if sql else BUILD
    else:
        mounts = ("-v", f"{out}:/out:ro")
        script = EXECUTE
    cid = container(stack, socket, f"{workload}m", "2", *swap(workload), *mounts,
                    "-e", "SYSTEM_ARM=" + arm, *(x for key in ENV for x in ("-e", key)),
                    IMAGE, "sleep", "420")
    previous = time.monotonic()
    sample(cid, initial=True, limits=limits)
    pg = None
    if sql:
        pg = container(stack, socket, f"{sql}m", "1", *swap(sql),
                       "-e", "POSTGRES_HOST_AUTH_METHOD=trust", SQL)

    def check():
        nonlocal previous
        sample(cid, pg, limits=limits)
        now = time.monotonic()
        if now - previous > 4:
            raise SystemExit("monitor gap")
        previous = now

    if pg:
        for _ in range(30):
            check()
            if not subprocess.run(["docker", "exec", pg, "pg_isready", "-h", "127.0.0.1",
                                   "-U", "postgres"], timeout=3).returncode:
                break
            time.sleep(1)
        else:
            raise SystemExit("SQL unavailable")
    proc = subprocess.Popen(["docker", "exec", cid, "bash", "-ec", script])
    try:
        while proc.poll() is None:
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass
            check()
        if proc.returncode:
            raise SystemExit(proc.returncode)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("arm", choices=ARMS)
    parser.add_argument("--split-smoke", action="store_true")
    args = parser.parse_args()
    run(args.arm, args.split_smoke)
