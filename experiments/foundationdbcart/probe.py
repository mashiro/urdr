"""Add timings to a private source copy, then profile one fresh run (128 VUs by default)."""

import concurrent.futures
import shutil
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

import run as r
import tune


def build(src):
    shutil.copy("_probe/profile.go", src)
    for path in Path("_trial").glob("*.go"):
        if path.name.endswith("_test.go"):
            continue
        code = path.read_text()
        if path.name == "main.go":
            code = code.replace('"os"', '"os"\n"time"')
            code = code.replace("addr, handler)", "addr, measured(handler))")
            code = code.replace(
                "addr, app.Handler(h))", "addr, measured(app.Handler(h)))"
            )
            code = code.replace(
                "_, err = s.reports.Exec",
                'defer observe("SQL",time.Now(),0,0,false)\n _, err = s.reports.Exec',
            )
        if path.name == "service.go":
            for op in [
                "LookupDecision",
                "ReadHistory",
                "CommitDecision",
                "Pull",
                "Ack",
            ]:
                start = code.index("{", code.index("func (s *service) " + op)) + 1
                code = (
                    code[:start]
                    + f'\n defer observe("service.{op}",time.Now(),0,0,false)'
                    + code[start:]
                )
            code = code.replace(
                "n := version(current.MustGet())",
                'beforeHead:=time.Now()\n h:=current.MustGet()\n observe("head",beforeHead,0,int64(len(h)),false)\n n := version(h)',
                1,
            )
            code = code.replace(
                "out, err := recorded(prior.MustGet(), id, hash)",
                'data:=prior.MustGet()\n observe("lookup",reads,0,int64(len(data)),false)\n out, err := recorded(data,id,hash)',
            )
            code = code.replace(
                "rows := tx.GetRange", "beforeRange:=time.Now()\n rows := tx.GetRange"
            )
            code = code.replace(
                ".GetSliceOrPanic()",
                '.GetSliceOrPanic()\n observe("range",beforeRange,0,int64(len(rows)),false)',
            )
            code = code.replace(
                "d, err := transact", "var written time.Time\n d, err := transact"
            )
            code = code.replace(
                "return decision{out, tx.GetVersionstamp()}",
                "written=time.Now()\n return decision{out, tx.GetVersionstamp()}",
            )
            code = code.replace(
                "stamp, err := d.stamp.Get()",
                'stamp, err := d.stamp.Get()\n observe("commit.wait",written,0,0,false)',
            )
            code = code.replace(
                "prior := tx.Get", "reads:=time.Now()\n prior := tx.Get"
            )
            code = code.replace(
                "n := version(current.MustGet())",
                'n := version(current.MustGet())\n observe("commit.reads",reads,0,0,false)',
            )
            first = code.index('observe("range"')
            code = code[:first] + code[first:].replace(
                'observe("range"', 'observe("history.range"', 1
            )
            code = code.replace('observe("range"', 'observe("pull.range"')
        if path.name == "service.go":
            for label in (
                "head",
                "lookup",
                "history.range",
                "pull.range",
                "commit.reads",
                "commit.wait",
            ):
                assert code.count(f'observe("{label}"') == 1, label
        if path.name == "main.go":
            assert code.count("measured(") == 2 and 'observe("SQL"' in code
        (src / path.name).write_text(code)
    r.docker(
        "run",
        "--rm",
        "-v",
        f"{Path('../..').resolve()}:/repo:ro",
        "-v",
        f"{r.local}:/out",
        "-v",
        r.cmd("go", "env", "GOPATH") + "/pkg/mod:/go/pkg/mod:ro",
        "-v",
        "urdr-fdb-build:/root/.cache/go-build",
        "-w",
        "/repo",
        r.image,
        "go",
        "build",
        "-overlay=/out/overlay.json",
        "-modfile=/out/go.mod",
        "-o",
        "/out/probe",
        f"./experiments/foundationdbcart/{src}",
    )


def profile(name):
    url = "http://" + r.docker("port", r.net + name, "6060/tcp")

    def save(suffix, path):
        with urllib.request.urlopen(url + path, timeout=30) as resp:
            (dest / (name + "." + suffix)).write_bytes(resp.read())

    save("start", "/stats")
    save("cpu", "/debug/pprof/profile?seconds=15")
    save("end", "/stats")
    for kind in ["allocs", "block"]:
        save(kind, "/debug/pprof/" + kind)


if __name__ == "__main__":
    dest = r.local / sys.argv[1]
    dest.mkdir()
    with tempfile.TemporaryDirectory(dir="_probe") as folder:
        build(Path(folder).resolve().relative_to(Path.cwd()))
    try:
        r.setup(4)
        tune.replicas("probe")
        tune.gateways = [r.endpoint("storage" + str(i)) for i in range(2)]
        r.metrics = tune.combined
        with concurrent.futures.ThreadPoolExecutor(6) as pool:
            load = pool.submit(
                tune.stage, int(sys.argv[2]) if len(sys.argv) > 2 else 128, 24
            )
            time.sleep(4)
            list(
                pool.map(
                    profile, ["api0", "api1", "storage0", "storage1", "subscriber"]
                )
            )
            load.result()
    finally:
        r.cleanup()
