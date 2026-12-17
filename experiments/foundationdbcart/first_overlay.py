"""Generate disposable dense-profile scripts and a second, traced test binary."""
import json
from pathlib import Path
import subprocess
import sys

from first_attempt import plan


def edit(s, old, new):
    assert s.count(old) == 1, old
    return s.replace(old, new)


def scripts(out):
    s = Path("dense-profile.sh").read_text()
    s = edit(s, "source ./history.sh", """
  python3 -B first_overlay.py overlay "$out"
  docker exec "$id" bash -ec '
    pkg=./experiments/foundationdbcart/_dense
    go test -tags=denseprofile -overlay=/out/overlay.json -modfile=/out/go.mod -c -o /out/probed "$pkg"
    go vet -tags=denseprofile -overlay=/out/overlay.json -modfile=/out/go.mod "$pkg"' &
  monitor $!
  source "$out/history.sh" """)
    (out/"run.sh").write_text(s)
    s = Path("history.sh").read_text()
    order = " ".join(t+str(int(on)) for t, on in plan())
    s = edit(s, "for pair in $order; do", f'for pair in {order}; do')
    s = edit(s, "trace=${pair:1}", '''trace=${pair:1:1}
    binary=test
    if [[ ${pair:2} == 1 ]]; then binary=probed; fi''')
    s = edit(s, 'echo "GROUP $group${trace:+ $trace}"',
             'echo "GROUP $group $trace"\n    echo "BINARY $binary"')
    s = edit(s, "/out/test -test.v", '"/out/${binary:-test}" -test.v')
    s = edit(s, "sha256sum /out/test", "sha256sum /out/test /out/probed")
    (out/"history.sh").write_text(s)


def binding(out):
    root = out/"binding/src/fdb"
    root.chmod(0o755)
    # Reuse the pointer-free mutex and readiness hook only.
    patch = Path("future.patch").read_text().split("--- database.go")[0]
    for name in ("fdb.go", "futures.go"):
        (root/name).chmod(0o644)
    subprocess.run(["patch", "-p0"], cwd=root, text=True, input=patch, check=True)
    f = root/"fdb.go"
    s = edit(f.read_text(), "func(time.Time, int64, int64, int64, int64, error)",
             "func(interface{}, [6]int64)")
    f.write_text(s+'\nfunc Tick(t time.Time) int64 { return t.Sub(probeEpoch).Nanoseconds() }\n')
    f = root/"futures.go"
    s = f.read_text().replace("ready *int64", "ready *[3]int64")
    s = edit(s, "*ready = probeNow()", "ready[0] = probeNow(); ready[1] = ready[0]")
    s = edit(s, "*ready = m.tick", "ready[1] = probeNow(); ready[0] = m.tick; ready[2] = 1")
    f.write_text(s)
    f = root/"database.go"
    f.write_text(edit(f.read_text(), "err = tr.Commit().Get()", """
        if ObserveCommit == nil {
            err = tr.Commit().Get()
        } else {
            start := probeNow()
            future := tr.Commit()
            sub := probeNow()
            var ready [3]int64
            err = future.(*futureNil).get(&ready)
            ObserveCommit(ret, [6]int64{start, sub, ready[0], ready[1], probeNow(), ready[2]})
        }"""))


def overlay(out):
    binding(out)
    path = out/"overlay.json"
    data = json.loads(path.read_text())
    dense = "/repo/experiments/foundationdbcart/_dense/"
    client = out/"cluster_client.go"
    src = client.read_text() + '\nvar FirstMark func(string,string)\n'
    gateway = out/"gateway.go"
    gw = gateway.read_text() + '\nvar gatewayMark func(string,string)\n'
    for method, name, key in [("LookupDecision", "L", "refs[0].ID"),
                              ("ReadHistory", "H", "id"), ("CommitDecision", "C", "refs[0].ID")]:
        [call] = [line for line in src.splitlines() if ".remote."+method+"(" in line]
        src = edit(src, call, f'''
        if FirstMark != nil {{ FirstMark({key},"{name}0") }}
        {call}
        if FirstMark != nil {{ FirstMark({key},"{name}3") }}''')
        [fn] = [line for line in gw.splitlines() if line.startswith("func (g *gateway) "+method+"(")]
        gw = edit(gw, fn, fn+f'''
        if gatewayMark != nil {{
            gatewayMark(r.GetStreamId(),"{name}1")
            defer gatewayMark(r.GetStreamId(),"{name}2")
        }}''')
    client.write_text(src)
    gateway.write_text(edit(gw, "var began int64;", '''
        if gatewayMark != nil { gatewayMark(id,"tx") }
        var began int64;'''))
    cmd = Path("../../command.go").read_text()
    cmd = edit(cmd, "return c.ExecuteWith(ctx, cmd, nil)", '''
        if FirstMark != nil { FirstMark(any(cmd).(interface{GetCartId() string}).GetCartId(),"execute") }
        return c.ExecuteWith(ctx, cmd, nil)''')
    (out/"command.go").write_text(cmd)
    data["Replace"]["/repo/command.go"] = "/out/command.go"
    load = Path("_dense/load_test.go").read_text()
    load = edit(load, "g.traceAttempt = p.events.prepare", '''
        g.traceAttempt = p.events.prepare
        type mark struct { Tag string; T []int64 }
        marks := make(map[string][]mark, len(ids))
        var lock sync.Mutex
        record := func(key, tag string, ticks ...int64) {
            lock.Lock()
            defer lock.Unlock()
            marks[key] = append(marks[key], mark{tag,ticks})
        }
        markNow := func(key, tag string) { record(key,tag,fdb.Tick(time.Now())) }
        gatewayMark, urdr.FirstMark = markNow, markNow
        fdb.ObserveCommit = func(ret any, ticks [6]int64) {
            if r, ok := ret.(*v.CommitDecisionResponse); ok {
                value, _ := p.events.pending.Load(r)
                record(value.(attempt).id,"future",ticks[:]...)
            }
        }
        saveWrite = func(key string, due, sent, done time.Time) {
            record(key,"write",fdb.Tick(due),fdb.Tick(sent),fdb.Tick(done))
        }
        dumpFirst = func() {
            lock.Lock()
            defer lock.Unlock()
            b, err := json.Marshal(marks)
            if err != nil { t.Fatal(err) }
            fmt.Println("FIRST",string(b))
        }''')
    load = edit(load, "done := time.Now()\n\t\t\tmu.Lock()", """done := time.Now()
            if saveWrite != nil { saveWrite(key,due,sent,done) }
            mu.Lock()""")
    load = edit(load, "beforeReplay := attempts.Load()", """
        if dumpFirst != nil { dumpFirst() }
        beforeReplay := attempts.Load()""")
    load += '\nvar saveWrite func(string,time.Time,time.Time,time.Time)\nvar dumpFirst func()\n'
    (out/"load_test.go").write_text(load)
    data["Replace"][dense+"load_test.go"] = "/out/load_test.go"
    path.write_text(json.dumps(data))


if __name__ == "__main__":
    {"scripts": scripts, "overlay": overlay}[sys.argv[1]](Path(sys.argv[2]))
