"""Add a client timing hook to the private build only."""
import json
from pathlib import Path
import sys


def instrument(source):
    call = 'batch, err := c.Pull(ctx, v1.PullRequest_builder{Subscriber: r.name}.Build())'
    empty = 'if batch.GetGrantId() == "" {\n\t\tremotePause(ctx)\n\t\treturn nil\n\t}'
    assert source.count(call) == source.count(empty) == 1
    source = source.replace(call, '''
    recorder, traced := ctx.(interface {
        Poll(string, string, int64, int64, int64, int64, bool)
    })
    var started int64
    if traced { started = time.Now().UnixNano() }
    ''' + call)
    source = source.replace("    recorder, traced", """
    if paired, ok := ctx.(interface {
        PullPair(string, func(context.Context, *v1.PullResponse) error) error
    }); ok { return paired.PullPair(r.name, r.applyGrant) }
    recorder, traced""")
    body = "var records []store.Record\n\tfor _, rec := range batch.GetRecords()"
    assert source.count(body) == 1
    source = source.replace(body, """
    return r.applyGrant(ctx, batch)
}

func (r *Reactor) applyGrant(ctx context.Context, batch *v1.PullResponse) error {
    c := r.app.remote
    var err error
    """ + body)
    return source.replace(empty, '''
    if batch.GetGrantId() == "" {
        if !traced {
            remotePause(ctx)
            return nil
        }
        returned := time.Now()
        expired := remotePause(ctx)
        recorder.Poll(r.name, "", started, returned.UnixNano(),
            returned.Add(30*time.Millisecond).UnixNano(), time.Now().UnixNano(), expired)
        return nil
    }
    if traced {
        recorder.Poll(r.name, batch.GetRecords()[0].GetPosition(), started,
            time.Now().UnixNano(), 0, 0, false)
    }
    if w, ok := ctx.(interface {
        Wake(string, string, func(context.Context) error)
    }); ok {
        w.Wake(r.name, batch.GetGrantId(), r.pull)
    }''')


if __name__ == "__main__":
    out = Path(sys.argv[1])
    path = out/"overlay.json"
    data = json.loads(path.read_text())
    client = Path("../../cluster_client.go").read_text()
    assert "remoteRetry(ctx, 1)" in client and "* 30 * time.Millisecond" in client
    (out/"cluster_client.go").write_text(instrument(client))
    data["Replace"]["/repo/cluster_client.go"] = "/out/cluster_client.go"
    path.write_text(json.dumps(data))
