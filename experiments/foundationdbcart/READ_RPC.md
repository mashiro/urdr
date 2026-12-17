# Private dense read RPC

## Design and rejection criteria before implementation

Keep the [#48 contract](READ_CONTRACT.md) and [pressure stop](READ_OVERLAP.md).
Use the same App overlay, AddItem, Connect HTTP transport, authenticated
in-memory mux and Gateway double in all arms. Bind a private unary method
beside ClusterService. Send the same lookup request and exactly one of
saved outcome, first page or prefix-scoped page failure. Keep lookup and
transaction errors on the RPC error path. Only the Gateway calls readBoth.
Generate private bindings in disposable space. Leave default builds alone.

Predict two read RPCs on a fresh explicit key for serial and parallel,
one for combined. Expect one saved lookup on a zero replay for serial and
combined, with extra latest traffic possible in parallel. Count actual
HTTP body bytes separately in each direction including errors. Fix the
parallel completion order where comparing fully issued calls. Reject on
wrong counts, auth or limit bypass, missing procedure observations or
deadline, failure to join canceled work, changed error precedence, lost
page error, incorrect state, duplicate effects, wrong pin or prefix, or
a race. No prediction of time, load capacity or physical database work.

## Reproduce offline

From this directory with Go, Buf and module caches already present:

```sh
export GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOWORK=off
export BUF_DISABLE_VERSION_CHECK=1 GOMAXPROCS=2
python3 -B read_contract.py -race
python3 -B read_rpc.py -race -v
python3 -B read_rpc.py -race -count=3
```

All three checks passed locally. The first keeps the direct #48 control.
[read_rpc.py](read_rpc.py) copies the public cluster schema as an import,
generates only the [private service](_read/transport/read.proto.in) with
local Go tools, and adapts a temporary copy of #48's tests. No listener,
native client, database, Docker or load. Repository-wide checks require
services and were excluded. The generated package and root Go overlay
disappear with the temporary directory.

## Observed HTTP bodies

Each cell gives **read RPCs / request bytes / response bytes**, summed
over the final command only. The [RoundTripper](_read/transport/rpc_test.go)
reads the encoded request and measures the recorder's response body after
Connect handling, including error bodies. It checks paths against the
server interceptor and logical counts against #48. No headers, framing
outside the bodies, TLS, retries in these rows or setup writes. The
compression threshold is 1024 bytes as in the dense Gateway. These
small responses are below it. A protobuf message with no fields can
have a zero-byte body.

| Explicit key, cart A | Serial | Parallel | Combined |
|---|---:|---:|---:|
| Fresh, empty stream | 2 / 82 / 0 | 2 / 82 / 0 | 1 / 79 / 2 |
| Saved v0 | 1 / 79 / 4 | 2 / 82 / 48 | 1 / 79 / 4 |
| Saved rejection | 1 / 79 / 11 | 2 / 82 / 55 | 1 / 79 / 11 |
| Same ID, changed input | 1 / 79 / 57 | 2 / 82 / 133 | 1 / 79 / 57 |
| Saved v1 including pinned read | 2 / 84 / 43 | 3 / 87 / 119 | 2 / 84 / 43 |

Only the fresh row adds one CommitDecision in each arm, 104 request
and 5 response bytes. Combined saved one read call and one total body
byte there. Each saved case appends two seed events before replay.
For these rows the parallel transport holds the lookup reply until
the latest History body has been recorded. This measures fully issued
work. A cancellation that wins earlier may avoid some of it. The
extra 44 or 76 response bytes depend on the double's sparse records.

## Boundaries and checks

* All command arms retain urdr.Connect and the generated ClusterService
  client. The private client uses the same HTTP client and endpoint.
  One Connect server registers both services before mounting. The dense
  handler alone has no bearer check. The test wraps the entire mux with
  the bearer comparison from cluster/server.go. A wrong token returns
  401 before dispatch. App denial sends no request. An in-memory OTel
  recorder sees denied and accepted command spans and each outgoing
  request retains its command span ID. The server interceptor observes
  each procedure. No external exporter or #47 timing probes.
* The private method checks the dense 1–512 byte identifiers and 64 KiB
  payload limit before invoking the double. Boundary and over-limit cases
  pass. A separate 16-byte Connect read cap rejects both lookup methods.
  The double itself does not enforce every native validation rule.
  The transport starts a fresh server context, forwards cancellation
  and lets Connect reconstruct deadlines. Blocked combined calls exit
  on cancellation and timeout. A failing lookup cancels and joins a
  blocked parallel History. In-memory dispatch waits for handler exit.
* Lookup errors remain RPC failures. A page failure travels in a successful
  response with code, message and protobuf details. The fold uses it on
  a matching miss and discards it on prefix change. The typed failure
  test checks the detail after transport. Unknown non-Connect page errors
  get a generic message. Mismatch and saved outcomes take precedence.
* The #48 command schedules cover zero and positive pins, rejection,
  loader and expected-version exclusions, prefix fill, 32-record paging
  at 65 with a concurrent append, stale commit retry, earlier parallel
  history and two Apps racing the same ID. They also cover a lost commit
  with a transient pinned failure. Additional tests discard a successful
  lookup or combined response and separately a successful commit response
  at the HTTP boundary. Each recovers with two lookups or combined calls,
  one commit and one stored event. Original direct helper tests such as
  future issue order remain unit checks outside the body comparison.

## Native handoff and limits

For a separately authorized private build, use an absolute temporary
directory directly under this experiment. Run read_rpc.bindings(tmp)
and read_contract.overlay(tmp) in the same checkout. Include tmp/rpc.go
in the dense package via the private build overlay alongside read.go
and read_fdb.go with the readcontract tag. Register
`registerCombined(srv, g.readBoth)` before mounting the Gateway's
existing Connect server behind the same auth and limits. On the App
use `urdr.DenseReads(app, nil, mode, combinedClient(client, endpoint))`
with the same non-nil HTTP client passed to urdr.Connect. Keep the
owner fixed. No database handle belongs in the App.

Native wiring, FDB transaction retries and cancellation, persistence,
corruption, production authentication, socket behavior, cross-process
traces and real record sizes remain unverified. These observations
establish neither communication time nor database speed. Hot keys
still serialize at commit and speculative work can add shared pressure.
No change to routing, placement, cell failure isolation or defaults.
Retain the VM pressure stop and all #47 adoption gates.

The subsequent [native functional check](READ_NATIVE.md) covers the private
Gateway and durable outcomes under the same pressure stop.
