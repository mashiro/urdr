package urdrtest

import (
	"cmp"
	"context"
	"crypto/rand"
	"maps"
	"slices"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

const (
	clusterTestShards      = 4
	clusterTestLease       = 10 * time.Second
	clusterTestMaxGrantAge = 5 * time.Minute
)

// positions is what a Cell tells applications about its positions.
type positions interface {
	Shards() int
	Epoch() string
	ShardOf(position string) (int, error)
	ComparePositions(a, b string) (int, bool)
	PositionInfo() *v1.PositionInfo
}

// Cluster is an in-memory urdr.Cell for fast
// tests of urdr.New applications without external databases or cgo.
// Pass it to urdr.New and use urdrtest.Run and urdrtest.Settle as
// usual.
type Cluster struct {
	positions
	log    logposition.Log
	tokens commandtoken.Issuer
	*emissionService
	known emission.Definitions
	// recovering says that this one works in contents that are isolated.
	recovering bool
	// keeps is how long this one retains the outcomes that it records.
	keeps time.Duration
	*database
}

// database is what several Clusters share, each as its own process would.
type database struct {
	mu        sync.Mutex
	source    string
	keys      orderKeys
	key       []byte
	history   logposition.History
	isolated  bool
	approval  []byte
	lifetime  time.Duration
	shards    int
	logs      [][]*v1.ClusterRecord
	streams   map[store.StreamRef][]*v1.ClusterRecord
	deleted   map[store.StreamRef]bool
	closed    map[store.StreamRef]bool
	snaps     map[snapKey]*v1.StreamSnapshot
	retention time.Duration
	now       func() time.Time
	outs      map[outcomeKey]savedOutcome
	proofs    map[[32]byte][]byte
	claims    map[cellatomic.Key]*claimGroup
	groups    map[store.StreamRef]map[string]*claimGroup
	rows      map[rowKey]madeRow
	// outdated has the rows that a command has not made.
	outdated map[rowKey]bool
	stale    []map[string]*claimGroup
	deliveries
	// emission is what the control record of every shard says, and the records
	// of the emission contract.
	emission        uint64
	emissionRecords map[string][]byte
}

// deliveries is what subscribers and their workers change.
type deliveries struct {
	lanes      map[laneKey]*testLane
	grants     map[string]laneKey
	processors map[string]string
	state      map[int32]map[string]*v1.StateEntry
}

func (d deliveries) copy() deliveries {
	out := deliveries{lanes: make(map[laneKey]*testLane, len(d.lanes)), grants: maps.Clone(d.grants),
		processors: maps.Clone(d.processors), state: make(map[int32]map[string]*v1.StateEntry, len(d.state))}
	for j, entries := range d.state {
		out.state[j] = maps.Clone(entries)
	}
	for k, l := range d.lanes {
		lane := *l
		if l.active != nil {
			grant := *l.active
			lane.active = &grant
		}
		out.lanes[k] = &lane
	}
	return out
}

type snapKey struct {
	stream       store.StreamRef
	stateVersion string
}

type outcomeKey struct {
	stream    store.StreamRef
	commandID string
	ephemeral bool
}

type savedOutcome struct {
	expires time.Time
	command string
	hash    [32]byte
	refs    []store.StreamRef
	resp    *v1.CommitAtomicResponse
}

type laneKey struct {
	subscriber string
	shard      int
}

type testGrant struct {
	id string
	// catchUps is empty for a grant of the shard itself.
	catchUps []cellstate.CatchUp
	after    uint64
	end      uint64
	issued   time.Time
	expires  time.Time
}

type testLane struct {
	contract  string
	unstarted bool
	paused    bool
	// frozen stops new grants and renewals while the group changes hands. It is
	// the same on every lane.
	frozen bool
	// start is the sequence after which the subscriber gets events.
	start   uint64
	ack     uint64
	active  *testGrant
	version uint64
	cellstate.Lane
	// index has the parked streams.
	index cellstate.Index
	// shardTurn alternates the shard with its parked streams.
	shardTurn bool
	// limit is the last sequence to grant, or nil.
	limit *uint64
}

// reach returns how far grants may go on a shard with this tail.
func (l *testLane) reach(tail uint64) uint64 {
	if l.limit != nil {
		return min(tail, *l.limit)
	}
	return tail
}

var _ urdr.Cell = (*Cluster)(nil)

// Migrate needs no setup for an in-memory log.
func (c *Cluster) Migrate(ctx context.Context) error { return c.Check(ctx) }

// NewCluster creates an in-memory cluster client.
func NewCluster() *Cluster {
	return NewClusterWithOptions(ClusterOptions{})
}

// ClusterOptions configures an in-memory Cell.
type ClusterOptions struct {
	// Shards defaults to four.
	Shards int
	// OutcomeRetention retains explicit command IDs forever if nonpositive.
	// Positive durations have a minimum of ten seconds.
	OutcomeRetention time.Duration
	// TokenLifetime is how long urdr.Passed answers about a command after its
	// commit. It defaults to 24 hours and does not depend on OutcomeRetention.
	TokenLifetime time.Duration
}

// NewClusterWithOptions creates a cluster with the given options.
func NewClusterWithOptions(opts ClusterOptions) *Cluster {
	shards, d := opts.Shards, opts.OutcomeRetention
	if shards == 0 {
		shards = clusterTestShards
	}
	if shards < 1 || shards > store.MaxShards {
		panic("urdrtest: invalid shard count")
	}
	d = retained(d)
	lifetime := opts.TokenLifetime
	if lifetime == 0 {
		lifetime = commandtoken.DefaultLifetime
	}
	if lifetime < 0 {
		panic("urdrtest: the token lifetime must be positive")
	}
	db := &database{retention: d, now: time.Now, lifetime: lifetime,
		source:   "test-" + rand.Text()[:8],
		keys:     numberKeys,
		key:      []byte(rand.Text()),
		history:  logposition.Started(store.NewEpoch()),
		shards:   shards,
		logs:     make([][]*v1.ClusterRecord, shards),
		streams:  map[store.StreamRef][]*v1.ClusterRecord{},
		deleted:  map[store.StreamRef]bool{},
		closed:   map[store.StreamRef]bool{},
		snaps:    map[snapKey]*v1.StreamSnapshot{},
		outs:     map[outcomeKey]savedOutcome{},
		proofs:   map[[32]byte][]byte{},
		claims:   make(map[cellatomic.Key]*claimGroup),
		groups:   make(map[store.StreamRef]map[string]*claimGroup),
		rows:     make(map[rowKey]madeRow),
		outdated: map[rowKey]bool{},
		deliveries: deliveries{lanes: map[laneKey]*testLane{}, grants: map[string]laneKey{}, processors: map[string]string{},
			state: map[int32]map[string]*v1.StateEntry{}},

		emission: emission.FirstVersion, emissionRecords: map[string][]byte{},
	}
	return db.bind()
}

// retained is the retention for an OutcomeRetention.
func retained(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return max(d, 10*time.Second)
}

// bind returns a Cluster that is valid until the next restore.
func (d *database) bind() *Cluster {
	log := logposition.New(d.source, d.shards, d.history)
	c := &Cluster{
		positions: log,
		log:       log,
		tokens:    commandtoken.NewIssuer(d.source, d.history.Current(), d.key),
		database:  d,
		keeps:     d.retention,
	}
	c.emissionService = emission.NewService(emissions{c})
	return c
}

// lock gives access to the database unless it was restored since c was bound.
func (c *Cluster) lock() error {
	c.mu.Lock()
	if c.isolated != c.recovering || c.history.Current() != c.Epoch() {
		c.mu.Unlock()
		return cellatomic.Restored()
	}
	return nil
}

// Check fails after the contents were restored.
func (c *Cluster) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.lock(); err != nil {
		return err
	}
	c.mu.Unlock()
	return nil
}

func (c *Cluster) readHistoryLocked(ref store.StreamRef, after, through uint64, sv string) (*v1.ReadHistoryResponse, error) {
	recs := c.streams[ref]
	head := uint64(len(recs))
	if through == 0 {
		through = head
	}
	if after > through {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
	}
	if through > head {
		return nil, connect.NewError(connect.CodeOutOfRange, "version beyond history")
	}
	var snap *v1.StreamSnapshot
	if after == 0 && sv != "" {
		if s := c.snaps[snapKey{stream: ref, stateVersion: sv}]; s != nil && s.GetVersion() <= through {
			snap = proto.CloneOf(s)
			after = snap.GetVersion()
		}
	}
	end := min(through, after+256)
	var out []*v1.ClusterRecord
	var budget cellatomic.PageBudget
	for v := after; v < end && budget.Add(recs[v]); v++ {
		out = append(out, proto.CloneOf(recs[v]))
	}
	res := v1.ReadHistoryResponse_builder{ThroughVersion: through, Records: out}.Build()
	if snap != nil {
		res.SetSnapshot(snap)
	}
	return res, nil
}

// ReadHistory reads up to 256 events (or a snapshot plus tail) for one stream.
func (c *Cluster) ReadHistory(ctx context.Context, req *v1.ReadHistoryRequest) (*v1.ReadHistoryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cellatomic.ValidStream(req.GetStreamType(), req.GetStreamId()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid stream")
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	ref := store.StreamRef{Type: req.GetStreamType(), ID: req.GetStreamId()}
	return c.readHistoryLocked(ref, req.GetAfterVersion(), req.GetThroughVersion(), req.GetSnapshotStateVersion())
}

// ReadStreamPage returns a bounded ascending or reverse page of stream history.
func (c *Cluster) ReadStreamPage(ctx context.Context, req *v1.ReadStreamPageRequest) (*v1.ReadStreamPageResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cellatomic.ValidStream(req.GetStreamType(), req.GetStreamId()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid stream")
	}
	if req.GetReverse() && req.GetAfterVersion() > 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid version range")
	}
	limit := 256
	if l := int(req.GetLimit()); l > 0 && l < limit {
		limit = l
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	recs := c.streams[store.StreamRef{Type: req.GetStreamType(), ID: req.GetStreamId()}]
	end := uint64(len(recs))
	if before := req.GetBeforeVersion(); before > 0 {
		if before == 1 {
			end = 0
		} else if before-1 < end {
			end = before - 1
		}
	}
	if req.GetReverse() {
		if end == 0 {
			return v1.ReadStreamPageResponse_builder{}.Build(), nil
		}
		start := uint64(0)
		if end > uint64(limit) {
			start = end - uint64(limit)
		}
		out := make([]*v1.ClusterRecord, 0, end-start)
		var budget cellatomic.PageBudget
		for v := end; v > start && budget.Add(recs[v-1]); v-- {
			out = append(out, proto.CloneOf(recs[v-1]))
		}
		return v1.ReadStreamPageResponse_builder{Records: out, More: uint64(len(out)) < end}.Build(), nil
	}
	after := req.GetAfterVersion()
	if after >= end {
		return v1.ReadStreamPageResponse_builder{}.Build(), nil
	}
	stop := min(end, after+uint64(limit))
	out := make([]*v1.ClusterRecord, 0, stop-after)
	var budget cellatomic.PageBudget
	for v := after; v < stop && budget.Add(recs[v]); v++ {
		out = append(out, proto.CloneOf(recs[v]))
	}
	return v1.ReadStreamPageResponse_builder{Records: out, More: after+uint64(len(out)) < end}.Build(), nil
}

// Identity names the log and its current epoch.
func (c *Cluster) Identity(ctx context.Context, _ *v1.IdentityRequest) (*v1.IdentityResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	return cellatomic.Identity(c.source, c.Epoch(), c.keeps, c.now()), nil
}

// LookupDecision checks a recorded outcome and optionally returns the first history page on miss.
func (c *Cluster) LookupDecision(ctx context.Context, req *v1.LookupDecisionRequest) (*v1.LookupDecisionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !cellatomic.ValidStream(req.GetStreamType(), req.GetStreamId()) || !cellatomic.ValidName(req.GetCommand()) || !cellatomic.ValidName(req.GetCommandId()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid lookup")
	}
	ref := store.StreamRef{Type: req.GetStreamType(), ID: req.GetStreamId()}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := cellatomic.CheckSource(req, c.source); err != nil {
		return nil, err
	}
	out, err := c.atomicOutcome(req, []store.StreamRef{ref}, req)
	if err != nil {
		return nil, err
	}
	if out != nil {
		return v1.LookupDecisionResponse_builder{Outcome: cellatomic.One(out)}.Build(), nil
	}
	if err := cellatomic.CheckEpoch(req, c.Epoch()); err != nil {
		return nil, err
	}
	if err := cellatomic.CheckLookupWindow(req, c.now()); err != nil {
		return nil, err
	}
	resp := v1.LookupDecisionResponse_builder{UndecidedCommandId: cellatomic.Undecided(req)}.Build()
	if !req.HasHistoryAfterVersion() {
		return resp, nil
	}
	hist, err := c.readHistoryLocked(ref, req.GetHistoryAfterVersion(), 0, req.GetSnapshotStateVersion())
	if err != nil {
		return nil, err
	}
	resp.SetHistory(hist)
	return resp, nil
}

// CommitDecision atomically checks version/idempotency and appends events and optional snapshot.
func (c *Cluster) CommitDecision(ctx context.Context, req *v1.CommitDecisionRequest) (*v1.CommitDecisionResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, err := c.CommitAtomic(ctx, v1.CommitAtomicRequest_builder{Decisions: []*v1.CommitDecisionRequest{req}}.Build())
	if err != nil {
		return nil, err
	}
	return cellatomic.One(out), nil
}

func (c *Cluster) appendDecision(req *v1.CommitDecisionRequest) commandtoken.Range {
	ref := cellatomic.Ref(req)
	current := req.GetExpectedVersion()
	n := len(req.GetEvents())
	shard := store.Shard(ref, c.shards)
	nowMicros := time.Now().UnixMicro()
	var last string
	for i, ev := range req.GetEvents() {
		pos := c.position(shard, uint64(len(c.logs[shard])+1))
		rec := v1.ClusterRecord_builder{
			StreamType:     ref.Type,
			StreamId:       ref.ID,
			Version:        current + uint64(i) + 1,
			Position:       pos,
			RecordedMicros: nowMicros,
			Command:        req.GetCommand(),
			RunId:          req.GetRunId(),
			CausedBy:       req.GetCausedBy(),
			CorrelationId:  req.GetCorrelationId(),
			Actor:          req.GetActor(),
			TraceParent:    req.GetTraceParent(),
			Event:          proto.CloneOf(cellatomic.StoredEvent(ev)),
		}.Build()
		c.logs[shard] = append(c.logs[shard], rec)
		c.streams[ref] = append(c.streams[ref], rec)
		last = pos
	}
	if n > 0 && req.HasSnapshot() {
		snap := req.GetSnapshot()
		c.snaps[snapKey{stream: ref, stateVersion: snap.GetStateVersion()}] = proto.CloneOf(snap)
	}
	return commandtoken.Appended(ref, current+uint64(n), uint64(n), last)
}

// PullDelivery reads skips and failures while holding the grant lock.
func (c *Cluster) PullDelivery(ctx context.Context, req *v1.PullDeliveryRequest) (*v1.PullDeliveryResponse, error) {
	sub := req.GetSubscriber()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sub == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "subscriber required")
	}
	now := time.Now()
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := emission.CheckVersion(c.Epoch(), c.emission, req.GetEmission()); err != nil {
		return nil, err
	}
	if c.contractID(sub) != req.GetContractId() || c.handlerVersion(sub) != req.GetHandlerVersion() {
		return v1.PullDeliveryResponse_builder{Grant: &v1.PullResponse{}, Superseded: true}.Build(), nil
	}
	gid := cmp.Or(req.GetRequestId(), rand.Text()) // Of the one grant.
	unmet := map[string]bool{}
	found := func(d *v1.PullDeliveryResponse) *v1.PullDeliveryResponse {
		d.SetNeeds(slices.Sorted(maps.Keys(unmet)))
		return d
	}
	for j := range c.shards {
		tail := uint64(len(c.logs[j]))
		if tail == 0 {
			continue
		}
		lk := laneKey{subscriber: sub, shard: j}
		l := c.lanes[lk]
		if l == nil {
			l = c.newLane(sub)
			c.lanes[lk] = l
		}
		if tail = l.reach(tail); l.paused || l.frozen || l.ack > tail {
			continue
		}
		l.Unmet(unmet, req.GetKnows())
		fresh, retry := l.Ready(l.ack < tail, now, req.GetKnows())
		if !fresh && !retry {
			continue
		}
		if l.active != nil && now.Before(l.active.expires) {
			continue
		}
		if l.active != nil {
			delete(c.grants, l.active.id)
		}
		if l.unstarted {
			c.startLanes(sub)
		}
		epoch := c.state[0][cellstate.GenerationKey(sub)].GetVersion()
		if retry && (!fresh || !l.shardTurn) {
			d, err := c.pullParked(lk, l, epoch, now, req.GetKnows(), gid)
			if err != nil {
				return nil, err
			}
			if d != nil {
				return found(d), nil
			}
		}
		if !fresh {
			continue
		}
		l.shardTurn = false
		l.Lane = l.Limited(req.GetMaxParked(), now)
		var recs []*v1.ClusterRecord
		var end uint64
		for {
			end = min(tail, l.ack+256)
			parks, err := c.parks(sub, j, cellstate.PageStreams(c.logs[j][l.ack:end]))
			if err != nil {
				return nil, err
			}
			var budget cellatomic.PageBudget
			for idx := l.ack; idx < end; idx++ {
				if rec := c.logs[j][idx]; c.readable(rec) && !parks.Holds(rec) {
					if !budget.Add(rec) {
						end = idx
						break
					}
					recs = append(recs, proto.CloneOf(rec))
				}
			}
			if len(recs) > 0 {
				break
			}
			l.active = nil
			from := l.ack
			l.ack = end
			changes, err := cellstate.Passed(sub, now.UTC(), c.state[int32(j)][cellstate.Failing(sub)], c.reader(j, from, end))
			if err != nil {
				return nil, err
			}
			if _, err := c.applyState(v1.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build()); err != nil {
				return nil, err
			}
			// Go on past a page that holds events of parked streams only.
			if l.Parked == 0 || l.ack == tail {
				break
			}
		}
		if len(recs) == 0 {
			continue
		}
		l.active = &testGrant{
			id:      gid,
			after:   l.ack,
			end:     end,
			issued:  now,
			expires: now.Add(clusterTestLease),
		}
		c.grants[gid] = lk
		grant := v1.PullResponse_builder{GrantId: gid, Records: recs}.Build()
		d, err := cellstate.Delivery(grant, epoch, []*v1.StateEntry{c.state[int32(j)][cellstate.Failing(sub)]}, l.Effects)
		if err != nil {
			return nil, err
		}
		d.SetParkRoom(cellstate.Room(req.GetMaxParked(), l.Counted()))
		return found(d), nil
	}
	return found(v1.PullDeliveryResponse_builder{Grant: &v1.PullResponse{}}.Build()), nil
}

// RenewGrant extends an active delivery grant up to the maximum grant age.
func (c *Cluster) RenewGrant(ctx context.Context, req *v1.RenewGrantRequest) (*v1.RenewGrantResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req.GetSubscriber() == "" || req.GetGrantId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid renewal")
	}
	now := time.Now()
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	lk, ok := c.grants[req.GetGrantId()]
	if !ok || lk.subscriber != req.GetSubscriber() {
		return nil, connect.NewError(connect.CodeAborted, "stale grant")
	}
	l := c.lanes[lk]
	if l == nil || l.frozen || l.active == nil || l.active.id != req.GetGrantId() || !now.Before(l.active.expires) || !now.Before(l.active.issued.Add(clusterTestMaxGrantAge)) {
		return nil, connect.NewError(connect.CodeAborted, "expired grant")
	}
	l.active.expires = now.Add(clusterTestLease)
	return v1.RenewGrantResponse_builder{GrantId: req.GetGrantId()}.Build(), nil
}

// ReleaseGrant returns work for redelivery without advancing the lane.
func (c *Cluster) ReleaseGrant(ctx context.Context, r *v1.ReleaseGrantRequest) (*v1.ReleaseGrantResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	id := cmp.Or(r.GetGrantId(), r.GetRequestId())
	key, ok := c.grants[id]
	l := c.lanes[key]
	if !ok || key.subscriber != r.GetSubscriber() || l == nil || l.active == nil || l.active.id != id || !time.Now().Before(l.active.expires) {
		return nil, connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	delete(c.grants, l.active.id)
	l.active = nil
	return &v1.ReleaseGrantResponse{}, nil
}

// Ack advances the subscriber's shard checkpoint for an active grant.
func (c *Cluster) Ack(ctx context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now()
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	lk, ok := c.grants[req.GetGrantId()]
	if !ok || lk.subscriber != req.GetSubscriber() {
		return nil, connect.NewError(connect.CodeAborted, "stale grant")
	}
	l := c.lanes[lk]
	if l == nil || l.active == nil || l.active.id != req.GetGrantId() || !now.Before(l.active.expires) {
		return nil, connect.NewError(connect.CodeAborted, "expired grant")
	}
	if len(l.active.catchUps) > 0 {
		return c.ackParked(lk, l, req, now)
	}
	end := l.active.end
	if pos := req.GetThroughPosition(); pos != "" {
		records := c.logs[lk.shard][l.ack:end]
		i := slices.IndexFunc(records, func(rec *v1.ClusterRecord) bool { return rec.GetPosition() == pos })
		if i < 0 {
			return nil, connect.NewError(connect.CodeInvalidArgument, "position outside grant")
		}
		if !records[i].HasEvent() {
			return nil, connect.NewError(connect.CodeAborted, "grant position deleted")
		}
		end = l.ack + uint64(i+1)
	} else if req.HasBlocked() {
		end = l.ack
	}
	if err := c.settle(lk, cellstate.Settlement{
		Request: req, Now: now, Moved: end > l.ack,
		Read:    c.reader(lk.shard, l.ack, end),
		Pending: c.reader(lk.shard, end, l.active.end),
	}); err != nil {
		return nil, err
	}
	l.ack = end
	delete(c.grants, l.active.id)
	l.active = nil
	return v1.AckResponse_builder{}.Build(), nil
}

// Passed reports how far a subscriber is with the events of one command.
func (c *Cluster) Passed(ctx context.Context, req *v1.PassedRequest) (*v1.PassedResponse, error) {
	if err := checkSubscriber(ctx, req.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	ranges, err := c.tokens.Verify(req.GetToken(), time.Now())
	if err != nil {
		return nil, c.refuse(ctx, err)
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	reached := make([]cellstate.Reached, len(ranges))
	for i, r := range ranges {
		if c.deleted[r.Stream] {
			return nil, cellatomic.Deleted()
		}
		history := c.streams[r.Stream]
		if r.Last > uint64(len(history)) || history[r.Last-1].GetPosition() != r.Position {
			return nil, connect.NewError(connect.CodeDataLoss, "events of a command are missing")
		}
		j := store.Shard(r.Stream, c.shards)
		if l := c.lanes[laneKey{req.GetSubscriber(), j}]; l != nil {
			reached[i] = cellstate.Reached{
				Started:      !l.unstarted,
				BeforeStart:  c.sequence(history[r.First-1]) <= l.start,
				Acknowledged: c.sequence(history[r.Last-1]) <= l.ack,
				Parked:       c.state[int32(j)][cellstate.ParkedKey(req.GetSubscriber(), r.Stream)],
				Inherited:    c.state[int32(j)][cellstate.InheritedKey(req.GetSubscriber(), r.Stream)],
			}
		}
	}
	return cellstate.PassedStatus(ranges, reached)
}

// PassedEvent reports whether a subscriber is done with the event at a position.
func (c *Cluster) PassedEvent(ctx context.Context, req *v1.PassedEventRequest) (*v1.PassedEventResponse, error) {
	if err := checkSubscriber(ctx, req.GetSubscriber(), 0); err != nil {
		return nil, err
	}
	j, n, err := c.place(req.GetPosition())
	if err != nil {
		return nil, c.refuse(ctx, err)
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if n > uint64(len(c.logs[j])) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "unknown position")
	}
	l := c.lanes[laneKey{subscriber: req.GetSubscriber(), shard: j}]
	passed := l != nil && l.ack >= n
	if rec := c.logs[j][n-1]; passed && l.Parked > 0 && rec.HasEvent() {
		parks, err := c.parks(req.GetSubscriber(), j, cellstate.PageStreams([]*v1.ClusterRecord{rec}))
		if err != nil {
			return nil, err
		}
		passed = !parks.Unread(c.logs[j][n-1])
	}
	return v1.PassedEventResponse_builder{Passed: passed}.Build(), nil
}

// CaptureReplay captures current shard heads for stateless replay.
func (c *Cluster) CaptureReplay(ctx context.Context, req *v1.CaptureReplayRequest) (*v1.CaptureReplayResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if typ := req.GetStreamType(); typ != "" {
		if !cellatomic.ValidName(typ) {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid stream type")
		}
	}
	if err := c.checkResume(ctx, req.GetResumePositions()); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	var cuts []*v1.ReplayCut
	for j := range c.shards {
		if n := len(c.logs[j]); n > 0 {
			cuts = append(cuts, v1.ReplayCut_builder{
				Source:      c.source,
				Shard:       int32(j),
				EndPosition: c.logs[j][n-1].GetPosition(),
			}.Build())
		}
	}
	return v1.CaptureReplayResponse_builder{Cuts: cuts}.Build(), nil
}

// ReadReplay returns one bounded page of a captured shard replay cut.
func (c *Cluster) ReadReplay(ctx context.Context, req *v1.ReadReplayRequest) (*v1.ReadReplayResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	typ := req.GetStreamType()
	if typ != "" {
		if !cellatomic.ValidName(typ) {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid stream type")
		}
	}
	j := int(req.GetShard())
	if req.GetSource() != c.source || j < 0 || j >= c.shards || req.GetEndPosition() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid replay request")
	}
	shard, endSeq, err := c.place(req.GetEndPosition())
	if err != nil {
		return nil, c.refuse(ctx, err)
	}
	if shard != j {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid end position")
	}
	afterSeq := uint64(0)
	if req.GetAfterPosition() != "" {
		if shard, afterSeq, err = c.place(req.GetAfterPosition()); err != nil {
			return nil, c.refuse(ctx, err)
		}
		if shard != j {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid after position")
		}
	}
	limit := 256
	if l := int(req.GetLimit()); l > 0 && l < limit {
		limit = l
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if afterSeq >= endSeq {
		return v1.ReadReplayResponse_builder{NextPosition: req.GetEndPosition(), Done: true}.Build(), nil
	}
	if endSeq > uint64(len(c.logs[j])) {
		return nil, connect.NewError(connect.CodeDataLoss, "missing replay log entries")
	}
	stop := min(endSeq, afterSeq+uint64(limit))
	var recs []*v1.ClusterRecord
	var budget cellatomic.PageBudget
	for idx := afterSeq; idx < stop; idx++ {
		rec := c.logs[j][idx]
		if c.readable(rec) && (typ == "" || rec.GetStreamType() == typ) {
			if !budget.Add(rec) {
				stop = idx
				break
			}
			recs = append(recs, proto.CloneOf(rec))
		}
	}
	nextPos := c.logs[j][stop-1].GetPosition()
	return v1.ReadReplayResponse_builder{
		Records:      recs,
		NextPosition: nextPos,
		Done:         stop >= endSeq,
	}.Build(), nil
}

// SubscriberProgress reports aggregate progress across all shards for ops.ReadStatus
// and urdrtest.Settle.
func (c *Cluster) SubscriberProgress(ctx context.Context, subscribers []string) ([]urdr.Progress, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	var total uint64
	for j := range c.shards {
		total += uint64(len(c.logs[j]))
	}
	out := make([]urdr.Progress, len(subscribers))
	for i, sub := range subscribers {
		var acked uint64
		var parked int
		var standing cellstate.Standing
		paused := c.paused(sub)
		for j := range c.shards {
			var checkpoint uint64
			if l := c.lanes[laneKey{subscriber: sub, shard: j}]; l != nil {
				acked += l.ack
				checkpoint = l.ack
				parks, err := c.parks(sub, j, l.index.Streams(cellstate.MaxStanding(c.shards)))
				if err != nil {
					return nil, err
				}
				parked += l.Parked
				acked -= c.held(sub, j, parks, standing.Event) + standing.Parks(parks, l.Lane)
				standing.Lane(l.Lane)
				standing.Frozen = standing.Frozen || l.frozen
				if err := standing.Failure(c.state[int32(j)][cellstate.Failing(sub)]); err != nil {
					return nil, err
				}
			}
			unread := c.logs[j][checkpoint:]
			if i := slices.IndexFunc(unread, (*v1.ClusterRecord).HasEvent); i >= 0 {
				standing.Event(unread[i].GetPosition(), time.UnixMicro(unread[i].GetRecordedMicros()))
			}
		}
		var behind uint64
		if total > acked {
			behind = total - acked
		}
		out[i] = urdr.Progress{
			Source:      c.source,
			Name:        sub,
			TotalEvents: total,
			Behind:      behind, Lag: standing.Lag(), Paused: paused, Parked: parked,
			HandlerVersion: c.handlerVersion(sub), Outstanding: urdr.Outstanding(standing),
		}
	}
	return out, nil
}

// Close has no per-cell resources to release.
func (*Cluster) Close() error { return nil }

func (c *Cluster) contractID(name string) string {
	if l := c.lanes[laneKey{name, 0}]; l != nil {
		return l.contract
	}
	return ""
}

func (c *Cluster) owners(name string) []cellstate.Owner {
	var out []cellstate.Owner
	for j := range c.logs {
		if l := c.lanes[laneKey{name, j}]; l != nil {
			out = append(out, cellstate.Owner{ContractID: l.contract, Started: !l.unstarted, Frozen: l.frozen})
		}
	}
	return out
}

func (c *Cluster) started(name string) bool { return cellstate.Started(c.owners(name)) }

// StartSubscriber initializes every shard once and raises the handler version.
func (c *Cluster) StartSubscriber(ctx context.Context, r *v1.StartSubscriberRequest) (*v1.StartSubscriberResponse, error) {
	sub := r.GetSubscriber()
	if err := checkSubscriber(ctx, sub, r.GetHandlerVersion()); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	from := r.GetFromSubscriber()
	if r.HasFromSubscriber() && (from == "" || from == sub) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid start")
	}
	contract, err := cellstate.Registration(r)
	if err != nil {
		return nil, err
	}
	registration, err := contract.Register(c.state[0][cellstate.ContractKey(sub)], c.owners(sub))
	if err != nil {
		return nil, err
	}
	for _, id := range contract.Processors {
		if owner := c.processors[id]; owner != "" && owner != sub {
			return nil, cellstate.AlreadyOwned(id, sub, owner)
		}
	}
	if from != "" && !c.started(sub) {
		if err := cellstate.CheckSource(r, c.state[0][cellstate.ContractKey(from)], c.owners(from)); err != nil {
			return nil, err
		}
	}
	// Check every shard first, so that a failure starts none.
	for j, log := range c.logs {
		l, source := c.lanes[laneKey{sub, j}], c.lanes[laneKey{from, j}]
		if from != "" && len(log) > 0 && (l == nil || l.unstarted) && (source == nil || source.unstarted) {
			return nil, cellstate.SourceNotStarted(from)
		}
	}
	first := !c.started(sub)
	before, accepted := c.deliveries.copy(), false
	defer func() {
		if !accepted {
			c.deliveries = before
		}
	}()
	if _, err := c.applyState(v1.ApplyStateRequest_builder{Changes: registration}.Build()); err != nil {
		return nil, err
	}
	for _, id := range contract.Processors {
		c.processors[id] = sub
	}
	out := v1.StartSubscriberResponse_builder{ContractId: contract.ID}
	for j, log := range c.logs {
		k := laneKey{sub, j}
		l := c.lanes[k]
		if l == nil {
			l = c.newLane(sub)
			c.lanes[k] = l
		}
		if l.unstarted {
			l.contract = contract.ID
			l.unstarted = false
			if r.GetFromNow() {
				l.ack = uint64(len(log))
			} else if source := c.lanes[laneKey{from, j}]; source != nil {
				l.ack = source.ack
				parks, err := c.parks(from, j, source.index.Streams(source.Parked))
				if err != nil {
					return nil, err
				}
				changes, err := parks.Copy(sub, c.state[int32(j)][cellstate.Failing(from)], time.Now().UTC())
				if err != nil {
					return nil, err
				}
				if _, err := c.applyState(v1.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build()); err != nil {
					return nil, err
				}
			}
			l.start = l.ack
		}
	}
	if err := c.updateEmission(func(tx emission.Tx) error {
		return emission.Accept(tx, r, first)
	}); err != nil {
		return nil, err
	}
	accepted = true
	if r.GetHandlerVersion() > c.handlerVersion(sub) {
		if err := c.moveVersion(sub, r.GetHandlerVersion()); err != nil {
			return nil, err
		}
	}
	out.HandlerVersion = c.handlerVersion(sub)
	return out.Build(), nil
}

// PauseSubscriber blocks new grants without revoking an active one.
func (c *Cluster) PauseSubscriber(ctx context.Context, r *v1.PauseSubscriberRequest) (*v1.PauseSubscriberResponse, error) {
	sub, paused := r.GetSubscriber(), r.GetPaused()
	if err := checkSubscriber(ctx, sub, 0); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if paused == c.paused(sub) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "subscriber already in requested state")
	}
	marker := cellstate.Marker{Paused: paused, HandlerVersion: c.handlerVersion(sub)}
	if _, err := c.applyState(cellstate.Mark(sub, marker, cellstate.PauseAudit(sub, r.GetActor(), paused)...)); err != nil {
		return nil, err
	}
	for j := range c.logs {
		k := laneKey{sub, j}
		if c.lanes[k] == nil {
			c.lanes[k] = c.newLane(sub)
		}
		c.lanes[k].paused = paused
		c.lanes[k].Lane = c.lanes[k].Restart(time.Now())
	}
	return &v1.PauseSubscriberResponse{}, nil
}

// SetHandlerVersion moves a started subscriber to another handler version.
func (c *Cluster) SetHandlerVersion(ctx context.Context, r *v1.SetHandlerVersionRequest) (*v1.SetHandlerVersionResponse, error) {
	sub, version := r.GetSubscriber(), r.GetHandlerVersion()
	if err := checkSubscriber(ctx, sub, version); err != nil {
		return nil, err
	}
	if err := c.lock(); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := cellstate.CheckUnfixed(sub, c.state[0][cellstate.ContractKey(sub)], c.owners(sub)); err != nil {
		return nil, err
	}
	if !c.started(sub) || c.handlerVersion(sub) == version {
		return nil, cellstate.VersionUnchanged()
	}
	if err := c.moveVersion(sub, version, cellstate.VersionAudit(sub, r.GetActor(), version)...); err != nil {
		return nil, err
	}
	return &v1.SetHandlerVersionResponse{}, nil
}

func checkSubscriber(ctx context.Context, sub string, version uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sub == "" {
		return connect.NewError(connect.CodeInvalidArgument, "subscriber required")
	}
	return cellstate.ValidateVersion(version)
}

// startLanes starts every shard with the subscriber's first grant.
func (c *Cluster) startLanes(sub string) {
	for j := range c.logs {
		k := laneKey{sub, j}
		if c.lanes[k] == nil {
			c.lanes[k] = c.newLane(sub)
		}
		c.lanes[k].unstarted = false
	}
}

// newLane is a lane of a subscriber that has none on its shard.
func (c *Cluster) newLane(sub string) *testLane {
	return &testLane{unstarted: true, paused: c.paused(sub)}
}

// paused reads the marker, which says the same as every lane.
func (c *Cluster) paused(sub string) bool {
	control, err := cellstate.Snapshot(nil, c.state[0][cellstate.GenerationKey(sub)], c.log.Restored())
	return err != nil || control.GetPaused()
}

func (c *Cluster) handlerVersion(sub string) uint64 {
	if l := c.lanes[laneKey{sub, 0}]; l != nil {
		return l.version
	}
	return 0
}

// moveVersion revokes active grants by changing their identity. The lease
// stays, so the old handler has time to stop before the next delivery.
func (c *Cluster) moveVersion(sub string, version uint64, audit ...*v1.StateChange) error {
	marker := cellstate.Marker{Paused: c.paused(sub), HandlerVersion: version}
	if _, err := c.applyState(cellstate.Mark(sub, marker, audit...)); err != nil {
		return err
	}
	for j := range c.logs {
		k := laneKey{sub, j}
		l := c.lanes[k]
		if l == nil {
			l = c.newLane(sub)
			c.lanes[k] = l
		}
		l.version = version
		l.Lane = l.Restart(time.Now())
		if l.active != nil {
			delete(c.grants, l.active.id)
			l.active.id = rand.Text()
			c.grants[l.active.id] = k
		}
	}
	return nil
}
