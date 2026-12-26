package foundationdb

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"math"
	random "math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
)

const (
	widePageSize = 256
	lease        = 10 * time.Second
	skew         = time.Second
)

var errLaneHalted = connect.NewError(connect.CodeDataLoss, "subscriber lane halted")

type lane struct {
	Position               string `json:",omitempty"`
	Checkpoint, Generation uint64
	// Start is the position after which the subscriber gets events, or
	// fromFirst. A lane that has started always has one, so a lost start does
	// not look like another choice.
	Start  string `json:",omitempty"`
	Active *grant
	// Delivered counts the events through DeliveredTo, the last one that a
	// grant of the shard reached. Nothing lowers it. A checkpoint that moved
	// without a grant can be further.
	Delivered   uint64 `json:",omitempty"`
	DeliveredTo string `json:",omitempty"`
	// Epoch fences failure writes across pause/resume.
	Epoch     uint64 `json:",omitempty"`
	Unstarted bool   `json:",omitempty"`
	Paused    bool   `json:",omitempty"`
	// Frozen stops new grants and renewals while the group changes hands. It is
	// the same on every lane.
	Frozen  bool   `json:",omitempty"`
	Halted  bool   `json:",omitempty"`
	Damaged []byte `json:",omitempty"`
	// HandlerVersion is the same on every lane of a subscriber.
	HandlerVersion uint64 `json:",omitempty"`
	ContractID     string `json:",omitempty"`
	cellstate.Lane
	// ShardTurn alternates the shard with its parked streams.
	ShardTurn bool `json:",omitempty"`
	// request is the pull that gets the next grant. It is not stored.
	request string
}

// limitKey holds how many events of the shard the lane may be granted, while a
// View is switched or after its generation has retired. It is apart from the
// lane, which deliveries write all the time: a switch writes the limit without
// a read, and every transaction that issues a grant reads it. So the switch does
// not wait for deliveries, and no grant misses it.
func (g *gateway) limitKey(j int, name string) fdb.Key { return g.key(j, "lane-limit", name) }

// reach returns how far grants may go on a shard with this tail.
func reach(limit []byte, tail uint64) (uint64, error) {
	if limit == nil {
		return tail, nil
	}
	fields, err := tuple.Unpack(limit)
	if err != nil || len(fields) != 1 {
		return 0, gap()
	}
	n, ok := fields[0].(int64)
	if !ok || n < 0 {
		return 0, gap()
	}
	return min(tail, uint64(n)), nil
}

// fromFirst is the Start of a lane that gets every event.
const fromFirst = "first"

func startAfter(position string) string {
	if position == "" {
		return fromFirst
	}
	return position
}

// placed tells whether the lane is stored and has started.
func (l lane) placed() bool { return l.Generation != 0 && !l.Unstarted }

// grantToken is the immutable identity of a delivery grant returned as grant_id.
// Issued and Expires live only on the lane's active grant so RenewGrant keeps
// grant_id stable.
type grantToken struct {
	Start, Stop               string `json:",omitempty"`
	Source, Subscriber, Nonce string
	Shard                     int
	Generation, After, End    uint64
	// CatchUp is nil for a grant of the shard itself. With it the checkpoint
	// stays, and After and End are equal.
	CatchUp *cellstate.CatchUp `json:",omitempty"`
}

type grant struct {
	grantToken
	Issued  time.Time `json:",omitempty"`
	Expires time.Time
}

func encode(x any) []byte {
	b, err := json.Marshal(x)
	if err != nil {
		panic(err)
	}
	return b
}

var laneTable = crc32.MakeTable(crc32.Castagnoli)

// encodeLane adds a checksum. A lane that lost a field, or got another valid
// value for one, would still parse and tell a wrong position.
func encodeLane(l lane) []byte {
	raw := encode(l)
	return binary.BigEndian.AppendUint32(raw, crc32.Checksum(raw, laneTable))
}

// halted replaces a damaged lane. It counts as unread, so deletion keeps the
// events of its shard. The contract and version of the subscriber stay as far
// as the row is readable. Damaged keeps the row for the operator.
func halted(raw []byte) lane {
	var l lane
	_ = json.NewDecoder(bytes.NewReader(raw)).Decode(&l) // Whatever is readable.
	const most = 4 << 10
	return lane{
		Generation: max(l.Generation, 1), Epoch: l.Epoch, Paused: l.Paused, Frozen: l.Frozen,
		HandlerVersion: l.HandlerVersion, ContractID: l.ContractID,
		Lane:   cellstate.Lane{OperatorSkips: l.OperatorSkips},
		Halted: true, Damaged: raw[:min(len(raw), most)],
	}
}

func readLane(raw []byte) (lane, error) {
	var l lane
	if raw == nil {
		return l, nil
	}
	n := len(raw) - crc32.Size
	if n < 0 || crc32.Checksum(raw[:n], laneTable) != binary.BigEndian.Uint32(raw[n:]) ||
		json.Unmarshal(raw[:n], &l) != nil || l.Generation == 0 || l.Checkpoint > math.MaxInt64 {
		return l, gap()
	}
	return l, nil
}

func (g *gateway) validLane(l lane, tail uint64) bool {
	return l.validWidth(tail, widePageSize)
}

func (l lane) validWidth(tail, width uint64) bool {
	if l.Checkpoint > tail {
		return false
	}
	a := l.Active
	return a == nil || (a.Generation == l.Generation && a.After == l.Checkpoint && a.End >= a.After && (a.End == a.After) == (a.CatchUp != nil) && a.End <= tail && a.End-a.After <= width && a.Nonce != "")
}

func (l lane) available(tail uint64, now time.Time) bool {
	fresh, retry := l.Ready(l.Checkpoint < tail, now)
	return !l.Paused && !l.Frozen && (fresh || retry) && (l.Active == nil || !now.Before(l.Active.Expires.Add(skew)))
}

func (g *gateway) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	return g.pullDelivery(ctx, r, -1)
}

// The last successful first probe only changes prefetching. Workers
// still visit the same lanes in ticket order, even with a stale hint.
type laneCursor struct {
	turn       atomic.Uint64
	firstReady atomic.Bool
}

func (c *laneCursor) initialProbes(shards int) int {
	if c != nil && c.firstReady.Load() {
		return 1
	}
	return shards
}

type laneProbe struct {
	counter, lane fdb.FutureByteSlice
}

func (g *gateway) probeLanes(tx fdb.Transaction, name string, start, count int) []laneProbe {
	probes := make([]laneProbe, count)
	for k := range probes {
		j := (start + k) % g.shards
		probes[k].counter = tx.Snapshot().Get(g.key(j, "counter"))
		probes[k].lane = tx.Snapshot().Get(g.key(j, "lane", name))
	}
	return probes
}

// pullDelivery limits discovery to one shard when assigned is not negative.
// All consumers still compete for the same durable grants.
func (g *gateway) pullDelivery(ctx context.Context, r *v.PullDeliveryRequest, assigned int) (*v.PullDeliveryResponse, error) {
	name, version, maxParked := r.GetSubscriber(), r.GetHandlerVersion(), r.GetMaxParked()
	if !valid(name) || assigned < -1 || assigned >= g.shards || r.GetRequestId() != "" && !valid(r.GetRequestId()) {
		return nil, invalid()
	}
	request := cmp.Or(r.GetRequestId(), rand.Text())
	var cursor *laneCursor
	var ticket uint64
	start, count := assigned, 1
	if assigned < 0 {
		slot, ok := g.turns.Load(name)
		if !ok {
			initial := new(laneCursor)
			initial.turn.Store(random.Uint64N(uint64(g.shards)))
			slot, _ = g.turns.LoadOrStore(name, initial)
		}
		cursor = slot.(*laneCursor)
		ticket = cursor.turn.Add(1)
		start = int(ticket % uint64(g.shards))
		count = g.shards
	}
	selected := start
	// tried are the shards of the grants that a try made. It may have committed
	// although it runs again, and nobody gets to know of such a grant.
	var tried []int
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.PullDeliveryResponse, error) {
		for _, j := range tried {
			if _, err := g.endRequest(tx, j, name, request); err != nil {
				return nil, err
			}
		}
		// A damaged lane must not hide a grant of another shard, and an idle
		// subscriber must not hide a damaged lane.
		var damaged error
		// Neither must a lane that an operator cleared.
		unplaced := false
		// Only a registration starts the lanes of a group and those of a relay
		// with a version.
		registered := r.GetContractId() != "" || version != 0
		// When the first lane was ready last time, avoid sending reads to
		// every storage range. The audit overlaps the initial probes.
		probes := g.probeLanes(tx, name, start, cursor.initialProbes(count))
		if e := g.audited(tx); e != nil {
			return nil, e
		}
		for i := range count {
			j := (start + i) % g.shards
			if len(probes) == 0 {
				// A miss still checks every remaining lane at this read version.
				probes = g.probeLanes(tx, name, j, count-i)
			}
			probe := probes[0]
			probes = probes[1:]
			counter := probe.counter.MustGet()
			tail, err := g.total(counter)
			if err != nil {
				return nil, err
			}
			hint, err := readLane(probe.lane.MustGet())
			if err != nil {
				damaged = gap()
				continue
			}
			// A halted lane may have lost the contract and version.
			if hint.Halted {
				damaged = errLaneHalted
				continue
			}
			if !hint.placed() && registered {
				unplaced = true
				continue
			}
			if hint.placed() && (hint.HandlerVersion != version || hint.ContractID != r.GetContractId()) {
				return supersededDelivery(), nil
			}
			if !g.validLane(hint, tail) {
				damaged = gap()
				continue
			}
			if !hint.available(tail, g.clockNow()) {
				continue
			}
			// Snapshot probes are hints only. Conflict-read the chosen lane.
			key := g.key(j, "lane", name)
			current := tx.Get(key)
			permit := tx.Get(g.controlKey(j))
			var limit fdb.FutureByteSlice
			if r.GetContractId() != "" { // No switch limits a relay.
				limit = tx.Get(g.limitKey(j, name))
			}
			var rows fdb.RangeResult
			if hint.Parked > 0 {
				rows = g.parkRows(tx.Snapshot(), j, name)
			}
			c, err := g.running(permit.MustGet())
			if err != nil {
				return nil, err
			}
			if err := emission.CheckVersion(c.epoch, c.version, r.GetEmission()); err != nil {
				return nil, err
			}
			l, err := readLane(current.MustGet())
			if err != nil || l.Generation == math.MaxUint64 || !l.Halted && !g.soundLane(j, l, tail) {
				damaged = gap()
				continue
			}
			if l.Halted {
				damaged = errLaneHalted
				continue
			}
			if l.placed() && (l.HandlerVersion != version || l.ContractID != r.GetContractId()) {
				return supersededDelivery(), nil
			}
			if !l.available(tail, g.clockNow()) {
				continue
			}
			if !l.placed() {
				// This grant may be the first of the subscriber. It is not when an
				// operator cleared the lane, and then only a registration knows
				// where to go on.
				if tx.Get(g.key(0, "started", name)).MustGet() != nil {
					unplaced = true
					continue
				}
				s, err := g.subscriber(tx, name)
				if err != nil {
					return nil, err
				}
				if cellstate.Started(s.owners()) {
					unplaced = true
					continue
				}
				if l = s.lanes[j].lane; s.contract.GetVersion() != 0 || l.HandlerVersion != version {
					return supersededDelivery(), nil
				}
				if l.Paused {
					continue
				}
				l = g.startLanes(tx, name, s)[j].lane
			}
			end := tail
			if limit != nil {
				if end, err = reach(limit.MustGet(), tail); err != nil {
					damaged = err
					continue
				}
				if l.Checkpoint > end {
					continue // Its parked streams stop as well.
				}
			}
			var parks cellstate.Parks
			if l.Parked > 0 {
				if hint.Parked == 0 {
					rows = g.parkRows(tx.Snapshot(), j, name)
				}
				if parks, err = g.parks(tx.Snapshot(), j, rows); err != nil {
					return nil, err
				}
				l.recount(parks, g.clockNow())
			}
			l.request = request
			now := g.clockNow()
			fresh, retry := l.Ready(l.Checkpoint < end, now)
			if retry {
				ref, due := parks.Due(l.Epoch, now)
				if !due {
					l.RetryAt = parks.NextRetry(l.Epoch, now)
				}
				if due && (!fresh || !l.ShardTurn) {
					selected, tried = j, append(tried, j)
					return g.reserveParked(tx, name, j, l, parks, ref)
				}
			}
			if !fresh {
				tx.Set(key, encodeLane(l))
				continue
			}
			l.ShardTurn = false
			l.Lane = l.Limited(maxParked, g.clockNow())
			p, err := g.reserve(tx, name, j, l, end, counter, parks)
			if err != nil {
				return nil, err
			}
			selected, tried = j, append(tried, j)
			out, err := g.delivery(tx, j, name, l, p, nil)
			if err == nil {
				out.SetParkRoom(cellstate.Room(maxParked, l.Parked))
			}
			return out, err
		}
		if damaged != nil {
			return nil, damaged
		}
		if unplaced {
			return g.unplacedDelivery(tx, r)
		}
		return v.PullDeliveryResponse_builder{Grant: &v.PullResponse{}}.Build(), nil
	})
	if err != nil && len(tried) > 0 {
		// The try that failed did not end the grant of an earlier one.
		if _, e := g.releaseRequest(ctx, name, request); connect.CodeOf(e) == connect.CodeUnavailable {
			return nil, e // The worker releases it.
		}
	}
	// Skip idle shards on the next turn, without rewinding a concurrent poll.
	if err == nil && assigned < 0 {
		granted := out.GetGrant().GetGrantId() != ""
		cursor.firstReady.Store(granted && selected == start)
		if granted {
			offset := (selected - start + g.shards) % g.shards
			cursor.turn.CompareAndSwap(ticket, ticket+uint64(offset))
		}
	}
	return out, err
}

func supersededDelivery() *v.PullDeliveryResponse {
	return v.PullDeliveryResponse_builder{Grant: &v.PullResponse{}, Superseded: true}.Build()
}

// unplacedDelivery answers a worker for which only lanes without a position are
// left. Another release or contract may be in charge of them.
func (g *gateway) unplacedDelivery(tx fdb.ReadTransaction, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	name := r.GetSubscriber()
	control, err := g.readState(tx, 0, cellstate.SubscriberKeys(name))
	if err != nil {
		return nil, err
	}
	marker, err := cellstate.Snapshot(nil, control[0], g.log.Restored())
	if err != nil {
		return nil, err
	}
	if r.GetContractId() != "" || control[1].GetVersion() != 0 || marker.GetHandlerVersion() != r.GetHandlerVersion() {
		return supersededDelivery(), nil
	}
	return nil, errUnplaced(name)
}

func errUnplaced(name string) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "subscriber %q has no position on a shard: start it again", name)
}

// reserve runs after the lane has been conflict-read and validated. The tail is
// the last event that the lane may be granted.
func (g *gateway) reserve(tx fdb.Transaction, name string, j int, l lane, tail uint64, counter []byte, parks cellstate.Parks) (*v.PullResponse, error) {
	return g.reserveAfter(tx, name, j, l, tail, counter, parks, 1)
}

// reserveAfter goes on past pages that hold only events of parked streams.
func (g *gateway) reserveAfter(tx fdb.Transaction, name string, j int, l lane, tail uint64, counter []byte, parks cellstate.Parks, page int) (*v.PullResponse, error) {
	var err error
	if l.Active != nil && l.Active.CatchUp != nil {
		l.Active = nil // Its stream stays parked.
	}
	end := min(tail, l.Checkpoint+widePageSize)
	if l.Active != nil {
		end = l.Active.End
	}
	var records []*v.ClusterRecord
	if (l.Checkpoint == 0) != (l.Position == "") {
		return nil, gap()
	}
	erasing := g.erasing(tx, j)
	records, err = g.stampedPage(tx, j, l.Position, int(end-l.Checkpoint), false)
	if err != nil {
		return nil, err
	}
	end = l.Checkpoint + uint64(len(records))
	if l.Active != nil && (l.Active.End != end || l.Active.Start != l.Position || l.Active.Stop != records[len(records)-1].GetPosition()) {
		return nil, gap()
	}
	stop := records[len(records)-1].GetPosition()
	gone, err := g.deletingRef(tx, j, counter)
	if err != nil {
		return nil, err
	}
	erased, err := erasing()
	if err != nil {
		return nil, err
	}
	records = slices.DeleteFunc(records, func(rec *v.ClusterRecord) bool {
		return !rec.HasEvent() || gone.Type != "" && streamRef(rec) == gone || erased[streamRef(rec)] || parks.Holds(rec)
	})
	if len(records) == 0 {
		l.Position = stop
		l.Checkpoint = end
		l.Active = nil
		if l.Failed {
			if err := g.passFailure(tx, name, j, &l); err != nil {
				return nil, err
			}
		}
		if l.Parked > 0 && l.Checkpoint < tail && page < 8 {
			return g.reserveAfter(tx, name, j, l, tail, counter, parks, page+1)
		}
		tx.Set(g.key(j, "lane", name), encodeLane(l))
		return new(v.PullResponse), nil
	}
	return g.issue(tx, name, j, &l, grantToken{Start: l.Position, Stop: stop, After: l.Checkpoint, End: end}, records), nil
}

// issue makes the grant the active one of its lane.
func (g *gateway) issue(tx fdb.Transaction, name string, j int, l *lane, t grantToken, records []*v.ClusterRecord) *v.PullResponse {
	l.Generation++
	now := g.clockNow().UTC()
	t.Source, t.Subscriber, t.Nonce, t.Shard, t.Generation = g.source, name, cmp.Or(l.request, rand.Text()), j, l.Generation
	l.Active = &grant{grantToken: t, Issued: now, Expires: now.Add(lease)}
	if t.End > l.Delivered {
		l.Delivered, l.DeliveredTo = t.End, t.Stop
	}

	tx.Set(g.key(j, "lane", name), encodeLane(*l))
	out := v.PullResponse_builder{GrantId: string(encode(l.Active.grantToken)), Records: records}
	if g.maxGrantAge > 0 && g.maxGrantAge < defaultMaxGrantAge {
		out.MaxAgeMillis = max(1, g.maxGrantAge.Milliseconds())
	}
	return out.Build()
}

func (g *gateway) RenewGrant(ctx context.Context, r *v.RenewGrantRequest) (*v.RenewGrantResponse, error) {
	if err := g.changeGrant(ctx, r.GetSubscriber(), r.GetGrantId(), false); err != nil {
		return nil, err
	}
	return v.RenewGrantResponse_builder{GrantId: r.GetGrantId()}.Build(), nil
}

func (g *gateway) ReleaseGrant(ctx context.Context, r *v.ReleaseGrantRequest) (*v.ReleaseGrantResponse, error) {
	if r.GetGrantId() == "" {
		return g.releaseRequest(ctx, r.GetSubscriber(), r.GetRequestId())
	}
	if err := g.changeGrant(ctx, r.GetSubscriber(), r.GetGrantId(), true); err != nil {
		return nil, err
	}
	return &v.ReleaseGrantResponse{}, nil
}

// releaseRequest ends the grant of a pull whose answer was lost.
func (g *gateway) releaseRequest(ctx context.Context, name, request string) (*v.ReleaseGrantResponse, error) {
	if !valid(name) || !valid(request) {
		return nil, invalid()
	}
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.ReleaseGrantResponse, error) {
		running := g.checkRunning(tx, 0)
		lanes := g.readLanes(tx.Snapshot(), name)
		if e := cmp.Or(running(), g.audited(tx)); e != nil {
			return nil, e
		}
		found := false
		for j, raw := range lanes {
			if l, err := readLane(raw.MustGet()); err != nil || !l.holds(request) {
				continue // Another shard can have it, also when this one is damaged.
			}
			ended, err := g.endRequest(tx, j, name, request)
			if err != nil {
				return nil, err
			}
			found = found || ended
		}
		if found {
			return &v.ReleaseGrantResponse{}, nil
		}
		return nil, connect.NewError(connect.CodeAborted, "stale grant")
	})
}

func (l lane) holds(request string) bool {
	return !l.Halted && l.Active != nil && l.Active.Nonce == request
}

// endRequest ends the grant of the request on the shard, if it has one. It
// conflicts with other work on the lane only then. A snapshot is enough to tell:
// before the client runs a transaction again whose commit is unknown, it waits
// until that one can no longer commit.
func (g *gateway) endRequest(tx fdb.Transaction, j int, name, request string) (bool, error) {
	key := g.key(j, "lane", name)
	if l, err := readLane(tx.Snapshot().Get(key).MustGet()); err != nil || !l.holds(request) {
		return false, nil
	}
	l, err := readLane(tx.Get(key).MustGet())
	if err != nil || !l.holds(request) {
		return false, nil // Whoever pulls from the lane reports its damage.
	}
	l.Active = nil
	tx.Set(key, encodeLane(l))
	return true, nil
}

func (g *gateway) changeGrant(ctx context.Context, name, id string, release bool) error {
	var ticket grantToken
	if !valid(name) || len(id) > 8192 || json.Unmarshal([]byte(id), &ticket) != nil || ticket.Shard < 0 || ticket.Shard >= g.shards {
		return invalid()
	}
	_, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		key := g.key(ticket.Shard, "lane", name)
		current := tx.Get(key)
		running := g.checkRunning(tx, ticket.Shard)
		if e := cmp.Or(running(), g.audited(tx)); e != nil {
			return nil, e
		}
		l, err := readLane(current.MustGet())
		if err != nil {
			return nil, err
		}
		if l.Halted {
			return nil, errLaneHalted
		}
		if l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || id != string(encode(l.Active.grantToken)) {
			return nil, connect.NewError(connect.CodeAborted, "stale grant")
		}
		if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
			return nil, gap()
		}
		now := g.clockNow()
		if !now.Add(skew).Before(l.Active.Expires) {
			return nil, connect.NewError(connect.CodeAborted, "expired grant")
		}
		if release {
			l.Active = nil
		} else {
			if l.Frozen {
				return nil, connect.NewError(connect.CodeAborted, "the group changes hands")
			}
			if g.maxGrantAge > 0 && !l.Active.Issued.IsZero() && !now.Before(l.Active.Issued.Add(g.maxGrantAge)) {
				return nil, connect.NewError(connect.CodeAborted, "grant max age reached")
			}
			l.Active.Expires = now.UTC().Add(lease)
		}
		tx.Set(key, encodeLane(l))
		return &struct{}{}, nil
	})
	return err
}

func (g *gateway) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	_, err := g.ack(ctx, r, false)
	if err != nil {
		return nil, err
	}
	return new(v.AckResponse), nil
}

// ack can move directly to the next grant on the same shard. A failed
// transaction leaves the old page eligible for redelivery after expiry.
func (g *gateway) ack(ctx context.Context, r *v.AckRequest, advance bool) (*v.PullResponse, error) {
	name := r.GetSubscriber()
	var ticket grantToken
	if !valid(name) || len(r.GetGrantId()) > 8192 || json.Unmarshal([]byte(r.GetGrantId()), &ticket) != nil || ticket.Shard < 0 || ticket.Shard >= g.shards {
		return nil, invalid()
	}
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.PullResponse, error) {
		key := g.key(ticket.Shard, "lane", name)
		current := tx.Get(key)
		running := g.checkRunning(tx, ticket.Shard)
		var limit fdb.FutureByteSlice
		if advance {
			limit = tx.Get(g.limitKey(ticket.Shard, name))
		}
		// Launch both reads together. Concurrent appends can only raise the tail.
		var counter fdb.FutureByteSlice
		if advance {
			counter = tx.Snapshot().Get(g.key(ticket.Shard, "counter"))
		}
		if e := cmp.Or(running(), g.audited(tx)); e != nil {
			return nil, e
		}
		l, err := readLane(current.MustGet())
		if err != nil {
			return nil, err
		}
		if l.Halted {
			return nil, errLaneHalted
		}
		if l.Active == nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Generation != l.Generation || ticket.After != l.Checkpoint || r.GetGrantId() != string(encode(l.Active.grantToken)) {
			return nil, connect.NewError(connect.CodeAborted, "stale grant")
		}
		if !g.validLane(l, ticket.End) || ticket.Start != l.Position {
			return nil, gap()
		}
		if ticket.CatchUp != nil {
			if !g.clockNow().Add(skew).Before(l.Active.Expires) {
				return nil, connect.NewError(connect.CodeAborted, "expired grant")
			}
			l.Active = nil
			tx.Set(key, encodeLane(l))
			return new(v.PullResponse), g.settle(tx, ticket, l, r)
		}
		if _, e := g.stamp(ticket.Shard, ticket.Stop); e != nil {
			return nil, gap()
		}
		expires := l.Active.Expires
		l.Position = l.Active.Stop
		if !g.clockNow().Add(skew).Before(expires) {
			return nil, connect.NewError(connect.CodeAborted, "expired grant")
		}
		l.Checkpoint = l.Active.End
		if pos := r.GetThroughPosition(); pos != "" {
			// Count physical entries up to this event, including deleted rows.
			records, err := g.stampedPage(tx, ticket.Shard, ticket.Start, int(ticket.End-ticket.After), false)
			if err != nil {
				return nil, err
			}
			i := slices.IndexFunc(records, func(rec *v.ClusterRecord) bool { return rec.GetPosition() == pos })
			if i < 0 {
				return nil, invalid()
			}
			if !records[i].HasEvent() {
				return nil, connect.NewError(connect.CodeAborted, "grant position deleted")
			}
			l.Checkpoint = ticket.After + uint64(i+1)
			l.Position = pos
		} else if r.HasBlocked() {
			l.Checkpoint, l.Position = ticket.After, ticket.Start
		}
		l.Active = nil
		if l.Failed || r.HasBlocked() || len(r.GetPark()) > 0 || len(l.Effects) > 0 {
			tx.Set(key, encodeLane(l))
			if err := g.settle(tx, ticket, l, r); err != nil {
				return nil, err
			}
			if l, err = readLane(tx.Get(key).MustGet()); err != nil {
				return nil, err
			}
		}
		if advance {
			tail, e := g.total(counter.MustGet())
			if e != nil || tail < l.Checkpoint {
				return nil, gap()
			}
			if tail, e = reach(limit.MustGet(), tail); e != nil {
				return nil, e
			}
			if !l.Paused && !l.Frozen && tail > l.Checkpoint {
				if l.Generation == math.MaxUint64 {
					return nil, gap()
				}
				var parks cellstate.Parks
				if l.Parked > 0 {
					if parks, e = g.parks(tx.Snapshot(), ticket.Shard, g.parkRows(tx.Snapshot(), ticket.Shard, name)); e != nil {
						return nil, e
					}
					l.recount(parks, g.clockNow())
				}
				p, e := g.reserve(tx, name, ticket.Shard, l, tail, counter.MustGet(), parks)
				if e != nil {
					return nil, e
				}
				if !g.clockNow().Add(skew).Before(expires) {
					return nil, connect.NewError(connect.CodeAborted, "expired grant")
				}
				return p, nil
			}
		}
		tx.Set(key, encodeLane(l))
		return new(v.PullResponse), nil
	})
}

func (g *gateway) CaptureReplay(ctx context.Context, r *v.CaptureReplayRequest) (*v.CaptureReplayResponse, error) {
	if typ := r.GetStreamType(); typ != "" {
		if !valid(typ) {
			return nil, invalid()
		}
	}
	if err := g.checkResume(ctx, r.GetResumePositions()); err != nil {
		return nil, err
	}
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.CaptureReplayResponse, error) {
		tails := make([]fdb.FutureByteSlice, g.shards)
		for j := range g.shards {
			tails[j] = tx.Get(g.key(j, "counter"))
		}
		if e := g.audited(tx); e != nil {
			return nil, e
		}
		var cuts []*v.ReplayCut
		for j := range g.shards {
			n, err := g.total(tails[j].MustGet())
			if err != nil {
				return nil, err
			}
			if n == 0 {
				continue
			}
			prefix := g.key(j, "log")
			rng, err := fdb.PrefixRange(prefix)
			if err != nil {
				return nil, err
			}
			rows := tx.GetRange(rng, fdb.RangeOptions{Limit: 1, Reverse: true}).GetSliceOrPanic()
			if len(rows) != 1 {
				return nil, gap()
			}
			s, err := g.decodeLogRow(j, prefix, rows[0], new(v.ClusterRecord))
			if err != nil {
				return nil, err
			}
			cuts = append(cuts, v.ReplayCut_builder{
				Source:      g.source,
				Shard:       int32(j),
				EndPosition: g.position(j, s.Bytes()),
			}.Build())
		}
		return v.CaptureReplayResponse_builder{Cuts: cuts}.Build(), nil
	})
}

func (g *gateway) ReadReplay(ctx context.Context, r *v.ReadReplayRequest) (*v.ReadReplayResponse, error) {
	return g.readReplay(ctx, r, true)
}

func (g *gateway) readReplay(ctx context.Context, r *v.ReadReplayRequest, audit bool) (*v.ReadReplayResponse, error) {
	typ := r.GetStreamType()
	if typ != "" {
		if !valid(typ) {
			return nil, invalid()
		}
	}
	if r.GetSource() != g.source || r.GetShard() < 0 || int(r.GetShard()) >= g.shards || r.GetEndPosition() == "" {
		return nil, invalid()
	}
	j := int(r.GetShard())
	endStamp, err := g.stamp(j, r.GetEndPosition())
	if err != nil {
		return nil, g.refuse(ctx, err)
	}
	var afterStamp tuple.Versionstamp
	hasAfter := r.GetAfterPosition() != ""
	if hasAfter {
		afterStamp, err = g.stamp(j, r.GetAfterPosition())
		if err != nil {
			return nil, g.refuse(ctx, err)
		}
	}
	limit := widePageSize
	if reqLimit := int(r.GetLimit()); reqLimit > 0 && reqLimit < limit {
		limit = reqLimit
	}
	return read(ctx, g, func(tx fdb.ReadTransaction) (*v.ReadReplayResponse, error) {
		if hasAfter && bytes.Compare(afterStamp.Bytes(), endStamp.Bytes()) >= 0 {
			return v.ReadReplayResponse_builder{NextPosition: r.GetEndPosition(), Done: true}.Build(), nil
		}
		if audit {
			if e := g.audited(tx); e != nil {
				return nil, e
			}
		}
		prefix := g.key(j, "log")
		rng, err := fdb.PrefixRange(prefix)
		if err != nil {
			return nil, err
		}
		if hasAfter {
			rng.Begin = append(g.key(j, "log", afterStamp), 0)
		}
		rng.End = append(g.key(j, "log", endStamp), 0)
		iter := tx.GetRange(rng, fdb.RangeOptions{Limit: limit, Mode: fdb.StreamingModeLarge}).Iterator()
		erasing := g.erasing(tx, j)
		pending, err := g.pendingDelete(tx, j)
		if err != nil {
			return nil, err
		}
		erased, err := erasing()
		if err != nil {
			return nil, err
		}
		var records []*v.ClusterRecord
		var lastStamp tuple.Versionstamp
		var lastPos string
		scanned, size := 0, 0
		capped := false
		for scanned < limit {
			if !iter.Advance() {
				break
			}
			row := iter.MustGet()
			size += len(row.Value)
			if scanned >= pageSize && size > pageSize*maxValue {
				capped = true
				break
			}
			rec := new(v.ClusterRecord)
			s, err := g.decodeLogRow(j, prefix, row, rec)
			if err != nil {
				return nil, err
			}
			pos := g.position(j, s.Bytes())
			rec.SetPosition(pos)
			lastStamp, lastPos = s, pos
			scanned++
			if rec.HasEvent() && (pending == nil || pending.Ref != streamRef(rec)) && !erased[streamRef(rec)] && (typ == "" || rec.GetStreamType() == typ) {
				records = append(records, rec)
			}
		}
		done := scanned == 0 || (!capped && scanned < limit) || bytes.Compare(lastStamp.Bytes(), endStamp.Bytes()) >= 0
		if done {
			lastPos = r.GetEndPosition()
		}
		return v.ReadReplayResponse_builder{Records: records, NextPosition: lastPos, Done: done}.Build(), nil
	})
}

func (g *gateway) StartSubscriber(ctx context.Context, r *v.StartSubscriberRequest) (*v.StartSubscriberResponse, error) {
	name, version := r.GetSubscriber(), r.GetHandlerVersion()
	if !valid(name) {
		return nil, invalid()
	}
	if err := cellstate.ValidateVersion(version); err != nil {
		return nil, err
	}
	contract, err := cellstate.Registration(r)
	if err != nil {
		return nil, err
	}
	from := r.GetFromSubscriber()
	if r.HasFromSubscriber() && (!valid(from) || from == name) {
		return nil, invalid()
	}
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.StartSubscriberResponse, error) {
		// A halt writes to every shard. One of them tells.
		running := g.checkRunning(tx, 0)
		s, err := g.subscriber(tx, name)
		if e := cmp.Or(running(), err); e != nil {
			return nil, e
		}
		lanes := s.lanes
		// A halted lane does not refuse the registration. Its own shard waits
		// for the operator, and the others can go on after a restart.
		registration, err := contract.Register(s.contract, s.owners())
		if err != nil {
			return nil, err
		}
		if len(contract.Processors) > 0 {
			if err := g.bindProcessors(tx, contract.Processors, name); err != nil {
				return nil, err
			}
		}
		copied := make([][]*v.StateChange, len(lanes))
		if from != "" && slices.ContainsFunc(lanes, func(l subscriberLane) bool { return l.Unstarted }) {
			if err := g.copyPositions(tx, r, lanes, copied); err != nil {
				return nil, err
			}
		}
		out := v.StartSubscriberResponse_builder{ContractId: contract.ID}
		first := slices.ContainsFunc(lanes, func(l subscriberLane) bool { return l.Unstarted })
		for j := range lanes {
			l := &lanes[j]
			if !l.Unstarted {
				continue
			}
			l.ContractID = contract.ID
			l.Unstarted = false
			l.changed = true
			if s.contract.GetVersion() != 0 {
				// A lane that a registered group lost can have delivered every
				// event.
				if l.Delivered, l.DeliveredTo, err = g.lastEvent(tx.Snapshot(), j); err != nil {
					return nil, err
				}
			}
			if !r.GetFromNow() {
				l.Start = startAfter(l.Position)
				continue
			}
			// Both the count and the position must belong to the same read
			// version. Concurrent appends need not conflict with registration.
			if l.Checkpoint, l.Position, err = g.lastEvent(tx.Snapshot(), j); err != nil {
				return nil, err
			}
			l.Start = startAfter(l.Position)
		}
		if version > lanes[0].HandlerVersion {
			if err := g.moveVersion(tx, name, lanes, version); err != nil {
				return nil, err
			}
		}
		g.writeLanes(tx, name, lanes)
		g.recordStart(tx, name, s, contract.ID)
		copied[0] = append(copied[0], registration...)
		for j, changes := range copied {
			if len(changes) == 0 {
				continue
			}
			if _, err := g.applyState(tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build()); err != nil {
				return nil, err
			}
		}
		if err := emission.Accept(&emissionTx{g: g, tx: tx}, r, first); err != nil {
			return nil, err
		}
		out.HandlerVersion = lanes[0].HandlerVersion
		return out.Build(), nil
	})
}

func (g *gateway) PauseSubscriber(ctx context.Context, r *v.PauseSubscriberRequest) (*v.PauseSubscriberResponse, error) {
	name, paused := r.GetSubscriber(), r.GetPaused()
	if !valid(name) {
		return nil, invalid()
	}
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.PauseSubscriberResponse, error) {
		// A halt writes to every shard. One of them tells.
		running := g.checkRunning(tx, 0)
		s, err := g.subscriber(tx, name)
		if e := cmp.Or(running(), err); e != nil {
			return nil, e
		}
		lanes := s.lanes
		if !slices.ContainsFunc(lanes, func(l subscriberLane) bool { return l.Paused != paused }) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "subscriber already in requested state")
		}
		marker := cellstate.Marker{Paused: paused, HandlerVersion: lanes[0].HandlerVersion}
		if err := g.mark(tx, name, lanes, marker, cellstate.PauseAudit(name, r.GetActor(), paused)...); err != nil {
			return nil, err
		}
		g.writeLanes(tx, name, lanes)
		return &v.PauseSubscriberResponse{}, nil
	})
}

func (g *gateway) SetHandlerVersion(ctx context.Context, r *v.SetHandlerVersionRequest) (*v.SetHandlerVersionResponse, error) {
	name, version := r.GetSubscriber(), r.GetHandlerVersion()
	if !valid(name) {
		return nil, invalid()
	}
	if err := cellstate.ValidateVersion(version); err != nil {
		return nil, err
	}
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*v.SetHandlerVersionResponse, error) {
		// A halt writes to every shard. One of them tells.
		running := g.checkRunning(tx, 0)
		s, err := g.subscriber(tx, name)
		if e := cmp.Or(running(), err); e != nil {
			return nil, e
		}
		lanes := s.lanes
		if err := cellstate.CheckUnfixed(name, s.contract, s.owners()); err != nil {
			return nil, err
		}
		if !cellstate.Started(s.owners()) || lanes[0].HandlerVersion == version {
			return nil, cellstate.VersionUnchanged()
		}
		if err := g.moveVersion(tx, name, lanes, version, cellstate.VersionAudit(name, r.GetActor(), version)...); err != nil {
			return nil, err
		}
		g.writeLanes(tx, name, lanes)
		return &v.SetHandlerVersionResponse{}, nil
	})
}

// copyPositions gives the unstarted lanes the checkpoints of another
// subscriber. Its workers can go on acknowledging: any of its positions at
// one read version will do. The events its parked streams wait for go along.
func (g *gateway) copyPositions(tx fdb.Transaction, r *v.StartSubscriberRequest, lanes []subscriberLane, copied [][]*v.StateChange) error {
	name, from := r.GetSubscriber(), r.GetFromSubscriber()
	reads := g.probeLanes(tx, from, 0, len(lanes))
	contract, err := g.readState(tx, 0, []string{cellstate.ContractKey(from)})
	if err != nil {
		return err
	}
	owners, err := g.startOwner(tx, from)
	if err != nil {
		return err
	}
	for _, p := range reads {
		if raw := p.lane.MustGet(); raw != nil {
			owners = append(owners, owner(raw))
		}
	}
	if err := cellstate.CheckSource(r, contract[0], owners); err != nil {
		return err
	}
	for j, p := range reads {
		if !lanes[j].Unstarted {
			continue
		}
		tail, err := g.total(p.counter.MustGet())
		if err != nil {
			return err
		}
		raw := p.lane.MustGet()
		source, err := readLane(raw)
		if err != nil {
			return err
		}
		if source.Halted {
			return errLaneHalted
		}
		if raw == nil || source.Unstarted {
			if tail > 0 {
				return cellstate.SourceNotStarted(from)
			}
			continue
		}
		if g.damaged(j, raw, tail) {
			return gap() // The audit has not halted it yet.
		}
		lanes[j].Checkpoint, lanes[j].Position = source.Checkpoint, source.Position
		if source.Parked > 0 || source.Failed {
			// This read conflicts with the deletion of a parked stream.
			parks, err := g.parks(tx, j, g.parkRows(tx, j, from))
			if err != nil {
				return err
			}
			entries, err := g.readState(tx, j, []string{cellstate.Failing(from)})
			if err != nil {
				return err
			}
			if copied[j], err = parks.Copy(name, entries[0], g.clockNow().UTC()); err != nil {
				return err
			}
		}
	}
	return nil
}

// subscriberLane is one shard's lane in a change to the whole subscriber.
type subscriberLane struct {
	lane
	changed bool
	// missing tells that no row is stored.
	missing bool
}

// subscriber is what registration and administration read of one.
type subscriber struct {
	lanes []subscriberLane
	// contract is the entry of ContractKey.
	contract *v.StateEntry
	// start is the record of its first start, or nothing.
	start []cellstate.Owner
	// damaged names the records that cannot be read, apart from the lanes. Each
	// is left out above.
	damaged         []error
	contractDamaged bool
}

// owners collects what the lanes and the start record say about the contract.
func (s subscriber) owners() []cellstate.Owner {
	owners := slices.Clone(s.start)
	for _, l := range s.lanes {
		if !l.missing {
			owners = append(owners, l.owner())
		}
	}
	return owners
}

func (l lane) owner() cellstate.Owner {
	return cellstate.Owner{ContractID: l.ContractID, Started: !l.Unstarted, Frozen: l.Frozen, Damaged: l.Halted}
}

// owner reads a stored lane. A damaged one had started.
func owner(raw []byte) cellstate.Owner {
	l, err := readLane(raw)
	if err != nil {
		l = halted(raw)
	}
	return l.owner()
}

// startRecord stays when an operator clears the lanes of a subscriber. It is on
// shard zero, where a pull looks only for a lane that is missing.
type startRecord struct{ ContractID string }

// startOwner reads the start record as if it were a lane.
func (g *gateway) startOwner(tx fdb.ReadTransaction, name string) ([]cellstate.Owner, error) {
	raw := tx.Get(g.key(0, "started", name)).MustGet()
	if raw == nil {
		return nil, nil
	}
	var start startRecord
	if json.Unmarshal(raw, &start) != nil {
		return nil, cellstate.StartDamaged(name)
	}
	return []cellstate.Owner{{ContractID: start.ContractID, Started: true, Start: true}}, nil
}

func (g *gateway) recordStart(tx fdb.Transaction, name string, s subscriber, contractID string) {
	if s.start == nil {
		tx.Set(g.key(0, "started", name), encode(startRecord{contractID}))
	}
}

// subscriber reads every lane, with the missing ones unstarted, the
// entry of the contract and the start record. The pause, the handler version
// and the epoch are the same on every lane. A lane that is damaged or missing
// takes them from the marker, or from another lane if that is lost, so any lane
// can speak for the subscriber.
func (g *gateway) subscriber(tx fdb.ReadTransaction, name string) (subscriber, error) {
	s := g.subscriberWith(tx, tx, name)
	return s, joinDamage(s.damaged)
}

// joinDamage makes one error that names every damaged record, or nil.
func joinDamage(errs []error) error {
	if len(errs) == 0 {
		return nil
	}
	texts := make([]string, len(errs))
	for i, err := range errs {
		texts[i] = err.Error()
		if ce, ok := errors.AsType[*connect.Error](err); ok {
			texts[i] = ce.Message()
		}
	}
	return connect.NewError(connect.CodeDataLoss, strings.Join(texts, "; "))
}

// subscriberWith reads the lanes in a way of its own, and all other records
// even if one is damaged.
func (g *gateway) subscriberWith(tx, lanes fdb.ReadTransaction, name string) subscriber {
	reads := g.readLanes(lanes, name)
	keys := cellstate.SubscriberKeys(name)
	control := []fdb.FutureByteSlice{tx.Get(g.key(0, "state", keys[0])), tx.Get(g.key(0, "state", keys[1]))}
	var s subscriber
	marker := new(v.GetStateResponse)
	entry, err := g.stateEntry(tx, 0, keys[0], control[0].MustGet())
	if err == nil {
		marker, err = cellstate.Snapshot(nil, entry, g.log.Restored())
	}
	if err != nil {
		s.damaged = append(s.damaged, connect.Errorf(connect.CodeDataLoss, "the state entry %q of subscriber %q is damaged", keys[0], name))
	}
	s.lanes = subscriberLanes(reads, marker)
	if s.contract, err = g.stateEntry(tx, 0, keys[1], control[1].MustGet()); err != nil {
		s.contractDamaged = true
		s.damaged = append(s.damaged, cellstate.ContractDamaged(name))
	}
	if s.start, err = g.startOwner(tx, name); err != nil {
		s.damaged = append(s.damaged, err)
	}
	return s
}

func (g *gateway) readLanes(tx fdb.ReadTransaction, name string) []fdb.FutureByteSlice {
	reads := make([]fdb.FutureByteSlice, g.shards)
	for j := range reads {
		reads[j] = tx.Get(g.key(j, "lane", name))
	}
	return reads
}

func subscriberLanes(reads []fdb.FutureByteSlice, marker *v.GetStateResponse) []subscriberLane {
	lanes := make([]subscriberLane, len(reads))
	paused, version, epoch := marker.GetPaused(), marker.GetHandlerVersion(), marker.GetGeneration()
	frozen := false
	for _, f := range reads {
		l, err := readLane(f.MustGet())
		if err != nil || l.Halted {
			continue
		}
		frozen = frozen || l.Frozen
		if l.Epoch > epoch && marker.GetGeneration() == 0 {
			paused, version, epoch = l.Paused, l.HandlerVersion, l.Epoch
		}
	}
	for j, f := range reads {
		raw := f.MustGet()
		l, err := readLane(raw)
		if err != nil {
			l = halted(raw)
		}
		if raw == nil {
			l.Generation = 1
			l.Unstarted = true
		}
		if l.Unstarted || l.Halted {
			l.Paused, l.Frozen, l.HandlerVersion, l.Epoch = paused, frozen, version, epoch
		}
		lanes[j] = subscriberLane{lane: l, missing: raw == nil}
	}
	return lanes
}

// startLanes starts every shard with the subscriber's first grant, so that
// deletion protects the unread events of all of them.
func (g *gateway) startLanes(tx fdb.Transaction, name string, s subscriber) []subscriberLane {
	for i := range s.lanes {
		if l := &s.lanes[i]; l.Unstarted {
			l.Unstarted, l.Start, l.changed = false, fromFirst, true
		}
	}
	g.writeLanes(tx, name, s.lanes)
	g.recordStart(tx, name, s, "")
	return s.lanes
}

func (g *gateway) writeLanes(tx fdb.Transaction, name string, lanes []subscriberLane) {
	for j, l := range lanes {
		if l.changed && l.missing {
			g.forgetDelivery(tx, j, name)
		}
		if l.changed {
			g.setBack(tx, j, name)
			tx.Set(g.key(j, "lane", name), encodeLane(l.lane))
		}
	}
}

// A transaction that relies on how far a subscriber has got must not conflict
// with its deliveries: they write its lanes all the time, but never take back
// what they have passed. relyOn makes it conflict only with the writes that can,
// which call setBack. Neither stores anything under the key.
func (g *gateway) laneBack(j int, name string) fdb.Key { return g.key(j, "lane-back", name) }

// relyOn returns the transaction to read the lane with.
func (g *gateway) relyOn(tx fdb.Transaction, j int, name string) (fdb.ReadTransaction, error) {
	return tx.Snapshot(), tx.AddReadConflictKey(g.laneBack(j, name))
}

// setBack belongs to every write of a lane that is not the grant, renewal or
// acknowledgement of a delivery, and to those that park a stream.
func (g *gateway) setBack(tx fdb.Transaction, j int, name string) {
	if err := tx.AddWriteConflictKey(g.laneBack(j, name)); err != nil {
		panic(err) // Like a failed read, for Transact to recover.
	}
}

// forgetDelivery clears the failures, parked streams and inherited streams of a
// subscriber on one shard. An operator who clears a lane leaves them behind.
// They describe a position that is lost, so a new lane must not count them.
// Steps stay, because their effects took place.
func (g *gateway) forgetDelivery(tx fdb.Transaction, j int, name string) {
	failing := cellstate.Failing(name)
	tx.Clear(g.key(j, "state", failing))
	tx.ClearRange(tupleChildren(g.key(j, "state", []byte(failing))))
	for _, root := range []string{cellstate.ParkedRoot(name), cellstate.InheritedRoot(name)} {
		// A long value goes on under the same key as a byte string.
		tx.ClearRange(statePrefix(g.key(j, "state", root)))
		tx.ClearRange(statePrefix(g.key(j, "state", []byte(root))))
	}
}

// moveVersion revokes active grants by changing their identity. The leases
// stay, so the old handlers have time to stop before the next delivery.
func (g *gateway) moveVersion(tx fdb.Transaction, name string, lanes []subscriberLane, version uint64, audit ...*v.StateChange) error {
	for j := range lanes {
		if a := lanes[j].Active; a != nil {
			a.Nonce = rand.Text()
		}
	}
	return g.mark(tx, name, lanes, cellstate.Marker{Paused: lanes[0].Paused, HandlerVersion: version}, audit...)
}

// mark writes the marker of a subscriber and gives every lane the same state. A
// failure counts only in the generation of the marker, and a delivery takes the
// one of its lane.
func (g *gateway) mark(tx fdb.Transaction, name string, lanes []subscriberLane, m cellstate.Marker, audit ...*v.StateChange) error {
	var reached uint64
	for _, l := range lanes {
		reached = max(reached, l.Epoch)
	}
	generation, _, err := g.heldMarker(tx, name, reached)
	if err != nil {
		return err
	}
	for j := range lanes {
		g.setControl(&lanes[j], m, generation+1)
	}
	_, err = g.applyState(tx, cellstate.Mark(name, m, audit...))
	return err
}

func (g *gateway) setControl(l *subscriberLane, m cellstate.Marker, generation uint64) {
	l.Paused, l.HandlerVersion, l.Epoch, l.changed = m.Paused, m.HandlerVersion, generation, true
	l.Lane = l.Restart(g.clockNow().UTC())
}

// lastEvent returns the count and the position of the last event of a shard.
func (g *gateway) lastEvent(tx fdb.ReadTransaction, j int) (uint64, string, error) {
	n, err := g.total(tx.Get(g.key(j, "counter")).MustGet())
	if err != nil || n == 0 {
		return 0, "", err
	}
	last, err := g.lastPosition(tx, j)
	return n, last, err
}

func (g *gateway) lastPosition(tx fdb.ReadTransaction, j int) (string, error) {
	prefix := g.key(j, "log")
	rng, err := fdb.PrefixRange(prefix)
	if err != nil {
		return "", err
	}
	rows := tx.GetRange(rng, fdb.RangeOptions{Limit: 1, Reverse: true}).GetSliceOrPanic()
	if len(rows) != 1 {
		return "", gap()
	}
	s, err := g.decodeLogRow(j, prefix, rows[0], new(v.ClusterRecord))
	if err != nil {
		return "", err
	}
	return g.position(j, s.Bytes()), nil
}

// bindProcessors reads every owner at one read version. A racing registration
// conflicts with these reads and retries before it can install any lanes.
func (g *gateway) bindProcessors(tx fdb.Transaction, ids []string, name string) error {
	reads := make([]fdb.FutureByteSlice, len(ids))
	for i, id := range ids {
		reads[i] = tx.Get(g.key(0, "processor", id))
	}
	for i, id := range ids {
		owner := reads[i].MustGet()
		if owner == nil {
			g.own(tx, id, name)
		} else if string(owner) != name {
			return cellstate.AlreadyOwned(id, name, string(owner))
		}
	}
	return nil
}
