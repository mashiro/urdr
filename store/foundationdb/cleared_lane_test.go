package foundationdb

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
)

// clearedCell has the events a1, a2 and b1 on shard zero. The reactor "source"
// has passed them and parked a2. The reactor "copy" started from it, failed on
// a2 as well and then lost its lane there.
type clearedCell struct {
	*haltCell
	clock     *testClock
	streams   map[string]string // By the letter of its events.
	names     map[string]string // Of events, by position.
	positions map[string]string // By the name of the event.
	tokens    map[string]string
	grant     string // Held by a worker of the copy since before the damage.
}

func openClearedCell(t *testing.T) *clearedCell {
	t.Helper()
	h := openHaltCell(t)
	c := &clearedCell{haltCell: h, clock: newTestClock(time.Now()), streams: map[string]string{"a": h.ids[0]},
		names: map[string]string{h.positions[0]: "a1"}, positions: map[string]string{"a1": h.positions[0]}, tokens: map[string]string{"a1": h.tokens[0]}}
	c.setClock(c.clock.Now)
	for i := 0; c.streams["b"] == ""; i++ {
		if id := "b" + strconv.Itoa(i); c.shard(store.StreamRef{Type: "cart", ID: id}) == 0 {
			c.streams["b"] = id
		}
	}
	c.write("a2")
	c.write("b1")
	c.register("source", nil, 0)
	if got := c.take("source", "a2"); !slices.Equal(got, []string{"a1", "a2", "b1"}) {
		t.Fatal(got)
	}
	c.copy("copy")
	c.copy("copy2")
	c.statuses("before the damage", map[string]v.PassedResponse_Status{"a1": outOfRange, "a2": waiting, "b1": outOfRange})
	if got := c.take("copy", "a2"); !slices.Equal(got, []string{"a2"}) {
		t.Fatal(got)
	}
	c.clock.Add(time.Second)
	d, err := c.pull(0, "copy", "", 0)
	c.granted("a2 again", d, err)
	c.grant = d.GetGrant().GetGrantId()

	c.set("copy", []byte("corrupt"))
	c.audit()
	for name, token := range c.tokens {
		_, err := c.Passed(t.Context(), v.PassedRequest_builder{Subscriber: "copy", Token: token}.Build())
		c.want(name+" on the halted lane", err, connect.CodeDataLoss)
	}
	c.want("the old grant on the halted lane", c.ackOld(), connect.CodeDataLoss)
	c.set("copy", nil)
	c.statuses("without a lane", map[string]v.PassedResponse_Status{"a1": waiting, "a2": waiting, "b1": waiting})
	c.want("the old grant without a lane", c.ackOld(), connect.CodeAborted)
	return c
}

const (
	waiting    = v.PassedResponse_STATUS_WAITING
	passed     = v.PassedResponse_STATUS_PASSED
	outOfRange = v.PassedResponse_STATUS_OUT_OF_RANGE
)

// longError does not fit into one value of the database.
var longError = strings.Repeat("x", 2*maxValue)

// write commits an event named by its stream and version.
func (c *clearedCell) write(name string) {
	c.t.Helper()
	version, err := strconv.ParseUint(name[1:], 10, 64)
	if err != nil {
		c.t.Fatal(err)
	}
	out, err := c.CommitDecision(c.t.Context(), decision(c.streams[name[:1]], name, version-1, 1))
	if err != nil {
		c.t.Fatal(err)
	}
	c.tokens[name], c.positions[name] = out.GetToken(), tokens.End(c.t, out.GetToken())
	c.names[c.positions[name]] = name
}

func (c *clearedCell) copy(name string) {
	c.t.Helper()
	if _, err := c.StartSubscriber(c.t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, FromSubscriber: new("source")}.Build()); err != nil {
		c.t.Fatal(err)
	}
}

func (c *clearedCell) ackOld() error {
	_, err := c.Ack(c.t.Context(), v.AckRequest_builder{Subscriber: "copy", GrantId: c.grant}.Build())
	return err
}

// take acknowledges the next grant, except for one event whose stream it parks.
// It returns what the grant held.
func (c *clearedCell) take(name, fails string) []string {
	c.t.Helper()
	c.clock.Add(time.Second)
	d, err := c.pull(0, name, "", 0)
	if err != nil || d.GetSuperseded() {
		c.t.Fatal(name, d, err)
	}
	if d.GetGrant().GetGrantId() == "" {
		return nil
	}
	ack := v.AckRequest_builder{Subscriber: name, GrantId: d.GetGrant().GetGrantId(), MaxBackoffMillis: 1}
	var got []string
	for _, rec := range d.GetGrant().GetRecords() {
		event := c.names[rec.GetPosition()]
		got = append(got, event)
		if event == fails {
			ack.Park = []*v.ParkedEvent{v.ParkedEvent_builder{Position: rec.GetPosition(), Error: longError}.Build()}
		}
	}
	if _, err := c.Ack(c.t.Context(), ack.Build()); err != nil {
		c.t.Fatal(err)
	}
	return got
}

func (c *clearedCell) statuses(when string, want map[string]v.PassedResponse_Status) {
	c.t.Helper()
	for _, name := range slices.Sorted(maps.Keys(want)) {
		got, err := c.Passed(c.t.Context(), v.PassedRequest_builder{Subscriber: "copy", Token: c.tokens[name]}.Build())
		if err != nil || got.GetStatus() != want[name] {
			c.t.Errorf("%s: %s = %v, %v, want %v", when, name, got.GetStatus(), err, want[name])
		}
	}
}

// rows counts what is stored of the failures of a subscriber on shard zero.
func (c *clearedCell) rows(name string) int {
	c.t.Helper()
	n, err := c.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		n := 0
		for _, key := range []fdb.Key{c.key(0, "state", cellstate.ParkedRoot(name)), c.key(0, "state", []byte(cellstate.ParkedRoot(name)))} {
			n += len(tx.GetRange(statePrefix(key), fdb.RangeOptions{}).GetSliceOrPanic())
		}
		return n, nil
	})
	if err != nil {
		c.t.Fatal(err)
	}
	return n.(int)
}

// What a subscriber got before an operator cleared its lane says nothing about
// what it gets after the next start.
func TestClearedLaneForgetsItsFormerRange(t *testing.T) {
	start := func(fromNow bool) func(c *clearedCell) {
		return func(c *clearedCell) {
			c.t.Helper()
			if _, err := c.StartSubscriber(c.t.Context(), v.StartSubscriberRequest_builder{Subscriber: "copy", FromNow: &fromNow}.Build()); err != nil {
				c.t.Fatal(err)
			}
		}
	}
	starts := map[string]struct {
		start func(c *clearedCell)
		gets  []string // Of the events before the start.
	}{
		"from now":           {start(true), nil},
		"from the beginning": {start(false), []string{"a1", "a2", "b1"}},
		"by a pull": {func(c *clearedCell) {
			if got := c.take("copy", "b1"); !slices.Equal(got, []string{"a1", "a2", "b1"}) {
				c.t.Errorf("the first grant holds %v", got)
			}
		}, []string{"a1", "a2", "b1"}},
		"from the same source": {func(c *clearedCell) { c.copy("copy") }, []string{"a2"}},
		"from a source that has caught up": {func(c *clearedCell) {
			if got := c.take("source", ""); !slices.Equal(got, []string{"a2"}) {
				c.t.Fatal(got)
			}
			c.copy("copy")
		}, nil},
	}
	between := map[string]func(c *clearedCell){
		"at once": func(*clearedCell) {},
		"after a pause": func(c *clearedCell) {
			for _, paused := range []bool{true, false} {
				if _, err := c.PauseSubscriber(c.t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "copy", Paused: paused}.Build()); err != nil {
					c.t.Fatal(err)
				}
			}
		},
		"after a skip": func(c *clearedCell) {
			_, err := c.client().SkipFailure(c.t.Context(), v.SkipFailureRequest_builder{Subscriber: "copy", Position: c.positions["a2"]}.Build())
			c.want("a skip without a lane", err, connect.CodeFailedPrecondition)
		},
	}
	for name, how := range starts {
		for when, act := range between {
			t.Run(name+" "+when, func(t *testing.T) {
				c := openClearedCell(t)
				act(c)
				how.start(c)
				want := map[string]v.PassedResponse_Status{"a1": outOfRange, "a2": outOfRange, "b1": outOfRange}
				for _, event := range how.gets {
					want[event] = waiting
				}
				if name == "by a pull" {
					want["a1"], want["a2"] = passed, passed
				}
				c.statuses("after the start", want)
				c.want("the old grant after the start", c.ackOld(), connect.CodeAborted)

				// Parking b1 makes the lane read its parked streams.
				got := map[string]bool{}
				if name == "by a pull" {
					got = map[string]bool{"a1": true, "a2": true}
				} else {
					for _, event := range c.take("copy", "b1") {
						got[event] = event != "b1"
					}
				}
				c.write("a3")
				for range 8 {
					for _, event := range c.take("copy", "") {
						got[event] = true
					}
				}
				for event := range c.tokens {
					want[event] = outOfRange
				}
				for _, event := range append(how.gets, "a3") {
					want[event] = passed
				}
				for event, status := range want {
					if got[event] != (status == passed) {
						t.Errorf("the copy got %v, want %v", got, want)
						break
					}
				}
				c.statuses("at the end", want)
				if l := c.lane("copy"); l.Parked != 0 {
					t.Errorf("the lane counts %d parked streams", l.Parked)
				}
				if n := c.rows("copy"); n != 0 {
					t.Errorf("%d rows of failures are left", n)
				}
				if l := c.lane("copy2"); l.Parked != 1 || c.rows("copy2") == 0 {
					t.Errorf("another subscriber lost its parked stream: %+v", l)
				}
			})
		}
	}
}
