package urdr

import (
	"context"
	"errors"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// A process can be wrong about what it can handle. Then it does not get the events again
// that wait for the same reason, until the contract changes.
func TestAWorkerDropsAnEventThatItCannotHandle(t *testing.T) {
	var knows eventNames
	want := func(names ...string) {
		t.Helper()
		if got := knows.all(); !slices.Equal(got, names) {
			t.Errorf("the worker knows %q, want %q", got, names)
		}
	}
	if !knows.add([]string{"a/2", "a/1"}, 5) || knows.add([]string{"a/1"}, 5) {
		t.Error("the worker does not tell what it learns")
	}
	knows.drop("a/1", 5)
	want("a/2")
	if knows.add([]string{"a/1"}, 5) {
		t.Error("the worker learns under the same contract what it dropped")
	}
	if !knows.add([]string{"a/1"}, 6) {
		t.Error("the worker does not learn under a new contract")
	}
	knows.drop("a/1", 5) // Another worker began under the former contract.
	want("a/1", "a/2")
	knows.drop("a/1", 6)
	knows.learn("a/1", 6)
	want("a/1", "a/2")
}

// The reason why events wait can go. The first one that the worker can handle after all
// tells it to ask for the others.
func TestAWorkerAsksForWhatWaitsLikeAnEventThatItHandled(t *testing.T) {
	stream := func(id string) store.StreamRef { return store.StreamRef{Type: "order", ID: id} }
	unknown := cellatomic.EventUnknown(connect.NewError(connect.CodeUnavailable, "unknown"), cellatomic.EventNeed{Type: "stock", Number: 7}, "9", "here")
	for name, c := range map[string]struct {
		err  error
		want []string
	}{
		"handled": {nil, []string{"stock/7/other"}},
		"unknown": {unknown, nil},
	} {
		t.Run(name, func(t *testing.T) {
			r := &reactor{app: &App{source: "here"}, maxParked: 1, batch: func(context.Context, []store.Record) (int, error) {
				if c.err != nil {
					return 0, c.err
				}
				return 1, nil
			}}
			failure := v.DeliveryFailure_builder{Position: "p", Needs: "stock/7/other", Waiting: true}.Build()
			if _, err := r.deliverCell(t.Context(), []store.Record{{Position: "p", Stream: stream("1")}}, v.PullDeliveryResponse_builder{ParkRoom: 1, Failures: []*v.DeliveryFailure{failure}}.Build(), 5); err != nil {
				t.Fatal(err)
			}
			if got := r.knows.all(); !slices.Equal(got, c.want) {
				t.Errorf("the worker asks for %q, want %q", got, c.want)
			}
		})
	}
}

// A decision may leave out an ignorable event. What has to handle the event may not.
func TestWhatAWorkerCanHandle(t *testing.T) {
	contract := v.EmissionContract_builder{Types: []*v.EmissionType{v.EmissionType_builder{StreamType: "order", Cases: []*v.EmissionCase{
		v.EmissionCase_builder{Name: "noted", Number: 7, Ignorable: true}.Build(),
		v.EmissionCase_builder{Name: "moved", Number: 8}.Build(),
	}}.Build()}}.Build()
	app := &App{emits: []func() *v.EmissionType{func() *v.EmissionType {
		return v.EmissionType_builder{StreamType: "order", Cases: []*v.EmissionCase{v.EmissionCase_builder{Name: "opened", Number: 1}.Build()}}.Build()
	}}}
	for need, want := range map[string]bool{
		"order/1": true, "order/1/code": true, "order/1/other": true, "order/1/code/other": true,
		"order/7": true, "order/7/code": false, "order/7/other": true, "order/7/code/other": false,
		"order/8": false, "order/8/other": false, "order/1/later": false, "order": false, "": false,
	} {
		if got := app.canHandle(contract, need); got != want {
			t.Errorf("the worker can handle %q: %t, want %t", need, got, want)
		}
	}
}

// The end of a wait depends on where the unknown event is.
func TestWhatAnEventWaitsFor(t *testing.T) {
	r := &reactor{app: &App{source: "here"}, maxParked: 1}
	rec := store.Record{Position: "p", Stream: store.StreamRef{Type: "order", ID: "1"}}
	for name, c := range map[string]struct {
		id, source string
		code       bool
		needs      string
		elsewhere  bool
	}{
		"the same stream": {id: "1", source: "here", needs: "order/7"},
		"a View":          {id: "1", source: "here", code: true, needs: "order/7/code"},
		"another stream":  {id: "2", source: "here", needs: "order/7/other", elsewhere: true},
		"a list":          {source: "here", needs: "order/7"},
		"a stream of a Cell of another application": {id: "2", source: "there"},
	} {
		t.Run(name, func(t *testing.T) {
			b := cellBatch{r: r, parked: map[store.StreamRef]bool{}}
			cause := cellatomic.EventUnknown(connect.NewError(connect.CodeUnavailable, "unknown"), cellatomic.EventNeed{Type: "order", Number: 7, Code: c.code}, c.id, c.source)
			b.room = 1
			if blocked, err := b.failed(t.Context(), rec, errors.Join(cause), false); blocked || err != nil || len(b.park) != 1 {
				t.Fatal(blocked, err, b.park)
			}
			if got := b.park[0]; got.GetNeeds() != c.needs || got.GetElsewhere() != c.elsewhere || !got.GetWaiting() {
				t.Errorf("the event is parked as %v", got)
			}
		})
	}
}
