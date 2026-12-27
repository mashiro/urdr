package celltest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/testutil/tokens"
)

// runEmission checks who may store which events. Every refusal has to hold in
// the transaction that commits, whatever the client believes.
func runEmission(t *testing.T, open func(*testing.T) urdr.Cell) {
	for name, check := range map[string]func(*testing.T, *emissionCell){
		"first":          checkEmissionFirst,
		"permit":         checkEmissionPermit,
		"replay":         checkEmissionReplay,
		"extend":         checkEmissionExtend,
		"unused":         checkEmissionUnused,
		"dropped":        checkEmissionDropped,
		"required":       checkEmissionRequired,
		"parked":         checkEmissionParked,
		"owner-record":   checkEmissionOwnerRecord,
		"owner-state":    checkEmissionOwnerState,
		"slow-writer":    checkEmissionSlowWriter,
		"stages":         checkEmissionStages,
		"conversion":     checkEmissionConversion,
		"pull":           checkEmissionPull,
		"claims":         checkEmissionClaims,
		"claims-abort":   checkEmissionClaimConflict,
		"claims-delete":  checkEmissionClaimDeleted,
		"rows":           checkRows,
		"rows-read":      checkRowReads,
		"rows-read-race": checkRowReadRace,
		"rows-prepared":  checkPreparedRowReads,
		"rows-pages":     checkRowPages,
		"rows-order":     checkRowOrder,
		"rows-versions":  checkRowVersions,
		"rows-operation": checkRowOperation,
		"rows-many":      checkManyOutdated,
		"rows-waiting":   checkRowsBesideWaiting,
		"rows-behind":    checkRowsBehind,
		"rows-check":     checkRowsOfOtherCode,
		"rows-unused":    checkUnusedRows,
		"rows-race":      checkRowRace,
	} {
		t.Run(name, func(t *testing.T) {
			c := open(t)
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			e := &emissionCell{Cell: c, t: t}
			e.read()
			check(t, e)
		})
	}
}

// emissionCell is a client that knows the contract and declares it by hand.
type emissionCell struct {
	urdr.Cell
	t        *testing.T
	epoch    string
	state    *v.EmissionState
	contract *v.EmissionContract
	commands int
	// prepared makes the decisions of decided those of prepared requests.
	prepared bool
}

const (
	placed int32 = 1
	paid   int32 = 2
)

var orderCases = map[int32]string{placed: "placed", paid: "paid"}

// orders declares the stream type of these checks.
func orders(edit ...func(*v.EmissionType)) *v.EmissionType {
	t := v.EmissionType_builder{StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: []*v.EmissionCase{
		v.EmissionCase_builder{Number: placed, Name: "placed"}.Build(),
		v.EmissionCase_builder{Number: paid, Name: "paid"}.Build(),
	}}.Build()
	for _, f := range edit {
		f(t)
	}
	return t
}

func declare(t *v.EmissionType, required ...*v.RequiredProcessing) *v.EmissionContract {
	return v.EmissionContract_builder{Types: []*v.EmissionType{t}, Required: required}.Build()
}

// checkEmissionFirst starts many processes of a new application at once. Nobody
// has stored a contract that they could wait for.
func checkEmissionFirst(t *testing.T, e *emissionCell) {
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			declared := declare(orders(func(o *v.EmissionType) { o.SetStreamType(fmt.Sprint("order", i)) }))
			if _, err := e.ExtendEmission(t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: e.epoch, Declared: declared}.Build()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	e.read()
	if n := len(e.contract.GetTypes()); n != 8 {
		t.Errorf("the contract has %d of 8 stream types", n)
	}
}

func (e *emissionCell) read() {
	e.t.Helper()
	out, err := e.ReadEmission(e.t.Context(), &v.ReadEmissionRequest{})
	if err != nil || out.GetSource() == "" || out.GetSourceEpoch() == "" || out.GetState().GetVersion() == 0 {
		e.t.Fatal(out, err)
	}
	e.epoch, e.state, e.contract = out.GetSourceEpoch(), out.GetState(), out.GetContract()
}

// extend also tells the Cell that orders store the given cases from now on.
func (e *emissionCell) extend(declared *v.EmissionContract, stored ...int32) {
	e.t.Helper()
	r := v.ExtendEmissionRequest_builder{SourceEpoch: e.epoch, Declared: declared}.Build()
	if len(stored) > 0 {
		r.SetStored([]*v.StoredCases{v.StoredCases_builder{StreamType: "order", Numbers: stored}.Build()})
	}
	out, err := e.ExtendEmission(e.t.Context(), r)
	if err != nil {
		e.t.Fatal(err)
	}
	e.state, e.contract = out.GetState(), out.GetContract()
}

func (e *emissionCell) begin(id string, declared *v.EmissionContract, ended ...*v.EndedProcessing) (*v.EmissionOperation, error) {
	out, err := e.BeginEmissionChange(e.t.Context(), v.BeginEmissionChangeRequest_builder{SourceEpoch: e.epoch, OperationId: id, Declared: declared, Ended: ended, Actor: operator}.Build())
	return out.GetOperation(), err
}

func (e *emissionCell) mustBegin(id string, declared *v.EmissionContract, ended ...*v.EndedProcessing) *v.EmissionOperation {
	e.t.Helper()
	op, err := e.begin(id, declared, ended...)
	if err != nil {
		e.t.Fatal(err)
	}
	if op.GetStage() != v.EmissionOperation_STAGE_CLOSED || len(op.GetCut()) != e.Shards() {
		e.t.Fatal(op)
	}
	e.read()
	return op
}

func (e *emissionCell) at(op *v.EmissionOperation) *v.EmissionStage {
	return v.EmissionStage_builder{SourceEpoch: e.epoch, OperationId: op.GetId(), Number: op.GetNumber(), Actor: operator}.Build()
}

func (e *emissionCell) activate(op *v.EmissionOperation) error {
	_, err := e.ActivateEmission(e.t.Context(), v.ActivateEmissionRequest_builder{Stage: e.at(op)}.Build())
	return err
}

func (e *emissionCell) abort(op *v.EmissionOperation) error {
	_, err := e.AbortEmission(e.t.Context(), v.AbortEmissionRequest_builder{Stage: e.at(op)}.Build())
	return err
}

func (e *emissionCell) must(err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *emissionCell) want(what string, err error, is func(error) bool) {
	e.t.Helper()
	if err == nil || !is(err) {
		e.t.Fatalf("%s = %v", what, err)
	}
}

var refused = code(connect.CodeFailedPrecondition)

func code(want connect.Code) func(error) bool {
	return func(err error) bool { return connect.CodeOf(err) == want }
}

func (e *emissionCell) permit(t *v.EmissionType) *v.EmissionPermit {
	return v.EmissionPermit_builder{SourceEpoch: e.epoch, Version: e.state.GetVersion(), Rules: emission.Rules(t)}.Build()
}

// event is what an event union with one case encodes to.
func event(number int32) *v.DecidedEvent {
	data := protowire.AppendBytes(protowire.AppendTag(nil, protowire.Number(number), protowire.BytesType), nil)
	return v.DecidedEvent_builder{EventCase: orderCases[number], EventNumber: number, Data: data}.Build()
}

// order returns a new command on a stream at the given version.
func (e *emissionCell) order(t *v.EmissionType, id string, version uint64, numbers ...int32) *v.CommitDecisionRequest {
	e.commands++
	d := v.CommitDecisionRequest_builder{StreamType: "order", StreamId: id, Command: "change", CommandId: fmt.Sprint("k", e.commands),
		ExpectedVersion: version, Emission: e.permit(t)}.Build()
	for _, n := range numbers {
		d.SetEvents(append(d.GetEvents(), event(n)))
	}
	return d
}

func (e *emissionCell) commit(d *v.CommitDecisionRequest) error {
	_, err := e.CommitDecision(e.t.Context(), d)
	return err
}

// shipping registers a group whose one handler, named after it, takes the cases.
func (e *emissionCell) shipping(name string, cases ...string) *v.RequiredProcessing {
	e.t.Helper()
	group := v.GroupContract_builder{Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{ProcessingId: name, StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: cases}.Build(),
	}}.Build()
	if _, err := e.StartSubscriber(e.t.Context(), v.StartSubscriberRequest_builder{Subscriber: name, Contract: group}.Build()); err != nil {
		e.t.Fatal(err)
	}
	return v.RequiredProcessing_builder{Subscriber: name, ContractId: cellstate.ContractID(group), ProcessingId: name, StreamType: "order", Cases: cases}.Build()
}

// drain acknowledges everything for a subscriber.
func (e *emissionCell) drain(r *v.RequiredProcessing) {
	e.t.Helper()
	for {
		out, err := e.PullDelivery(e.t.Context(), v.PullDeliveryRequest_builder{Subscriber: r.GetSubscriber(), ContractId: r.GetContractId()}.Build())
		if err != nil || out.GetSuperseded() {
			e.t.Fatal(out, err)
		}
		if out.GetGrant().GetGrantId() == "" {
			return
		}
		if _, err := e.Ack(e.t.Context(), v.AckRequest_builder{Subscriber: r.GetSubscriber(), GrantId: out.GetGrant().GetGrantId()}.Build()); err != nil {
			e.t.Fatal(err)
		}
	}
}

func checkEmissionPermit(t *testing.T, e *emissionCell) {
	raw := func(typ string) *v.CommitDecisionRequest {
		d := e.order(orders(), "raw", 0, placed)
		d.SetStreamType(typ)
		d.ClearEmission()
		return d
	}
	e.must(e.commit(raw("free")))
	before := e.state.GetVersion()
	e.extend(declare(orders()))
	if e.state.GetVersion() <= before {
		t.Fatal("the contract changed without a new version")
	}
	e.want("a writer that knows no contract", e.commit(raw("order")), emission.IsRefused)
	e.must(e.commit(raw("other")))
	e.must(e.commit(e.order(orders(), "a", 0, placed, paid)))

	bad := func(edit func(*v.CommitDecisionRequest)) error {
		d := e.order(orders(), "a", 2, placed)
		edit(d)
		// A pair checks both of its streams.
		pair := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(orders(), "b", 0, placed), proto.CloneOf(d)}}.Build()
		pair.GetDecisions()[1].SetCommandId(pair.GetDecisions()[0].GetCommandId())
		_, both := e.CommitAtomic(t.Context(), pair)
		one := e.commit(d)
		if connect.CodeOf(one) != connect.CodeOf(both) {
			t.Fatalf("one stream = %v, a pair = %v", one, both)
		}
		return one
	}
	e.want("another epoch", bad(func(d *v.CommitDecisionRequest) { d.GetEmission().SetSourceEpoch("other") }), emission.IsChanged)
	e.want("an older version", bad(func(d *v.CommitDecisionRequest) { d.GetEmission().SetVersion(before) }), emission.IsChanged)
	e.want("other rules", bad(func(d *v.CommitDecisionRequest) { d.GetEmission().SetRules("other") }), emission.IsRefused)
	e.want("an unknown case", bad(func(d *v.CommitDecisionRequest) { d.GetEvents()[0].SetEventCase("shipped") }), emission.IsRefused)
	e.want("an event without a number", bad(func(d *v.CommitDecisionRequest) { d.GetEvents()[0].SetEventNumber(0) }), emission.IsRefused)
	e.want("the body of another case", bad(func(d *v.CommitDecisionRequest) { d.GetEvents()[0].SetData(event(paid).GetData()) }), code(connect.CodeInvalidArgument))
	tag := func(typ protowire.Type) []byte { return protowire.AppendTag(nil, protowire.Number(placed), typ) }
	for what, data := range map[string][]byte{
		"a number":           protowire.AppendVarint(tag(protowire.VarintType), 7),
		"a fixed number":     protowire.AppendFixed64(tag(protowire.Fixed64Type), 7),
		"a relay":            protowire.AppendGroup(tag(protowire.StartGroupType), protowire.Number(placed), nil),
		"a cut-off message":  append(tag(protowire.BytesType), 7),
		"another case too":   append(event(placed).GetData(), event(paid).GetData()...),
		"no case":            {},
		"a number after it":  protowire.AppendVarint(append(event(placed).GetData(), tag(protowire.VarintType)...), 7),
		"a case of the past": protowire.AppendBytes(protowire.AppendTag(nil, 99, protowire.BytesType), nil),
	} {
		e.want("an event whose data is "+what, bad(func(d *v.CommitDecisionRequest) { d.GetEvents()[0].SetData(data) }), code(connect.CodeInvalidArgument))
	}
	history, err := e.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "order", StreamId: "b"}.Build())
	if err != nil || history.GetThroughVersion() != 0 {
		t.Fatal(history, err)
	}
	e.must(e.commit(e.order(orders(), "a", 2, placed)))
}

// checkEmissionReplay returns a saved outcome under a later contract, but not
// to another epoch and not for a stream that is gone.
func checkEmissionReplay(t *testing.T, e *emissionCell) {
	ctx := t.Context()
	e.extend(declare(orders()))
	first := e.order(orders(), "a", 0, paid)
	e.must(e.commit(first))
	owner := e.shipping("shipping", "paid")
	e.mustBegin("require", declare(orders(), owner))
	out, err := e.CommitDecision(ctx, first)
	if err != nil || !out.GetReplayed() || out.GetVersion() != 1 {
		t.Fatal(out, err)
	}
	stale := proto.CloneOf(first)
	stale.GetEmission().SetSourceEpoch("other")
	e.want("a replay from another epoch", e.commit(stale), emission.IsChanged)

	pair := func(a, b string) *v.CommitAtomicRequest {
		r := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(orders(), a, 0, placed), e.order(orders(), b, 0, placed)}}.Build()
		r.GetDecisions()[1].SetCommandId(r.GetDecisions()[0].GetCommandId())
		return r
	}
	for _, gone := range []string{"left", "right"} {
		r := pair(gone+"-left", gone+"-right")
		if _, err := e.CommitAtomic(ctx, r); err != nil {
			t.Fatal(err)
		}
		if _, err := e.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "order", StreamId: gone + "-" + gone, IgnoredSubscribers: []string{"shipping"}}.Build()); err != nil {
			t.Fatal(err)
		}
		_, err := e.CommitAtomic(ctx, r)
		e.want("a replay without the "+gone+" stream", err, code(connect.CodeFailedPrecondition))
		f := r.GetDecisions()[0]
		_, err = e.LookupAtomic(ctx, v.LookupAtomicRequest_builder{First: v.LookupDecisionRequest_builder{StreamType: "order", StreamId: f.GetStreamId(), Command: f.GetCommand(), CommandId: f.GetCommandId()}.Build(),
			SecondStreamType: "order", SecondStreamId: r.GetDecisions()[1].GetStreamId()}.Build())
		e.want("a lookup without the "+gone+" stream", err, code(connect.CodeFailedPrecondition))
	}
	one := e.order(orders(), "gone", 0, placed)
	e.must(e.commit(one))
	if _, err := e.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "order", StreamId: "gone", IgnoredSubscribers: []string{"shipping"}}.Build()); err != nil {
		t.Fatal(err)
	}
	e.want("a replay on a deleted stream", e.commit(one), code(connect.CodeFailedPrecondition))
	_, err = e.LookupDecision(ctx, v.LookupDecisionRequest_builder{StreamType: "order", StreamId: "gone", Command: "change", CommandId: one.GetCommandId()}.Build())
	e.want("a lookup on a deleted stream", err, code(connect.CodeFailedPrecondition))
}

// checkEmissionExtend covers what a release may add by itself.
func checkEmissionExtend(t *testing.T, e *emissionCell) {
	small := orders(func(o *v.EmissionType) { o.SetCases(o.GetCases()[:1]) })
	e.extend(declare(small))
	version := e.state.GetVersion()
	e.extend(declare(small))
	if e.state.GetVersion() != version {
		t.Fatal("the same declaration made a new version")
	}
	e.must(e.commit(e.order(small, "a", 0, placed)))
	e.want("a case that no release has declared", e.commit(e.order(small, "a", 1, paid)), emission.IsRefused)
	// A new case contradicts no stored event. The Cell learns before the first one
	// that it is stored, and does not forget it.
	e.extend(declare(orders()))
	if e.unused(placed) || !e.unused(paid) {
		t.Fatal(e.contract)
	}
	e.want("a case that the contract has as unused", e.commit(e.order(orders(), "a", 1, paid)), emission.IsRefused)
	_, err := e.ExtendEmission(t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: e.epoch, Declared: declare(orders()), Stored: []*v.StoredCases{v.StoredCases_builder{StreamType: "order", Numbers: []int32{99}}.Build()}}.Build())
	e.want("a stored case that nobody has declared", err, emission.IsRefused)
	// Nobody stores it yet when this release may not write the stream type.
	stores := func(o *v.EmissionType) error {
		_, err := e.ExtendEmission(t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: e.epoch, Declared: declare(o), Stored: []*v.StoredCases{v.StoredCases_builder{StreamType: "order", Numbers: []int32{paid}}.Build()}}.Build())
		return err
	}
	e.want("a stored case of another converter", stores(orders(func(o *v.EmissionType) { o.SetConversion("v2") })), emission.IsRefused)
	op := e.mustBegin("closes", declare(orders(), e.shipping("shipping", "paid")))
	e.want("a stored case that is closed", stores(orders()), emission.IsClosed)
	e.must(e.abort(op))
	if e.read(); !e.unused(paid) {
		t.Fatal(e.contract)
	}
	e.extend(declare(orders()), paid)
	e.extend(declare(orders()))
	if e.unused(paid) {
		t.Fatal(e.contract)
	}
	e.must(e.commit(e.order(orders(), "a", 1, paid)))
	// The older release still writes what it knows, and takes nothing away.
	e.extend(declare(small))
	e.must(e.commit(e.order(small, "a", 2, placed)))
	e.must(e.commit(e.order(orders(), "a", 3, paid)))
	// Stored events need an operation for everything else.
	version = e.state.GetVersion()
	converted := orders(func(o *v.EmissionType) { o.SetConversion("v2") })
	e.extend(declare(converted))
	e.extend(declare(orders(func(o *v.EmissionType) { o.SetClaims([]*v.ClaimRule{v.ClaimRule_builder{Namespace: "sku"}.Build()}) })))
	e.extend(declare(orders(), e.shipping("shipping", "paid")))
	if e.state.GetVersion() != version {
		t.Fatal(e.contract)
	}
	e.want("a converter that is not active", e.commit(e.order(converted, "a", 4, placed)), emission.IsRefused)
	// That a case may be ignored is for good, also when the older release declares
	// its own again.
	e.extend(declare(orders(func(o *v.EmissionType) { o.GetCases()[1].SetIgnorable(true) })))
	e.extend(declare(orders()))
	e.extend(declare(small))
	if !emission.Case(e.contract, "order", paid).GetIgnorable() || emission.Case(e.contract, "order", placed).GetIgnorable() || e.unused(paid) {
		t.Fatal(e.contract)
	}
	_, err = e.ExtendEmission(t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: "other", Declared: declare(orders())}.Build())
	e.want("an extension of another epoch", err, emission.IsChanged)
}

func (e *emissionCell) unused(number int32) bool {
	return emission.Case(e.contract, "order", number).GetUnused()
}

// checkEmissionDropped changes the contract from a release that has dropped a case.
// That may be one that nobody has stored, or one that releases may ignore.
func checkEmissionDropped(t *testing.T, e *emissionCell) {
	small := func(edit func(*v.EmissionType)) *v.EmissionContract {
		return declare(orders(func(o *v.EmissionType) { o.SetCases(o.GetCases()[:1]); edit(o) }))
	}
	change := func(id string, declared *v.EmissionContract, rebuilds bool) {
		t.Helper()
		op := e.mustBegin(id, declared)
		if rebuilds {
			op, err := e.rebuild(op, "", "", true, nil)
			e.must(err)
			e.must(e.activate(op))
			return
		}
		e.must(e.activate(op))
	}
	e.extend(small(func(*v.EmissionType) {}))
	e.extend(declare(orders()))
	e.must(e.commit(e.order(orders(), "a", 0, placed)))
	claims := v.ClaimRule_builder{Namespace: "sku", Version: "1"}.Build()
	change("unused", small(func(o *v.EmissionType) { o.SetConversion("v2"); o.SetClaims([]*v.ClaimRule{claims}) }), true)
	v3 := func(o *v.EmissionType) { o.SetConversion("v3") }
	e.read()
	v2 := orders(func(o *v.EmissionType) { o.SetConversion("v2"); o.SetClaims([]*v.ClaimRule{claims}) })
	e.extend(declare(v2), paid)
	e.must(e.commit(e.order(v2, "a", 1, paid)))
	_, err := e.begin("stored", small(v3))
	e.want("a converter of a release that lacks a stored case", err, code(connect.CodeFailedPrecondition))
	v2.GetCases()[1].SetIgnorable(true)
	e.extend(declare(v2))
	// The stored event may still have claims, which a rebuild would lose.
	_, err = e.begin("claims", small(func(o *v.EmissionType) { v3(o); o.SetClaims([]*v.ClaimRule{claims}) }))
	e.want("claim rules of a release that lacks a stored case", err, code(connect.CodeFailedPrecondition))
	without := orders(func(o *v.EmissionType) { v3(o); o.GetCases()[1].SetIgnorable(true) })
	change("rebuild", declare(without), false)
	change("ignorable", small(func(o *v.EmissionType) { o.SetConversion("v4") }), false)
	e.read()
	if !emission.Case(e.contract, "order", paid).GetIgnorable() {
		t.Fatal(e.contract)
	}
}

// checkEmissionUnused changes a contract in an operation. The new one keeps what
// the active one says of a case.
func checkEmissionUnused(t *testing.T, e *emissionCell) {
	small := orders(func(o *v.EmissionType) { o.SetCases(o.GetCases()[:1]) })
	e.extend(declare(small))
	e.must(e.commit(e.order(small, "a", 0, placed)))
	ignorable := orders(func(o *v.EmissionType) { o.GetCases()[1].SetIgnorable(true) })
	owner := e.shipping("shipping", "placed")
	op := e.mustBegin("add", declare(ignorable, owner))
	e.must(e.activate(op))
	e.read()
	if e.unused(placed) || !e.unused(paid) || !emission.Case(e.contract, "order", paid).GetIgnorable() {
		t.Fatal(e.contract)
	}
	// The first event is stored while another operation runs.
	op = e.mustBegin("end", declare(orders()), v.EndedProcessing_builder{Subscriber: "shipping", ProcessingId: "shipping", StreamType: "order"}.Build())
	e.extend(declare(orders()), paid)
	e.drain(owner)
	e.must(e.activate(op))
	e.read()
	if e.unused(paid) || !emission.Case(e.contract, "order", paid).GetIgnorable() {
		t.Fatal(e.contract)
	}
}

// checkEmissionRequired adds a business requirement to a stream type with
// events, and later ends it.
func checkEmissionRequired(t *testing.T, e *emissionCell) {
	e.extend(declare(orders()))
	e.must(e.commit(e.order(orders(), "a", 0, placed, paid)))
	owner := v.RequiredProcessing_builder{Subscriber: "shipping", ContractId: "none", ProcessingId: "shipping", StreamType: "order", Cases: []string{"paid"}}.Build()
	_, err := e.begin("early", declare(orders(), owner))
	e.want("a requirement without its owner", err, code(connect.CodeFailedPrecondition))
	owner = e.shipping("shipping", "paid")
	partial := e.shipping("partial", "placed")
	partial.SetCases([]string{"paid"})
	_, err = e.begin("partial", declare(orders(), partial))
	e.want("an owner without a handler for the case", err, code(connect.CodeFailedPrecondition))

	op := e.mustBegin("require", declare(orders(), owner))
	e.want("the closed case", e.commit(e.order(orders(), "a", 2, paid)), emission.IsClosed)
	e.want("the closed case in a pair", func() error {
		r := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(orders(), "b", 0, placed), e.order(orders(), "a", 2, paid)}}.Build()
		r.GetDecisions()[1].SetCommandId(r.GetDecisions()[0].GetCommandId())
		_, err := e.CommitAtomic(t.Context(), r)
		return err
	}(), emission.IsClosed)
	e.must(e.commit(e.order(orders(), "a", 2, placed)))
	e.must(e.activate(op))
	e.read()
	e.must(e.commit(e.order(orders(), "a", 3, paid)))
	if r := e.contract.GetRequired(); len(r) != 1 || r[0].GetSinceOperation() != op.GetNumber() || r[0].GetUntilOperation() != 0 {
		t.Fatal(r)
	}

	// The requirement stays when the code no longer has it.
	e.extend(declare(orders()))
	op = e.mustBegin("other", declare(orders()))
	e.must(e.activate(op))
	e.read()
	if len(e.contract.GetRequired()) != 1 || e.contract.GetRequired()[0].GetUntilOperation() != 0 {
		t.Fatal(e.contract)
	}
	end := v.EndedProcessing_builder{Subscriber: "shipping", ProcessingId: "shipping", StreamType: "order"}.Build()
	op = e.mustBegin("end", declare(orders()), end)
	e.want("ending before the owner is done", e.activate(op), code(connect.CodeFailedPrecondition))
	e.drain(owner)
	e.must(e.activate(op))
	e.read()
	if r := e.contract.GetRequired(); len(r) != 1 || r[0].GetUntilOperation() != op.GetNumber() {
		t.Fatal(r)
	}
	_, err = e.begin("again", declare(orders()), end)
	e.want("ending what has ended", err, code(connect.CodeFailedPrecondition))
}

// checkEmissionParked has an owner handle everything before a change and park a
// later event. That holds the change back too, and the error has to say so.
func checkEmissionParked(t *testing.T, e *emissionCell) {
	e.extend(declare(orders()))
	e.must(e.commit(e.order(orders(), "a", 0, placed, paid)))
	owner := e.shipping("shipping", "paid")
	e.must(e.activate(e.mustBegin("require", declare(orders(), owner))))
	e.read()
	e.drain(owner)
	op := e.mustBegin("end", declare(orders()), v.EndedProcessing_builder{Subscriber: "shipping", ProcessingId: "shipping", StreamType: "order"}.Build())

	e.must(e.commit(e.order(orders(), "a", 2, placed)))
	// ack takes the grant with the event, waiting for a retry to be due.
	ack := func(park bool) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			out, err := e.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: "shipping", ContractId: owner.GetContractId(), MaxParked: 1}.Build())
			e.must(err)
			if out.GetGrant().GetGrantId() == "" {
				continue
			}
			r := v.AckRequest_builder{Subscriber: "shipping", GrantId: out.GetGrant().GetGrantId(), MaxBackoffMillis: 1}
			if park {
				r.Park = []*v.ParkedEvent{v.ParkedEvent_builder{Position: out.GetGrant().GetRecords()[0].GetPosition(), Error: "no"}.Build()}
			}
			_, err = e.Ack(t.Context(), r.Build())
			e.must(err)
			return
		}
		t.Fatal("no grant for the later event")
	}
	ack(true)
	e.want("a stream that is parked after the cut", e.activate(op), func(err error) bool {
		return emission.IsDraining(err) && strings.Contains(err.Error(), `"shipping"`) && strings.Contains(err.Error(), "parked stream") && strings.Contains(err.Error(), "later event")
	})
	ack(false)
	e.must(e.activate(op))
}

// checkEmissionOwnerRecord damages the contract that an owner was registered
// with. A change names it, whether it waits for the owner or needs it for the
// first time, and does not take the damage for work that is not done. Restoring
// the record is enough: the owners keep their positions.
func checkEmissionOwnerRecord(t *testing.T, e *emissionCell) {
	e.extend(declare(orders()))
	e.must(e.commit(e.order(orders(), "a", 0, placed, paid)))
	owner := e.shipping("shipping", "paid")
	e.must(e.activate(e.mustBegin("require", declare(orders(), owner))))
	e.read()
	e.drain(owner)
	spare := e.shipping("spare", "placed")
	progress := func() string {
		t.Helper()
		ps, err := e.SubscriberProgress(t.Context(), []string{"shipping", "spare"})
		e.must(err)
		return fmt.Sprint(ps[0].TotalEvents, ps[0].Behind, ps[1].TotalEvents, ps[1].Behind)
	}
	before := progress()

	damage := func(name string, change func() error) {
		t.Helper()
		key := cellstate.ContractKey(name)
		out, err := e.GetState(t.Context(), v.GetStateRequest_builder{Keys: []string{key}}.Build())
		e.must(err)
		healthy := out.GetEntries()[0].GetValue()
		put := func(data []byte) *v.StateChange {
			return v.StateChange_builder{Key: key, Value: data, IfVersion: cellstate.Any}.Build()
		}
		another, err := proto.Marshal(v.GroupContract_builder{Revision: 9, Handlers: []*v.GroupHandler{
			v.GroupHandler_builder{ProcessingId: name, StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: []string{"paid", "placed"}}.Build(),
		}}.Build())
		e.must(err)
		newer := protowire.AppendVarint(protowire.AppendTag(slices.Clone(healthy), 999, protowire.VarintType), 1)
		for _, tc := range []struct {
			what string
			to   *v.StateChange
			code connect.Code
			says string
		}{
			{"unreadable", put([]byte("corrupt")), connect.CodeDataLoss, "is damaged"},
			{"empty", put(nil), connect.CodeDataLoss, "is damaged"},
			{"missing", cellstate.Delete(key, cellstate.Any), connect.CodeDataLoss, "is missing"},
			{"another", put(another), connect.CodeDataLoss, "either can be damaged"},
			{"newer", put(newer), connect.CodeFailedPrecondition, "a newer urdr version"},
		} {
			e.must(cellstate.Apply(t.Context(), e.Cell, 0, tc.to))
			err := change()
			if connect.CodeOf(err) != tc.code || emission.IsDraining(err) {
				t.Errorf("%s with a contract that is %s = %v, want %v", name, tc.what, err, tc.code)
			} else if text := fmt.Sprintf("the contract of subscriber %q", name); !strings.Contains(err.Error(), text) || !strings.Contains(err.Error(), tc.says) {
				t.Errorf("%s with a contract that is %s = %v, want %q and %q", name, tc.what, err, text, tc.says)
			}
		}
		e.must(cellstate.Apply(t.Context(), e.Cell, 0, put(healthy)))
	}
	op := e.mustBegin("end", declare(orders()), v.EndedProcessing_builder{Subscriber: "shipping", ProcessingId: "shipping", StreamType: "order"}.Build())
	damage("shipping", func() error { return e.activate(op) })
	e.must(e.activate(op))
	e.read()
	damage("spare", func() error {
		_, err := e.begin("spare", declare(orders(), spare))
		return err
	})
	e.must(e.activate(e.mustBegin("spare", declare(orders(), spare))))
	if after := progress(); after != before {
		t.Errorf("the owners went from %s to %s", before, after)
	}
}

// checkEmissionOwnerState names owners that lack nothing, but cannot take the
// processing yet or ever. None of them is damaged.
func checkEmissionOwnerState(t *testing.T, e *emissionCell) {
	e.extend(declare(orders()))
	e.must(e.commit(e.order(orders(), "a", 0, paid)))
	needs := func(name string) error {
		owner := e.shipping("template", "paid")
		owner.SetSubscriber(name)
		_, err := e.begin(name, declare(orders(), owner))
		return err
	}
	says := func(text string) func(error) bool {
		return func(err error) bool {
			return connect.CodeOf(err) == connect.CodeFailedPrecondition && strings.Contains(err.Error(), text)
		}
	}
	e.want("an owner that is not registered", needs("nobody"), says("has not started"))
	// A pause can come before the first start.
	_, err := e.PauseSubscriber(t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "paused", Paused: true, Actor: "operator"}.Build())
	e.must(err)
	e.want("an owner that is paused before its start", needs("paused"), says("has not started"))
	_, err = e.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "relay"}.Build())
	e.must(err)
	e.want("an owner that is a Relay", needs("relay"), says(`"relay" is a Relay`))
	e.shipping("another", "placed")
	e.want("an owner with another contract", needs("another"), says("under a contract that the Cell does not have"))
}

// checkEmissionSlowWriter closes a case while others write it. Whatever was
// stored has to be at or before the cut.
func checkEmissionSlowWriter(t *testing.T, e *emissionCell) {
	e.extend(declare(orders()))
	owner := e.shipping("shipping", "paid")
	var wg sync.WaitGroup
	var mu sync.Mutex
	var stored []string
	started := make(chan struct{}, 64)
	for i := range 8 {
		w := &emissionCell{Cell: e.Cell, t: t, epoch: e.epoch, state: e.state}
		wg.Go(func() {
			for version := range uint64(500) {
				d := w.order(orders(), fmt.Sprint("s", i), version, paid)
				out, err := w.CommitDecision(t.Context(), d)
				select {
				case started <- struct{}{}:
				default:
				}
				if err != nil {
					// This client keeps its permit, so that both answers are right.
					if !emission.IsChanged(err) && !emission.IsClosed(err) {
						t.Error(err)
					}
					return
				}
				mu.Lock()
				stored = append(stored, tokens.End(t, out.GetToken()))
				mu.Unlock()
			}
		})
	}
	for range 24 {
		<-started
	}
	op := e.mustBegin("require", declare(orders(), owner))
	wg.Wait()
	if len(stored) == 0 {
		t.Fatal("no event was stored")
	}
	for _, position := range stored {
		shard, err := e.ShardOf(position)
		if err != nil {
			t.Fatal(err)
		}
		end := op.GetCut()[shard].GetPosition()
		if cmp, ok := e.ComparePositions(position, end); !ok || cmp > 0 {
			t.Fatalf("an event at %q is after the cut at %q", position, end)
		}
	}
	e.want("a write after the cut", e.commit(e.order(orders(), "late", 0, paid)), emission.IsClosed)
}

// checkEmissionStages repeats and reorders the calls of operations.
func checkEmissionStages(t *testing.T, e *emissionCell) {
	e.extend(declare(orders()))
	e.must(e.commit(e.order(orders(), "a", 0, paid)))
	declared := declare(orders(), e.shipping("shipping", "paid"))
	first := e.mustBegin("first", declared)
	again, err := e.begin("first", declared)
	if err != nil || !proto.Equal(first, again) {
		t.Fatal(again, err)
	}
	_, err = e.begin("second", declared)
	e.want("another operation at the same time", err, code(connect.CodeFailedPrecondition))
	_, err = e.begin("first", declare(orders()))
	e.want("another change under the same ID", err, code(connect.CodeFailedPrecondition))
	wrong := proto.CloneOf(first)
	wrong.SetNumber(first.GetNumber() + 1)
	e.want("another number", e.activate(wrong), code(connect.CodeFailedPrecondition))
	epoch := e.epoch
	e.epoch = "other"
	e.want("another epoch", e.activate(first), emission.IsChanged)
	e.epoch = epoch
	e.must(e.abort(first))
	e.must(e.abort(first))
	e.read()
	version := e.state.GetVersion()
	e.must(e.commit(e.order(orders(), "a", 1, paid)))
	e.want("activating what was aborted", e.activate(first), code(connect.CodeFailedPrecondition))
	ended, err := e.begin("first", declared)
	if err != nil || ended.GetStage() != v.EmissionOperation_STAGE_ABORTED {
		t.Fatal(ended, err)
	}
	second := e.mustBegin("second", declared)
	if second.GetNumber() <= first.GetNumber() || e.state.GetVersion() <= version {
		t.Fatal(second, e.state)
	}
	// What the first operation still sends does not touch the second one.
	e.want("a late activation", e.activate(first), code(connect.CodeFailedPrecondition))
	e.must(e.abort(first))
	e.want("the case that the second operation closed", e.commit(e.order(orders(), "a", 2, paid)), emission.IsClosed)
	e.must(e.activate(second))
	e.must(e.activate(second))
	e.want("aborting what is active", e.abort(second), code(connect.CodeFailedPrecondition))
	e.read()
	e.must(e.commit(e.order(orders(), "a", 2, paid)))
	out, err := e.ReadEmission(t.Context(), v.ReadEmissionRequest_builder{OperationId: "first"}.Build())
	if err != nil || out.GetOperation().GetStage() != v.EmissionOperation_STAGE_ABORTED {
		t.Fatal(out, err)
	}
}

// checkEmissionConversion replaces the upcaster of a stream type with events.
func checkEmissionConversion(t *testing.T, e *emissionCell) {
	owner := e.shipping("shipping", "paid")
	e.extend(declare(orders(), owner))
	if len(e.contract.GetRequired()) != 1 {
		t.Fatal("a requirement of a new stream type needs no operation", e.contract)
	}
	e.must(e.commit(e.order(orders(), "a", 0, placed)))
	// "placed" can now turn into "paid", so that the owner has to handle it.
	next := orders(func(o *v.EmissionType) {
		o.SetConversion("v2")
		o.GetCases()[0].SetBecomes([]int32{placed, paid})
	})
	op := e.mustBegin("convert", declare(next, owner))
	for _, n := range []int32{placed, paid} {
		e.want("any case of the stream type", e.commit(e.order(orders(), "a", 1, n)), emission.IsClosed)
	}
	e.want("activating before the owner is done", e.activate(op), code(connect.CodeFailedPrecondition))
	e.drain(owner)
	e.must(e.activate(op))
	e.read()
	e.want("a writer with the former upcaster", e.commit(e.order(orders(), "a", 1, placed)), emission.IsRefused)
	e.must(e.commit(e.order(next, "a", 1, placed)))

	// A requirement for "paid" closes the stored case that becomes it too.
	view := v.GroupContract_builder{View: true, Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "order", EventUnion: "shop.v1.OrderEvent", Cases: []string{"paid"}}.Build(),
	}}.Build()
	if _, err := e.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "ledger", Contract: view}.Build()); err != nil {
		t.Fatal(err)
	}
	ledger := v.RequiredProcessing_builder{Subscriber: "ledger", ContractId: cellstate.ContractID(view), StreamType: "order", Cases: []string{"paid"}}.Build()
	op = e.mustBegin("ledger", declare(next, owner, ledger))
	for _, n := range []int32{placed, paid} {
		e.want("what can become the required case", e.commit(e.order(next, "a", 2, n)), emission.IsClosed)
	}
	e.must(e.abort(op))
}

// checkEmissionPull keeps a worker with an older contract from new work.
func checkEmissionPull(t *testing.T, e *emissionCell) {
	e.extend(declare(orders()))
	e.must(e.commit(e.order(orders(), "a", 0, placed)))
	owner := e.shipping("shipping", "placed")
	old := v.EmissionPermit_builder{SourceEpoch: e.epoch, Version: e.state.GetVersion()}.Build()
	op := e.mustBegin("next", declare(orders()))
	e.must(e.activate(op))
	pull := func(p *v.EmissionPermit) (*v.PullDeliveryResponse, error) {
		return e.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: "shipping", ContractId: owner.GetContractId(), Emission: p}.Build())
	}
	_, err := pull(old)
	e.want("a worker with an older contract", err, emission.IsChanged)
	e.read()
	out, err := pull(v.EmissionPermit_builder{SourceEpoch: e.epoch, Version: e.state.GetVersion()}.Build())
	if err != nil || len(out.GetGrant().GetRecords()) != 1 {
		t.Fatal(out, err)
	}
}

func skus(version string) *v.EmissionType {
	return orders(func(o *v.EmissionType) {
		o.SetClaims([]*v.ClaimRule{v.ClaimRule_builder{Namespace: "sku", Version: version}.Build()})
	})
}

// offers shares the namespace of the orders.
func offers(version string) *v.EmissionType {
	o := skus(version)
	o.SetStreamType("offer")
	return o
}

func (e *emissionCell) claim(t *v.EmissionType, id string, version uint64, values ...string) error {
	_, err := e.CommitAtomic(e.t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(t, id, version, placed)},
		Uniques: []*v.UniqueChange{v.UniqueChange_builder{Namespace: "sku", Claim: values}.Build()}}.Build())
	return err
}

func (e *emissionCell) wantOwner(value, want string) {
	e.t.Helper()
	out, err := e.LookupUnique(e.t.Context(), v.LookupUniqueRequest_builder{Namespace: "sku", Value: value}.Build())
	if err != nil || out.GetStreamId() != want {
		e.t.Fatalf("%q belongs to %q, %v, want %q", value, out.GetStreamId(), err, want)
	}
}

func (e *emissionCell) rebuild(op *v.EmissionOperation, from, to string, done bool, claims map[string][]string) (*v.EmissionOperation, error) {
	r := v.RebuildClaimsRequest_builder{Stage: e.at(op), Cursor: from, NextCursor: to, Done: done}.Build()
	for id, values := range claims {
		r.SetClaims(append(r.GetClaims(), v.StreamClaims_builder{StreamType: "order", StreamId: id, Namespace: "sku", Values: values}.Build()))
	}
	out, err := e.RebuildClaims(e.t.Context(), r)
	return out.GetOperation(), err
}

// checkEmissionClaims changes how events claim values.
func checkEmissionClaims(t *testing.T, e *emissionCell) {
	e.extend(declare(skus("")))
	e.must(e.claim(skus(""), "a", 0, "Tea"))
	e.must(e.claim(skus(""), "b", 0, "Milk"))
	e.want("a namespace that the stream type does not declare", func() error {
		_, err := e.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{e.order(skus(""), "a", 1, placed)},
			Uniques: []*v.UniqueChange{v.UniqueChange_builder{Namespace: "email", Claim: []string{"x"}}.Build()}}.Build())
		return err
	}(), emission.IsRefused)

	// A release has to know every case that can have a claim, and every stream
	// type with claims in the namespace. Nothing closes until then.
	e.extend(v.EmissionContract_builder{Types: []*v.EmissionType{skus(""), offers("")}}.Build())
	for what, declared := range map[string]*v.EmissionContract{
		"a release without a case": v.EmissionContract_builder{Types: []*v.EmissionType{offers("lower"), func() *v.EmissionType {
			o := skus("lower")
			o.SetCases(o.GetCases()[:1])
			return o
		}()}}.Build(),
		"a release without a stream type": declare(skus("lower")),
	} {
		_, err := e.begin("unknown", declared)
		e.want(what, err, code(connect.CodeFailedPrecondition))
		e.must(e.claim(skus(""), what, 0, what))
	}

	op := e.mustBegin("lower", v.EmissionContract_builder{Types: []*v.EmissionType{skus("lower"), offers("lower")}}.Build())
	if !slices.Equal(op.GetNamespaces(), []string{"sku"}) || !slices.Equal(op.GetClaimingTypes(), []string{"offer", "order"}) || op.GetRebuilt() {
		t.Fatal(op)
	}
	e.want("a claim during the rebuild", e.claim(skus(""), "c", 0, "Rice"), emission.IsClosed)
	_, err := e.LookupUnique(t.Context(), v.LookupUniqueRequest_builder{Namespace: "sku", Value: "Tea"}.Build())
	e.want("a lookup during the rebuild", err, emission.IsClosed)
	e.want("activating before the rebuild", e.activate(op), code(connect.CodeFailedPrecondition))
	_, err = e.rebuild(op, "", "1", false, map[string][]string{"a": {"tea"}})
	e.must(err)
	_, err = e.rebuild(op, "", "1", false, map[string][]string{"a": {"tea"}})
	e.want("a page that is already recorded", err, code(connect.CodeAborted))
	_, err = e.rebuild(op, "1", "", true, map[string][]string{"b": {"milk"}})
	e.must(err)
	e.must(e.activate(op))
	e.read()
	e.wantOwner("tea", "a")
	e.wantOwner("milk", "b")
	e.wantOwner("Tea", "")
	e.want("the former rule", e.claim(skus(""), "c", 0, "Rice"), emission.IsRefused)
	if err := e.claim(skus("lower"), "c", 0, "tea"); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal(err)
	}
	e.must(e.claim(skus("lower"), "c", 0, "rice"))
	e.wantOwner("rice", "c")
	// Another change starts from claims of its own.
	op = e.mustBegin("back", v.EmissionContract_builder{Types: []*v.EmissionType{skus(""), offers("")}}.Build())
	_, err = e.rebuild(op, "", "", true, nil)
	e.must(err)
	e.must(e.activate(op))
	e.read()
	e.wantOwner("tea", "")
	e.wantOwner("Tea", "")
}

// checkEmissionClaimConflict finds that the new rule gives one value to two
// streams, and goes back to the former claims.
func checkEmissionClaimConflict(t *testing.T, e *emissionCell) {
	e.extend(declare(skus("")))
	e.must(e.claim(skus(""), "a", 0, "Tea"))
	e.must(e.claim(skus(""), "b", 0, "tea"))
	op := e.mustBegin("lower", declare(skus("lower")))
	_, err := e.rebuild(op, "", "1", false, map[string][]string{"a": {"tea"}})
	e.must(err)
	_, err = e.rebuild(op, "1", "", true, map[string][]string{"b": {"tea"}})
	e.want("two streams with one value", err, code(connect.CodeAlreadyExists))
	e.want("activating with a conflict", e.activate(op), code(connect.CodeFailedPrecondition))
	e.must(e.abort(op))
	_, err = e.rebuild(op, "1", "", true, nil)
	e.want("a page after the end", err, code(connect.CodeFailedPrecondition))
	e.read()
	e.wantOwner("Tea", "a")
	e.wantOwner("tea", "b")
	e.must(e.claim(skus(""), "a", 1, "Rice"))
	// The next attempt does not see what the first one recorded.
	op = e.mustBegin("lower-again", declare(skus("lower")))
	_, err = e.rebuild(op, "", "", true, map[string][]string{"b": {"tea"}})
	e.must(err)
	e.must(e.activate(op))
	e.read()
	e.wantOwner("tea", "b")
}

// checkEmissionClaimDeleted deletes a stream while its claims move. A late page
// must not claim a value for a stream that is gone.
func checkEmissionClaimDeleted(t *testing.T, e *emissionCell) {
	e.extend(declare(skus("")))
	e.must(e.claim(skus(""), "a", 0, "Tea"))
	e.must(e.claim(skus(""), "b", 0, "Milk"))
	op := e.mustBegin("lower", declare(skus("lower")))
	remove := func(id string) {
		t.Helper()
		if _, err := e.DeleteStream(context.WithoutCancel(t.Context()), v.DeleteStreamRequest_builder{StreamType: "order", StreamId: id}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	_, err := e.rebuild(op, "", "1", false, map[string][]string{"a": {"tea"}})
	e.must(err)
	remove("a")
	remove("b")
	_, err = e.rebuild(op, "1", "", true, map[string][]string{"b": {"milk"}})
	e.must(err)
	e.must(e.activate(op))
	e.read()
	for _, value := range []string{"tea", "milk", "Tea", "Milk"} {
		e.wantOwner(value, "")
	}
	e.must(e.claim(skus("lower"), "c", 0, "tea", "milk"))
}

// checkRestoredEmission restores a Cell while the contract changes. The former
// process gets no answer about a contract that its commands must not rely on.
// The change goes on in the new epoch, where work of the former one is refused.
func checkRestoredEmission(t *testing.T, s Storage) {
	r := restored{s, t}
	old := &emissionCell{Cell: r.open().Cell, t: t}
	old.read()
	old.extend(declare(skus("")))
	old.must(old.claim(skus(""), "a", 0, "Tea"))
	ended := old.mustBegin("ended", declare(skus("upper")))
	old.must(old.abort(ended))
	op := old.mustBegin("lower", declare(skus("lower")))
	state := old.state

	report, epoch := r.restart()
	if len(report.Problems) != 0 {
		t.Fatal("a change that was running is a problem:", report.Problems)
	}
	e := &emissionCell{Cell: r.open().Cell, t: t}
	rebuild := func(e *emissionCell) error {
		_, err := e.rebuild(op, "", "", true, map[string][]string{"a": {"tea"}})
		return err
	}
	extend := func(declared *v.EmissionContract) error {
		_, err := old.ExtendEmission(t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: old.epoch, Declared: declared}.Build())
		return err
	}
	for what, call := range map[string]func() error{
		"declaring the same again":      func() error { return extend(declare(skus(""))) },
		"declaring another stream type": func() error { return extend(declare(offers(""))) },
		"beginning the open change":     func() error { _, err := old.begin("lower", declare(skus("lower"))); return err },
		"beginning the ended change":    func() error { _, err := old.begin("ended", declare(skus("upper"))); return err },
		"beginning another change":      func() error { _, err := old.begin("next", declare(skus("next"))); return err },
		"rebuilding claims":             func() error { return rebuild(old) },
		"activating":                    func() error { return old.activate(op) },
		"aborting":                      func() error { return old.abort(op) },
		"aborting once more":            func() error { return old.abort(ended) },
	} {
		wantRestored(t, what, call())
	}

	e.read()
	if e.epoch != epoch || e.epoch == old.epoch || !proto.Equal(e.state, state) {
		t.Fatalf("the contract is %v in the epoch %s, want %v in a new one", e.state, e.epoch, state)
	}
	// What an App kept from the former epoch does not fit the new one, whichever
	// process sends it.
	former := &emissionCell{Cell: e.Cell, t: t, epoch: old.epoch, state: state}
	e.want("a stage of the former epoch", former.activate(op), code(connect.CodeAborted))
	e.want("a write of the former epoch", former.commit(former.order(skus(""), "b", 0, placed)), emission.IsChanged)
	_, err := e.ApplyState(t.Context(), v.ApplyStateRequest_builder{SourceEpoch: old.epoch, Changes: []*v.StateChange{cellstate.Put("late", 1, cellstate.Any)}}.Build())
	e.want("the state of a handler of the former epoch", err, emission.IsRestored)
	e.must(rebuild(e))
	e.must(e.activate(op))
	e.read()
	e.wantOwner("tea", "a")
}
