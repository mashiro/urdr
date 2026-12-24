package cellstate

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

func testContract() *v.GroupContract {
	return v.GroupContract_builder{Revision: 2, Handlers: []*v.GroupHandler{
		v.GroupHandler_builder{StreamType: "cart", EventUnion: "cart.v1.CartEvent", Cases: []string{"added", "removed"}, ProcessingId: "mail"}.Build(),
	}}.Build()
}

// The Cell and every worker compare the ID, whatever release they run.
func TestContractIDStaysTheSame(t *testing.T) {
	const want = "1fbd7f3d4afe077f9d47b9054b2b59cfd0fcb7e8a1b342d0bd43cc2c5fa9a14a"
	if id := ContractID(testContract()); id != want {
		t.Errorf("the ID changed to %s", id)
	}
	if ContractID(nil) != "" {
		t.Error("a Reactor has a contract")
	}
}

// Every field has to count, also one that is added later.
func TestContractIDCoversEveryField(t *testing.T) {
	seen := map[string]string{ContractID(testContract()): "nothing"}
	change := func(g *v.GroupContract, m protoreflect.Message) {
		fields := m.Descriptor().Fields()
		for i := range fields.Len() {
			f := fields.Get(i)
			if f.Message() != nil {
				continue
			}
			old, set := m.Get(f), m.Has(f)
			switch {
			case f.IsList():
				list := m.NewField(f).List()
				list.Append(protoreflect.ValueOfString("added" + "removed"))
				m.Set(f, protoreflect.ValueOfList(list))
			case f.Kind() == protoreflect.BoolKind:
				m.Set(f, protoreflect.ValueOfBool(!old.Bool()))
			case f.Kind() == protoreflect.StringKind:
				m.Set(f, protoreflect.ValueOfString(old.String()+"x"))
			case f.Kind() == protoreflect.Int64Kind:
				m.Set(f, protoreflect.ValueOfInt64(old.Int()+1))
			case f.Kind() == protoreflect.Uint64Kind:
				m.Set(f, protoreflect.ValueOfUint64(old.Uint()+1))
			default:
				t.Fatalf("the test cannot change %s", f.FullName())
			}
			id := ContractID(g)
			if other, ok := seen[id]; ok {
				t.Errorf("changing %s gives the ID of changing %s", f.FullName(), other)
			}
			seen[id] = string(f.FullName())
			if set {
				m.Set(f, old)
			} else {
				m.Clear(f)
			}
		}
	}
	g := testContract()
	change(g, g.ProtoReflect())
	change(g, g.GetHandlers()[0].ProtoReflect())
	g.SetHandlers(append(g.GetHandlers(), g.GetHandlers()[0]))
	if other, ok := seen[ContractID(g)]; ok {
		t.Errorf("adding a handler gives the ID of changing %s", other)
	}
}

func TestRegistrationRefusesAContractFromANewerRelease(t *testing.T) {
	for _, change := range []func(*v.GroupContract) proto.Message{
		func(g *v.GroupContract) proto.Message { return g },
		func(g *v.GroupContract) proto.Message { return g.GetHandlers()[0] },
	} {
		g := testContract()
		change(g).ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01})
		_, err := Registration(v.StartSubscriberRequest_builder{Subscriber: "notices", Contract: g}.Build())
		if !Incompatible(err) || !strings.Contains(err.Error(), "upgrade the server") {
			t.Errorf("an unknown field registers: %v", err)
		}
		// After a rollback, the fields this release knows can still match.
		data, err := proto.Marshal(g)
		if err != nil {
			t.Fatal(err)
		}
		c, err := Registration(v.StartSubscriberRequest_builder{Subscriber: "notices", Contract: testContract()}.Build())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Register(v.StateEntry_builder{Version: 1, Value: data}.Build(), nil); !Incompatible(err) {
			t.Errorf("a contract with an unknown field matches: %v", err)
		}
	}
}

func TestRegisterReportsADamagedContract(t *testing.T) {
	c, err := Registration(v.StartSubscriberRequest_builder{Subscriber: "notices", Contract: testContract()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"", "corrupt"} {
		stored := v.StateEntry_builder{Version: 1, Value: []byte(value)}.Build()
		if _, err := c.Register(stored, nil); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("Register over %q = %v, want DataLoss", value, err)
		}
	}
}

// The record of the first start and the lanes tell different things when one of
// them is damaged. The error names the one that stands alone, because repairing
// another one could move a healthy position.
func TestGroupNamesTheDamagedRecord(t *testing.T) {
	g := testContract()
	data, err := proto.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	stored := v.StateEntry_builder{Version: 1, Value: data}.Build()
	id := ContractID(g)
	lane := func(id string) Owner { return Owner{ContractID: id, Started: true} }
	start := func(id string) Owner { return Owner{ContractID: id, Started: true, Start: true} }
	halted := Owner{Started: true, Damaged: true}
	for _, tc := range []struct {
		name   string
		stored *v.StateEntry
		owners []Owner
		placed bool
		found  bool
		code   connect.Code
		says   string
	}{
		{"unregistered", nil, nil, false, false, 0, ""},
		{"paused before the start", nil, []Owner{{}}, false, false, 0, ""},
		{"complete", stored, []Owner{start(id), lane(id)}, true, true, 0, ""},
		{"a halted lane without its contract", stored, []Owner{start(id), halted, lane(id)}, true, true, 0, ""},
		{"a cleared lane", stored, []Owner{start(id), lane(id)}, false, false, 0, ""},
		{"all lanes cleared", stored, []Owner{start(id)}, false, false, 0, ""},
		{"no start record", stored, []Owner{lane(id)}, true, true, 0, ""},
		{"a Reactor", nil, []Owner{start(""), lane("")}, true, false, connect.CodeFailedPrecondition, "is a Reactor"},
		{"a Reactor with cleared lanes", nil, []Owner{start("")}, false, false, connect.CodeFailedPrecondition, "is a Reactor"},
		{"the start record of another", stored, []Owner{start("other"), lane(id)}, true, false, connect.CodeDataLoss, "the start record of"},
		{"the start record of a Reactor", stored, []Owner{start(""), lane(id)}, true, false, connect.CodeDataLoss, "the start record of"},
		{"a Reactor with the start record of a group", nil, []Owner{start(id), lane("")}, true, false, connect.CodeDataLoss, "the start record of"},
		// Nothing tells which side is damaged, even if most records agree.
		{"the contract of another", stored, []Owner{start("other"), lane("other")}, true, false, connect.CodeDataLoss, "either can be damaged"},
		{"one lane of another", stored, []Owner{start(id), lane(id), lane("other"), lane(id)}, true, false, connect.CodeDataLoss, "either can be damaged"},
		{"one lane of a Reactor", stored, []Owner{start(id), lane(id), lane("")}, true, false, connect.CodeDataLoss, "either can be damaged"},
		{"a Reactor with one lane of a group", nil, []Owner{start(""), lane(""), lane(id)}, true, false, connect.CodeDataLoss, "either can be damaged"},
		{"a contract without lanes that agree", stored, []Owner{start("other"), halted}, false, false, connect.CodeDataLoss, "the contract and the start record of"},
		{"a lost contract", nil, []Owner{start(id), lane(id)}, true, false, connect.CodeDataLoss, "is missing"},
		{"a lost contract without lanes", nil, []Owner{start(id)}, false, false, connect.CodeDataLoss, "is missing"},
	} {
		got, err := Group("notices", tc.stored, tc.owners, tc.placed)
		if code := connect.CodeOf(err); (err != nil || tc.code != 0) && code != tc.code || (got != nil) != tc.found {
			t.Errorf("%s = %v, %v, want %v", tc.name, got, err, tc.code)
		} else if err != nil && !strings.Contains(err.Error(), tc.says) {
			t.Errorf("%s = %v, want %q", tc.name, err, tc.says)
		}
	}
}

// A contract can hold hundreds of long names, and the error goes to a log.
func TestContractMismatchIsBrief(t *testing.T) {
	old, now := testContract(), testContract()
	for range 40 {
		h := testContract().GetHandlers()[0]
		h.SetCases([]string{strings.Repeat("a", 512), strings.Repeat("b", 512)})
		old.SetHandlers(append(old.GetHandlers(), h))
		h = proto.CloneOf(h)
		h.SetCases([]string{strings.Repeat("c\n", 256)})
		now.SetHandlers(append(now.GetHandlers(), h))
	}
	text := strings.Join(differences(old, now), "; ")
	if len(text) > 3000 || strings.Contains(text, "\n") || !strings.Contains(text, "36 more") {
		t.Errorf("%d bytes: %s", len(text), text)
	}
}

func TestRegisteredTellsAnOlderServer(t *testing.T) {
	c := Contract{ID: "known", name: "notices"}
	if err := c.Registered("known"); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"": "does not support Views and Actions", "other": "same urdr version"} {
		if err := c.Registered(id); !Incompatible(err) || !strings.Contains(err.Error(), want) {
			t.Errorf("Registered(%q) = %v", id, err)
		}
	}
}

// A decision about a failure waits while the group changes hands, also when it
// comes from an operator who may otherwise decide.
func TestFrozenSubscriberTakesNoDecision(t *testing.T) {
	r := v.ApplyStateRequest_builder{Subscriber: "mail", Generation: new(uint64(1))}.Build()
	marker := v.StateEntry_builder{Version: 1, Value: []byte("{}")}.Build()
	check := func(frozen bool) error {
		return CheckSubscriber(marker, nil, r, false, func() ([]Owner, error) {
			return []Owner{{Started: true}, {Started: true, Frozen: frozen}}, nil
		}, nil, nil)
	}
	if err := check(false); err != nil {
		t.Fatal(err)
	}
	if err := check(true); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "changes hands") {
		t.Fatal(err)
	}
}

// Only another contract tells a worker that an operation gave its group away.
func TestHandedOver(t *testing.T) {
	g := testContract()
	entry := func(g *v.GroupContract) *v.StateEntry {
		data, err := proto.Marshal(g)
		if err != nil {
			t.Fatal(err)
		}
		return v.StateEntry_builder{Version: 1, Value: data}.Build()
	}
	other, newer := testContract(), testContract()
	other.SetRevision(g.GetRevision() + 1)
	newer.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01})
	for what, tc := range map[string]struct {
		stored *v.StateEntry
		want   bool
		code   connect.Code
	}{
		"a cleared lane":             {entry(g), false, 0},
		"a lost contract":            {nil, false, 0},
		"another release":            {entry(other), true, 0},
		"a newer version of urdr":    {entry(newer), true, 0},
		"a contract that is damaged": {v.StateEntry_builder{Version: 1, Value: []byte("corrupt")}.Build(), false, connect.CodeDataLoss},
	} {
		got, err := HandedOver("notices", ContractID(g), tc.stored)
		if got != tc.want || err != nil && connect.CodeOf(err) != tc.code || err == nil && tc.code != 0 {
			t.Errorf("%s = %v, %v", what, got, err)
		}
	}
}

// A group that splits off gets the failures as they are. It tries again at
// once, whatever its own generation is.
func TestCopyEntry(t *testing.T) {
	stream := store.StreamRef{Type: "order", ID: "a/b"}
	for from, to := range map[string]string{
		Failing("orders"):           Failing("mail/s"),
		ParkedKey("orders", stream): ParkedKey("mail/s", stream),
		Failing("orders-2"):         "",
		StepRoot("orders") + "x":    "",
	} {
		f := Failure{Generation: 1, Position: "p", Error: "no", Failures: 3, Next: 7}
		data, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		got, err := CopyEntry(v.StateEntry_builder{Key: from, Version: 4, Value: data}.Build(), "orders", "mail/s")
		if err != nil || got.GetKey() != to {
			t.Fatalf("%s gives %v, %v", from, got, err)
		}
		if to == "" {
			continue
		}
		var copied Failure
		if err := json.Unmarshal(got.GetValue(), &copied); err != nil {
			t.Fatal(err)
		}
		if f.Generation = 0; !reflect.DeepEqual(copied, f) {
			t.Errorf("%s = %+v, want %+v", from, copied, f)
		}
	}
}

func TestOmissionRequiresSubscriberGeneration(t *testing.T) {
	n := uint64(1)
	for _, r := range []*v.ApplyStateRequest{
		v.ApplyStateRequest_builder{OmissionContract: "contract", Subscriber: "view"}.Build(),
		v.ApplyStateRequest_builder{OmissionContract: "contract", Generation: &n}.Build(),
	} {
		if _, err := Update(nil, r); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(err)
		}
	}
}
