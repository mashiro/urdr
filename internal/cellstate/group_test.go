package cellstate

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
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
		if _, err := c.Register(v.StateEntry_builder{Version: 1, Value: data}.Build(), true); !Incompatible(err) {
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
		if _, err := c.Register(stored, true); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("Register over %q = %v, want DataLoss", value, err)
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
