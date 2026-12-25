// Package emission decides which events writers may store. The Cell
// implementations keep its records and run its checks in their transactions.
package emission

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strconv"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

const (
	// maxContract keeps a contract within one storage transaction.
	maxContract = 1 << 20
	maxTypes    = 4096
)

// ContractID identifies the content of a contract. It is empty for the
// contract without any stream type.
func ContractID(c *v.EmissionContract) (string, []byte, error) {
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(c)
	if err != nil || len(data) == 0 {
		return "", nil, err
	}
	if len(data) > maxContract {
		return "", nil, connect.Errorf(connect.CodeResourceExhausted, "the emission contract has %d bytes, more than %d", len(data), maxContract)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), data, nil
}

// Rules identifies what a writer of the stream type must do as every other
// writer does. The cases are not part of it: a release that knows fewer of
// them may go on writing those it knows.
func Rules(t *v.EmissionType) string {
	h := sha256.New()
	text := func(s string) {
		_, _ = h.Write(binary.AppendUvarint(nil, uint64(len(s))))
		_, _ = h.Write([]byte(s))
	}
	text(t.GetEventUnion())
	text(t.GetConversion())
	for _, c := range t.GetClaims() {
		text(c.GetNamespace())
		text(c.GetVersion())
		if c.GetList() {
			text("list")
		}
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// reaches lists the names of the cases that a stored case can become.
func reaches(t *v.EmissionType, c *v.EmissionCase) []string {
	if len(c.GetBecomes()) == 0 && !t.GetAnyCase() {
		return []string{c.GetName()}
	}
	var names []string
	for _, to := range t.GetCases() {
		if t.GetAnyCase() || slices.Contains(c.GetBecomes(), to.GetNumber()) {
			names = append(names, to.GetName())
		}
	}
	return names
}

// closing returns what to close so that no event becomes one of the cases.
func closing(t *v.EmissionType, cases []string) *v.ClosedEvents {
	var numbers []int32
	for _, c := range t.GetCases() {
		if slices.ContainsFunc(reaches(t, c), func(name string) bool { return slices.Contains(cases, name) }) {
			numbers = append(numbers, c.GetNumber())
		}
	}
	if len(numbers) == len(t.GetCases()) {
		numbers = nil
	}
	return v.ClosedEvents_builder{StreamType: t.GetStreamType(), Numbers: numbers}.Build()
}

// numbers lists what the events close.
func numbers(t *v.EmissionType, c *v.ClosedEvents) []int32 {
	if len(c.GetNumbers()) > 0 {
		return c.GetNumbers()
	}
	out := make([]int32, len(t.GetCases()))
	for i, k := range t.GetCases() {
		out[i] = k.GetNumber()
	}
	return out
}

func find(c *v.EmissionContract, typ string) *v.EmissionType {
	i, ok := slices.BinarySearchFunc(c.GetTypes(), typ, func(t *v.EmissionType, typ string) int {
		return cmp.Compare(t.GetStreamType(), typ)
	})
	if !ok {
		return nil
	}
	return c.GetTypes()[i]
}

func claimVersion(t *v.EmissionType, namespace string) (string, bool) {
	for _, c := range t.GetClaims() {
		if c.GetNamespace() == namespace {
			return c.GetVersion(), true
		}
	}
	return "", false
}

// normalize sorts a contract, so that equal ones have equal IDs.
func normalize(c *v.EmissionContract) {
	for _, t := range c.GetTypes() {
		slices.SortFunc(t.GetCases(), func(a, b *v.EmissionCase) int { return cmp.Compare(a.GetNumber(), b.GetNumber()) })
		for _, k := range t.GetCases() {
			slices.Sort(k.GetBecomes())
		}
		slices.SortFunc(t.GetClaims(), func(a, b *v.ClaimRule) int { return cmp.Compare(a.GetNamespace(), b.GetNamespace()) })
	}
	slices.SortFunc(c.GetTypes(), func(a, b *v.EmissionType) int { return cmp.Compare(a.GetStreamType(), b.GetStreamType()) })
	for _, r := range c.GetRequired() {
		slices.Sort(r.GetCases())
	}
	slices.SortFunc(c.GetRequired(), func(a, b *v.RequiredProcessing) int {
		return cmp.Or(cmp.Compare(a.GetSubscriber(), b.GetSubscriber()), cmp.Compare(a.GetProcessingId(), b.GetProcessingId()),
			cmp.Compare(a.GetStreamType(), b.GetStreamType()), cmp.Compare(a.GetSinceOperation(), b.GetSinceOperation()),
			cmp.Compare(a.GetUntilOperation(), b.GetUntilOperation()), cmp.Compare(a.GetContractId(), b.GetContractId()))
	})
	slices.SortFunc(c.GetGenerations(), func(a, b *v.ClaimGeneration) int { return cmp.Compare(a.GetNamespace(), b.GetNamespace()) })
}

func invalid(format string, args ...any) error {
	return connect.Errorf(connect.CodeInvalidArgument, format, args...)
}

// Normalize sorts and checks what an App declares.
func Normalize(declared *v.EmissionContract) (*v.EmissionContract, error) {
	c := proto.CloneOf(declared)
	if c == nil {
		c = new(v.EmissionContract)
	}
	normalize(c)
	if len(c.GetTypes()) > maxTypes || len(c.GetRequired()) > maxTypes {
		return nil, invalid("a contract holds at most %d stream types and %d required handlers", maxTypes, maxTypes)
	}
	if len(c.GetGenerations()) > 0 {
		return nil, invalid("only the Cell numbers the generations of claims")
	}
	lists := map[string]bool{}
	for i, t := range c.GetTypes() {
		if i > 0 && c.GetTypes()[i-1].GetStreamType() == t.GetStreamType() {
			return nil, invalid("the contract has the stream type %q twice", t.GetStreamType())
		}
		if err := checkType(t); err != nil {
			return nil, err
		}
		for _, rule := range t.GetClaims() {
			ns := rule.GetNamespace()
			if used, ok := lists[ns]; ok && (used || rule.GetList()) {
				return nil, invalid("the list %q needs a name that no other stream type uses for a list or for unique values", ns)
			}
			lists[ns] = rule.GetList()
		}
	}
	for i, r := range c.GetRequired() {
		if i > 0 && sameWork(c.GetRequired()[i-1], r) {
			return nil, invalid("%s is required twice", work(r))
		}
		t := find(c, r.GetStreamType())
		if t == nil {
			return nil, invalid("%s takes the stream type %q, which the contract does not have", work(r), r.GetStreamType())
		}
		if !cellatomic.ValidName(r.GetSubscriber()) || r.GetContractId() == "" || len(r.GetCases()) == 0 || r.GetSinceOperation() != 0 || r.GetUntilOperation() != 0 {
			return nil, invalid("%s is not described completely", work(r))
		}
		for _, name := range r.GetCases() {
			if !slices.ContainsFunc(t.GetCases(), func(k *v.EmissionCase) bool { return k.GetName() == name }) {
				return nil, invalid("%s takes the case %q, which %q does not have", work(r), name, t.GetStreamType())
			}
		}
	}
	return c, nil
}

func checkType(t *v.EmissionType) error {
	if !cellatomic.ValidName(t.GetStreamType()) || !cellatomic.ValidName(t.GetEventUnion()) || len(t.GetCases()) == 0 ||
		t.GetConversion() != "" && !cellatomic.ValidName(t.GetConversion()) {
		return invalid("the stream type %q needs a name, an event union and cases", t.GetStreamType())
	}
	if t.GetConversion() == "" && t.GetAnyCase() {
		return invalid("the stream type %q changes cases without a conversion", t.GetStreamType())
	}
	numbers, names := map[int32]bool{}, map[string]bool{}
	for _, c := range t.GetCases() {
		if c.GetNumber() <= 0 || !cellatomic.ValidName(c.GetName()) || numbers[c.GetNumber()] || names[c.GetName()] {
			return invalid("the stream type %q has an invalid or repeated case %q", t.GetStreamType(), c.GetName())
		}
		numbers[c.GetNumber()], names[c.GetName()] = true, true
	}
	for _, c := range t.GetCases() {
		if len(c.GetBecomes()) > 0 && t.GetConversion() == "" {
			return invalid("the stream type %q changes cases without a conversion", t.GetStreamType())
		}
		for _, to := range c.GetBecomes() {
			if !numbers[to] {
				return invalid("the case %q of %q becomes a case that does not exist", c.GetName(), t.GetStreamType())
			}
		}
	}
	for i, c := range t.GetClaims() {
		if !cellatomic.ValidNamespace(c.GetNamespace()) || c.GetVersion() != "" && !cellatomic.ValidName(c.GetVersion()) {
			return invalid("the stream type %q has an invalid claim rule", t.GetStreamType())
		}
		if i > 0 && t.GetClaims()[i-1].GetNamespace() == c.GetNamespace() {
			return invalid("the stream type %q has two claim rules for the namespace %q", t.GetStreamType(), c.GetNamespace())
		}
	}
	return nil
}

func sameWork(a, b *v.RequiredProcessing) bool {
	return a.GetSubscriber() == b.GetSubscriber() && a.GetProcessingId() == b.GetProcessingId() && a.GetStreamType() == b.GetStreamType()
}

func work(r *v.RequiredProcessing) string {
	if r.GetProcessingId() == "" {
		return strconv.Quote(r.GetSubscriber())
	}
	return strconv.Quote(r.GetSubscriber()) + " handler " + strconv.Quote(r.GetProcessingId())
}
