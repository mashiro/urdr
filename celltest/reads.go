package celltest

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// readOf is a decision on the rows "id=data" that the list has for an email.
func readOf(version, email string, rows ...string) *v.RowsRead {
	listed := make([]*v.ListedRow, len(rows))
	for i, row := range rows {
		id, data, _ := strings.Cut(row, "=")
		listed[i] = v.ListedRow_builder{StreamId: id, Data: []byte(data)}.Build()
	}
	return v.RowsRead_builder{List: "orders", Version: version, Index: "email", Value: email, Digest: cellatomic.RowsDigest(listed)}.Build()
}

// decision places an order, or refuses to, on the ground of rows. A command ID
// that is used again is the same command.
func (e *emissionCell) decision(command, id string, version uint64, row *v.RowChange, reads ...*v.RowsRead) (*v.CommitAtomicResponse, error) {
	return e.CommitAtomic(e.t.Context(), e.decided(command, id, version, row, reads...))
}

func (e *emissionCell) decided(command, id string, version uint64, row *v.RowChange, reads ...*v.RowsRead) *v.CommitAtomicRequest {
	d := v.CommitDecisionRequest_builder{StreamType: "order", StreamId: id, Command: "order", CommandId: command, Payload: []byte(command), ExpectedVersion: version,
		Events: []*v.DecidedEvent{event(placed)}}.Build()
	d.SetPrepared(e.prepared)
	e.follows(listed("1"), d)
	r := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d}, Reads: reads}.Build()
	if row == nil {
		d.SetEvents(nil)
		d.SetRejection([]byte("full"))
	} else {
		r.SetRows([]*v.RowChange{row})
	}
	return r
}

func reason(want string) func(error) bool {
	return func(err error) bool {
		return connect.CodeOf(err) == connect.CodeAborted && cellatomic.HasReason(err, want)
	}
}

// checkPreparedRowReads is checkRowReads for prepared requests, which a client
// of an HTTP Cell sends in another form.
func checkPreparedRowReads(t *testing.T, e *emissionCell) {
	e.prepared = true
	checkRowReads(t, e)
}

// checkRowReads decides on rows that change, or do not, before the commit.
func checkRowReads(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	n := 0
	try := func(id string, row *v.RowChange, reads ...*v.RowsRead) error {
		n++
		_, err := e.decision(fmt.Sprint("try-", n), id, 0, row, reads...)
		return err
	}
	changed, outdated := reason(cellatomic.RowsChangedReason), reason(cellatomic.RowsOutdatedReason)

	e.must(try("a", orderRow(0, "x@a", "a1"), readOf("1", "x@a")))
	e.want("a row that came", try("b", orderRow(0, "x@a", "b1"), readOf("1", "x@a")), changed)
	e.want("a rejection for rows that are not there", try("b", nil, readOf("1", "x@a", "a=a1", "z=z1")), changed)
	e.wantRows("1", "", "a=a1") // A refused decision leaves nothing.
	e.must(try("b", orderRow(0, "x@a", "b1"), readOf("1", "x@a", "a=a1")))
	e.must(try("c", nil, readOf("1", "x@a", "b=b1", "a=a1"))) // In any order.

	// Rows of other values do not matter.
	e.must(e.put("other", 0, orderRow(0, "y@a", "o1")))
	e.must(try("d", orderRow(0, "", ""), readOf("1", "x@a", "a=a1", "b=b1")))
	e.must(e.put("a", 1, orderRow(0, "x@a", "a2")))
	e.want("a row with other data", try("e", orderRow(0, "x@a", "e1"), readOf("1", "x@a", "a=a1", "b=b1")), changed)
	e.must(e.put("a", 2, orderRow(0, "y@a", "a3")))
	e.want("a row that went to another value", try("e", orderRow(0, "x@a", "e1"), readOf("1", "x@a", "a=a2", "b=b1")), changed)
	// Each of the values counts.
	e.want("one of two values", try("e", orderRow(0, "x@a", "e1"), readOf("1", "x@a", "b=b1"), readOf("1", "y@a", "other=o1")), changed)
	e.must(try("e", orderRow(0, "x@a", "e1"), readOf("1", "x@a", "b=b1"), readOf("1", "y@a", "other=o1", "a=a3")))
	e.remove("e")
	e.want("a stream that was deleted", try("f", orderRow(0, "x@a", "f1"), readOf("1", "x@a", "b=b1", "e=e1")), changed)

	// A command that is sent again gets its outcome, whatever the rows are now.
	for _, row := range []*v.RowChange{orderRow(0, "x@a", "f1"), nil} {
		id := map[bool]string{true: "g", false: "f"}[row == nil]
		read := readOf("1", "x@a", "b=b1")
		if row == nil {
			read = readOf("1", "x@a", "b=b1", "f=f1")
		}
		first, err := e.decision("again-"+id, id, 0, row, read)
		e.must(err)
		second, err := e.decision("again-"+id, id, 0, row, readOf("1", "x@a"))
		if err != nil || !second.GetReplayed() || string(second.GetRejection()) != string(first.GetRejection()) {
			t.Fatal(second, err)
		}
	}
	bad := readOf("1", "x@a")
	bad.SetDigest([]byte("short"))
	e.want("a digest that is none", try("h", orderRow(0, "x@a", "h1"), bad), code(connect.CodeInvalidArgument))

	// Rows that are missing or outdated are no ground for a decision.
	now := []string{"b=b1", "f=f1"}
	e.must(try("h", orderRow(0, "", ""), readOf("1", "x@a", now...)))
	e.want("a version that nobody has declared", try("i", nil, readOf("2", "x@a")), outdated)
	e.extend(listed("2"))
	e.want("a version without the rows of stored events", try("i", nil, readOf("2", "x@a")), outdated)
	d := e.order(orders(), "b", 1, placed)
	e.follows(listed(), d)
	e.must(e.commit(d))
	e.want("a row that another release has left behind", try("i", nil, readOf("1", "x@a", now...)), outdated)
	e.want("the same for another value", try("i", nil, readOf("1", "z@a")), outdated)
	if _, err := e.storeRows("1", nil, "b=2"); err != nil {
		t.Fatal(err)
	}
	e.must(try("i", nil, readOf("1", "x@a", "b=b/2", "f=f1")))
}

// checkRowReadRace has many commands decide at once that a value has at most
// three rows, while others free a place.
func checkRowReadRace(t *testing.T, e *emissionCell) {
	e.extend(listed("1"))
	const most = 3
	var commands, joined, full atomic.Int64
	rowsNow := func() ([]string, bool) {
		out, err := e.page("1", "x@a", "", 0)
		if err != nil {
			t.Error(err)
			return nil, false
		}
		var rows []string
		for _, r := range out.GetRows() {
			rows = append(rows, r.GetStreamId()+"="+string(r.GetData()))
		}
		if len(rows) > most {
			t.Errorf("%q are more than %d", rows, most)
		}
		return rows, true
	}
	e.read()
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 12 {
				id := fmt.Sprintf("%d-%d", w, i)
				for {
					rows, ok := rowsNow()
					if !ok {
						return
					}
					row := orderRow(0, "x@a", "in")
					if len(rows) >= most {
						row = nil
					}
					command, read := fmt.Sprint("c", commands.Add(1)), readOf("1", "x@a", rows...)
					_, err := e.decision(command, id, 0, row, read)
					for connect.CodeOf(err) == connect.CodeUnavailable {
						_, err = e.decision(command, id, 0, row, read) // It may be decided.
					}
					if connect.CodeOf(err) == connect.CodeAborted {
						continue
					}
					if err != nil {
						t.Error(err)
						return
					}
					if row == nil {
						full.Add(1)
						break
					}
					joined.Add(1)
					if i%6 == 5 {
						break // This one stays.
					}
					if _, err := e.decision("leave-"+id, id, 1, orderRow(0, "", "")); err != nil && connect.CodeOf(err) != connect.CodeUnavailable {
						t.Error(err)
						return
					}
					break
				}
			}
		})
	}
	wg.Wait()
	if joined.Load() == 0 || full.Load() == 0 {
		t.Error("the commands did not meet")
	}
	t.Logf("%d joined, %d found it full, %d attempts", joined.Load(), full.Load(), commands.Load())
}
