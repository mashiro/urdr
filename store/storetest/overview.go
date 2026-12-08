package storetest

import (
	"fmt"
	"slices"
	"time"

	"github.com/mashiro/urdr/store"
)

var overviewTests = map[string]func(*env){
	// What the applications registered is kept by kind, name and digest.
	"TheRegistryKeepsEachVersionOnce": func(e *env) {
		if got, err := e.s.Registry(e.ctx); err != nil || len(got) != 0 {
			e.Fatalf("Registry of nothing = %+v, %v", got, err)
		}
		entries := []store.RegistryEntry{
			{Kind: store.KindStreamType, Name: "account", Digest: "d1", Data: []byte("account one"), Version: "v0.1.0"},
			{Kind: store.KindProjection, Name: "ledger", Digest: "d2", Data: []byte("ledger"), Version: "v0.1.0"},
			{Kind: store.KindCommand, Name: "x.v1.Do", Digest: "d3", Data: []byte{}, Version: "v0.1.0"},
		}
		if err := e.s.Register(e.ctx, entries); err != nil {
			e.Fatalf("Register: %v", err)
		}
		first, err := e.s.Registry(e.ctx)
		if err != nil || len(first) != 3 {
			e.Fatalf("Registry = %+v, %v; want 3 entries", first, err)
		}
		for _, got := range first {
			if got.FirstSeenAt.IsZero() || got.LastSeenAt.Before(got.FirstSeenAt) || len(got.Data) != 0 || got.Version != "v0.1.0" {
				e.Errorf("entry = %+v, want its times and version, without its data", got)
			}
		}
		time.Sleep(20 * time.Millisecond)
		// Recorded again by a newer urdr, with a new version of one.
		again := []store.RegistryEntry{
			{Kind: store.KindStreamType, Name: "account", Digest: "d1", Data: []byte("account one"), Version: "v0.2.0"},
			{Kind: store.KindStreamType, Name: "account", Digest: "d4", Data: []byte("account two"), Version: "v0.2.0"},
		}
		if err := e.h.Open().Register(e.ctx, again); err != nil {
			e.Fatalf("Register: %v", err)
		}
		got, err := e.s.Registry(e.ctx)
		if err != nil || len(got) != 4 {
			e.Fatalf("Registry = %+v, %v; want 4 entries", got, err)
		}
		var accounts []store.RegistryEntry
		for _, entry := range got {
			if entry.Kind == store.KindStreamType && entry.Name == "account" {
				accounts = append(accounts, entry)
			}
		}
		if len(accounts) != 2 || accounts[0].Digest != "d1" || accounts[1].Digest != "d4" {
			e.Fatalf("account's entries = %+v, want both versions, the first seen first", accounts)
		}
		if a := accounts[0]; a.Version != "v0.2.0" || !a.LastSeenAt.After(a.FirstSeenAt) {
			e.Errorf("the entry recorded again = %+v, want its version and last time updated, its first kept", a)
		}
		// The data comes when asked for.
		ask := []store.RegistryEntry{
			{Kind: store.KindStreamType, Name: "account", Digest: "d4"},
			{Kind: store.KindProjection, Name: "ledger", Digest: "d2"},
		}
		if err := e.s.RegistryData(e.ctx, ask); err != nil {
			e.Fatalf("RegistryData: %v", err)
		}
		if string(ask[0].Data) != "account two" || string(ask[1].Data) != "ledger" {
			e.Errorf("RegistryData set %q and %q", ask[0].Data, ask[1].Data)
		}
	},

	// Activity counts the latest events by stream type, case and time.
	"ActivityCountsTheLatestEvents": func(e *env) {
		since := time.Now().Add(-time.Hour)
		if a, err := e.s.Activity(e.ctx, since, time.Hour, 100); err != nil || a.Head != 0 || len(a.Counts) != 0 || a.Partial {
			e.Fatalf("Activity of an empty log = %+v, %v", a, err)
		}
		e.append("1", 0, 3)
		if _, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{
			{Stream: store.StreamRef{Type: "savings", ID: "1"}, Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}}},
			{Stream: ref("2"), Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}}},
		}}, store.Inline{}); err != nil {
			e.Fatal(err)
		}
		log := e.readable(5)
		head := uint64(0)
		for _, r := range log {
			head = max(head, r.Position)
		}
		a, err := e.s.Activity(e.ctx, since, 2*time.Hour, 100)
		if err != nil {
			e.Fatalf("Activity: %v", err)
		}
		got := map[[2]string]int{}
		for _, c := range a.Counts {
			if c.Bucket != 0 {
				e.Errorf("count %+v is in bucket %d, want 0", c, c.Bucket)
			}
			got[[2]string{c.StreamType, c.Event}] += c.Count
		}
		if a.Head != head || a.Partial || len(got) != 3 || got[[2]string{"account", "deposited"}] != 3 ||
			got[[2]string{"account", "opened"}] != 1 || got[[2]string{"savings", "opened"}] != 1 {
			e.Errorf("activity = %+v, want the head %d and 3 deposits, an account opened and a savings opened", a, head)
		}
		// Past the limit, the counts are of the latest events only.
		a, err = e.s.Activity(e.ctx, since, 2*time.Hour, 2)
		if err != nil {
			e.Fatalf("Activity: %v", err)
		}
		total := 0
		for _, c := range a.Counts {
			total += c.Count
		}
		if !a.Partial || total != 2 || a.Head != head {
			e.Errorf("activity among the latest 2 = %+v, want 2 events counted, partial", a)
		}
		// Events stored before the time are not counted.
		if a, err := e.s.Activity(e.ctx, time.Now().Add(time.Hour), time.Minute, 100); err != nil || len(a.Counts) != 0 || a.Head != head {
			e.Errorf("activity since a time after every event = %+v, %v; want no counts, the head all the same", a, err)
		}
	},

	// The latest events are counted whichever process appended them, and
	// whatever positions they have: the latest are the last appended (in
	// the order the log is read), and Head is the last one's position.
	"ActivityCountsTheLatestEventsOfEveryProcess": func(e *env) {
		stores := e.processes(2)
		var last []store.Record
		for i := range 5 {
			a := events(fmt.Sprint(i), 0, 1)
			a.Writes[0].Events[0].Case = fmt.Sprint("e", i)
			records, err := stores[i%2].Append(e.ctx, a, store.Inline{})
			if err != nil {
				e.Fatal(err)
			}
			last = records
		}
		e.readable(5)
		for limit, want := range map[int][]string{1: {"e4"}, 2: {"e3", "e4"}, 5: {"e0", "e1", "e2", "e3", "e4"}} {
			a, err := e.s.Activity(e.ctx, time.Now().Add(-time.Hour), 2*time.Hour, limit)
			if err != nil {
				e.Fatalf("Activity: %v", err)
			}
			var counted []string
			for _, c := range a.Counts {
				for range c.Count {
					counted = append(counted, c.Event)
				}
			}
			slices.Sort(counted)
			if !slices.Equal(counted, want) || a.Partial != (limit < 5) || a.Head != last[0].Position {
				e.Errorf("activity among the latest %d = %+v, want %v counted, partial %v, head %d", limit, a, want, limit < 5, last[0].Position)
			}
		}
	},
}
