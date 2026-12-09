package storetest

import (
	"time"

	"github.com/mashiro/urdr/store"
)

var overviewTests = map[string]func(*env){
	// What applications register is kept by kind, name, and digest.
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
				e.Errorf("entry = %+v, want times and version without data", got)
			}
		}
		time.Sleep(20 * time.Millisecond)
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
			e.Fatalf("account entries = %+v, want d1 then d4", accounts)
		}
		if a := accounts[0]; a.Version != "v0.2.0" || !a.LastSeenAt.After(a.FirstSeenAt) {
			e.Errorf("updated entry = %+v, want version v0.2.0 and LastSeenAt > FirstSeenAt", a)
		}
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

	// Activity reports TotalEvents across all shards and counts recent events
	// by stream type, case, and time bucket.
	"ActivityCountsTheLatestEvents": func(e *env) {
		since := time.Now().Add(-time.Hour)
		if a, err := e.s.Activity(e.ctx, since, time.Hour, 100); err != nil || a.TotalEvents != 0 || len(a.Counts) != 0 || a.Partial {
			e.Fatalf("Activity of empty log = %+v, %v", a, err)
		}
		e.append("1", 0, 3)
		if _, err := e.s.Append(e.ctx, store.Append{Writes: []store.Write{
			{Stream: store.StreamRef{Type: "savings", ID: "1"}, Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}}},
			{Stream: ref("2"), Events: []store.NewEvent{{Case: "opened", Data: []byte{1}}}},
		}}, nil); err != nil {
			e.Fatal(err)
		}
		e.readable(5)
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
		if a.TotalEvents != 5 || a.Partial || len(got) != 3 || got[[2]string{"account", "deposited"}] != 3 ||
			got[[2]string{"account", "opened"}] != 1 || got[[2]string{"savings", "opened"}] != 1 {
			e.Errorf("Activity = %+v, want TotalEvents=5 and 3 deposits, 1 account opened, 1 savings opened", a)
		}
		// Past the limit, Partial is true and only limit events are counted.
		a, err = e.s.Activity(e.ctx, since, 2*time.Hour, 2)
		if err != nil {
			e.Fatalf("Activity(limit=2): %v", err)
		}
		total := 0
		for _, c := range a.Counts {
			total += c.Count
		}
		if !a.Partial || total != 2 || a.TotalEvents != 5 {
			e.Errorf("Activity(limit=2) = %+v, want Partial=true, total=2, TotalEvents=5", a)
		}
		// Events before since are not counted, while TotalEvents is still reported.
		if a, err := e.s.Activity(e.ctx, time.Now().Add(time.Hour), time.Minute, 100); err != nil || len(a.Counts) != 0 || a.TotalEvents != 5 {
			e.Errorf("Activity(future since) = %+v, %v; want empty counts, TotalEvents=5", a, err)
		}
	},
}
