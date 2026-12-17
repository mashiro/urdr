//go:build fdbnative

package main

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

var (
	busy    = errors.New("outstanding grant")
	blocked = errors.New("missing, failed or expired audit")
	stale   = errors.New("invalid grant")
)

// receiver models a permanent subscription on one source and shard.
// The expected results are held independently by the trial driver.
type receiver struct {
	probe
	trusted  bool
	offset   time.Duration
	expected []result
}

func openTrial(t *testing.T) fdb.Database {
	if !*owned {
		t.Fatal("requires -owned")
	}
	fdb.MustAPIVersion(740)
	return fdb.MustOpenDatabase("/tmp/fdb.cluster")
}

func newReceiver(db fdb.Database, sparse, trusted bool) *receiver {
	r := &receiver{probe: probe{space: space{fmt.Sprintf("trust/%x/", randBytes()), sparse}, db: db}, trusted: trusted}
	r.gate = r.check
	return r
}

func (r *receiver) write(t *testing.T, c command) {
	r.expected = append(r.expected, result{c, r.append(t, c)})
}

func (r *receiver) key(name string) fdb.Key { return fdb.Key("control/" + r.source + name) }
func (r *receiver) now() time.Time          { return time.Now().Add(r.offset) }
func (r *receiver) check(tx fdb.Transaction) error {
	raw := tx.Get(r.key("audit")).MustGet()
	if len(raw) != 8 || decode(string(raw)) <= uint64(r.now().UnixNano()) {
		return blocked
	}
	return nil
}

// audit runs between write phases. Scan all history, including acknowledged
// rows, independently of the delivery cursor. A failure revokes any grant.
func (r *receiver) audit() error {
	start := r.now()
	data, err := scan(r.db, r.space)
	if err != nil {
		return err
	}
	saved := data[string(r.checkpoint())]
	delete(data, string(r.checkpoint()))
	err = r.auditOwned(r.expected, data)
	if err == nil && saved != "" {
		var n uint64
		found := false
		for _, res := range r.expected {
			for _, row := range res.rows {
				n++
				if saved == number(n)+row.pos {
					found = true
				}
			}
		}
		if !found {
			err = gap
		}
	}
	_, e := r.db.Transact(func(tx fdb.Transaction) (any, error) {
		if err != nil {
			tx.Set(r.key("audit"), []byte("halt"))
			tx.Clear(r.key("grant"))
			return nil, nil
		}
		if string(tx.Get(r.key("audit")).MustGet()) == "halt" {
			return nil, blocked
		}
		tx.Set(r.key("audit"), []byte(number(uint64(start.Add(time.Minute).UnixNano()))))
		return nil, nil
	})
	return errors.Join(err, e)
}

type ticket struct {
	page
	id      string
	expires uint64
}

// encode binds both cursors to a random grant ID. The lane is implicit in
// the durable key. No client-supplied checkpoint can replace the stored one.
func (g ticket) encode() string {
	return number(g.expires) + g.id + number(g.before.seen) + g.before.pos + number(g.after.seen) + g.after.pos
}

func (r *receiver) pull() (ticket, error) {
	v, err := r.db.Transact(func(tx fdb.Transaction) (any, error) {
		if err := r.check(tx); err != nil {
			return nil, err
		}
		current := tx.Get(r.key("grant")).MustGet()
		if current != nil {
			if len(current) < 8 {
				return nil, gap
			}
			if uint64(r.now().Add(-250*time.Millisecond).UnixNano()) < decode(string(current)) {
				return nil, busy
			}
		}
		x, err := r.window(tx, nil, r.trusted)
		if err != nil {
			return nil, err
		}
		p := x.(page)
		if p.lag == 0 {
			return ticket{}, nil
		}
		g := ticket{p, string(randBytes()), uint64(r.now().Add(10 * time.Second).UnixNano())}
		tx.Set(r.key("grant"), []byte(g.encode()))
		return g, nil
	})
	if err != nil {
		return ticket{}, err
	}
	return v.(ticket), nil
}

func (r *receiver) ack(g ticket) error {
	_, err := r.db.Transact(func(tx fdb.Transaction) (any, error) {
		if err := r.check(tx); err != nil {
			return nil, err
		}
		raw := string(tx.Get(r.key("grant")).MustGet())
		if len(g.id) != 16 || len(g.after.pos) != r.width() || raw != g.encode() || uint64(r.now().Add(250*time.Millisecond).UnixNano()) >= g.expires {
			return nil, stale
		}
		if r.trusted {
			old := string(tx.Get(r.checkpoint()).MustGet())
			if g.before.seen == 0 && old != "" || g.before.seen != 0 && old != number(g.before.seen)+g.before.pos {
				return nil, stale
			}
			tx.Set(r.checkpoint(), []byte(number(g.after.seen)+g.after.pos))
		} else if _, err := r.window(tx, &g.page, false); err != nil {
			return nil, err
		}
		tx.Clear(r.key("grant"))
		return nil, nil
	})
	return err
}
