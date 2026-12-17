// Package fdb substitutes only the transaction boundary for owner-test.sh.
// Unused client operations panic so tests cannot silently use a snapshot.
package fdb

import "sort"

type Key []byte
type KeyConvertible interface{ FDBKey() Key }

func (k Key) FDBKey() Key { return k }

type Selectable interface{}

func FirstGreaterOrEqual(KeyConvertible) Selectable { panic("selector") }
func Printable(b []byte) string                     { return string(b) }
func GetAPIVersion() (int, error)                   { return 740, nil }

type Error struct{ Code int }

func (Error) Error() string { return "fake FDB error" }

type KeyValue struct {
	Key   Key
	Value []byte
}
type KeyRange struct{ Begin, End KeyConvertible }

const StreamingModeLarge = 4
const StreamingModeExact = 1

type RangeOptions struct {
	Limit   int
	Reverse bool
	Mode    int
}
type RangeResult []KeyValue

func (r RangeResult) GetSliceOrPanic() []KeyValue { return r }
func (r RangeResult) Iterator() *RangeResult      { return &r }
func (r RangeResult) Advance() bool               { return len(r) > 0 }
func (r *RangeResult) MustGet() KeyValue {
	row := (*r)[0]
	*r = (*r)[1:]
	return row
}

type FutureByteSlice interface {
	MustGet() []byte
	Get() ([]byte, error)
	IsReady() bool
}
type value []byte

func (v value) MustGet() []byte { return v }

type ReadTransaction interface {
	Get(KeyConvertible) FutureByteSlice
	GetRange(interface{}, RangeOptions) RangeResult
	Snapshot() ReadTransaction
}
type Transaction struct {
	Observe       func(key string, wait bool)
	Data, Writes  map[string][]byte
	Reads         map[string]bool
	AllowSnapshot bool
}

type observed struct {
	value
	wait func()
}

func (o observed) MustGet() []byte { o.wait(); return o.value }

func (tx Transaction) Get(k KeyConvertible) FutureByteSlice {
	s := string(k.FDBKey())
	tx.Reads[s] = true
	v, ok := tx.Writes[s]
	if !ok {
		v = tx.Data[s]
	}
	if tx.Observe != nil {
		tx.Observe(s, false)
		return observed{value(v), func() { tx.Observe(s, true) }}
	}
	return value(v)
}
func (tx Transaction) Set(k KeyConvertible, v []byte) { tx.Writes[string(k.FDBKey())] = v }

// GetRange supports forward bounded scans of immutable data only.
// The double does not model phantom conflicts or read-your-writes ranges.
func (tx Transaction) GetRange(bounds interface{}, opts RangeOptions) RangeResult {
	if opts.Limit <= 0 || len(tx.Writes) != 0 {
		panic("unsupported range")
	}
	r := bounds.(KeyRange)
	lo, hi := string(r.Begin.FDBKey()), string(r.End.FDBKey())
	var keys []string
	for k := range tx.Data {
		if k >= lo && k < hi {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var rows RangeResult
	if len(keys) > opts.Limit {
		keys = keys[:opts.Limit]
	}
	for _, k := range keys {
		rows = append(rows, KeyValue{Key: Key(k), Value: tx.Get(Key(k)).MustGet()})
	}
	return rows
}
func (tx Transaction) Snapshot() ReadTransaction {
	if !tx.AllowSnapshot || len(tx.Writes) != 0 {
		panic("snapshot")
	}
	// Probe the same data without adding read conflicts to the transaction.
	tx.Reads = map[string]bool{}
	return tx
}

type Transactor interface {
	Transact(func(Transaction) (interface{}, error)) (interface{}, error)
	ReadTransact(func(ReadTransaction) (interface{}, error)) (interface{}, error)
}
type Database interface {
	Transactor
	Options() Options
}
type Options interface {
	SetTransactionTimeout(int64) error
	SetTransactionRetryLimit(int64) error
}

func MustAPIVersion(int)                             { panic("native") }
func OpenDatabase(string) (Database, error)          { panic("native") }
func (value) IsReady() bool                          { panic("ready") }
func (value) Get() ([]byte, error)                   { panic("get") }
func (Transaction) Clear(KeyConvertible)             { panic("clear") }
func (Transaction) Commit() interface{ Get() error } { panic("commit") }

// Stamped layouts require native commit ordering.
type FutureKey interface{ Get() (Key, error) }

func (Transaction) GetVersionstamp() FutureKey                    { panic("native") }
func (Transaction) SetVersionstampedKey(KeyConvertible, []byte)   { panic("native") }
func (Transaction) SetVersionstampedValue(KeyConvertible, []byte) { panic("native") }
func (Transaction) Add(KeyConvertible, []byte)                    { panic("native") }
func PrefixRange([]byte) (KeyRange, error)                        { panic("native") }
