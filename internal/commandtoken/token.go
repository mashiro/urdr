// Package commandtoken encodes the events that a command wrote as a token.
// Whoever holds a token can read and change it, so a Cell compares it with the
// events that it has.
package commandtoken

import (
	"encoding/base64"
	"encoding/binary"
	"math"
	"strings"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

const (
	format = "c4."
	// maxRanges is how many streams a command writes at most.
	maxRanges = 2
)

var base64URL = base64.RawURLEncoding.Strict()

// Range is the events that a command appended to one stream.
type Range struct {
	Stream store.StreamRef
	// First and Last are stream versions, both included.
	First, Last uint64
	// Position is the ID of the last event.
	Position string
}

// Appended returns the range of the count events that end at version last.
func Appended(ref store.StreamRef, last, count uint64, position string) Range {
	return Range{Stream: ref, First: last - count + 1, Last: last, Position: position}
}

// Token is what a token says.
type Token struct {
	Source string
	// Epoch identifies the history of the source at the commit. It has no order.
	Epoch string
	// Ranges is empty for a command that wrote no events.
	Ranges []Range
}

// Issuer issues and reads the tokens of one database.
type Issuer struct {
	source, epoch string
}

// NewIssuer returns the issuer of a database in its current epoch.
func NewIssuer(source, epoch string) Issuer {
	if source == "" || epoch == "" {
		panic("urdr: incomplete identity of a database")
	}
	return Issuer{source, epoch}
}

// Epoch returns the current epoch, which a Cell records with each command.
func (i Issuer) Epoch() string { return i.epoch }

// Issue returns the token of a command that committed in the epoch. It leaves out
// a range without events. The same arguments give the same token.
func (i Issuer) Issue(epoch string, ranges ...Range) string {
	body := appendText(nil, i.source)
	body = appendText(body, epoch)
	for _, r := range ranges {
		if r.First > r.Last {
			continue
		}
		last, err := store.ParsePosition(r.Position)
		if err != nil || last.Source != i.source || last.Epoch != epoch || last.Key == "" {
			panic("urdr: a token names an event of its own commit")
		}
		body = appendText(body, r.Stream.Type)
		body = appendText(body, r.Stream.ID)
		body = binary.AppendUvarint(body, r.First)
		body = binary.AppendUvarint(body, r.Last)
		body = binary.AppendUvarint(body, uint64(last.Shard))
		body = appendText(body, last.Key)
	}
	return format + base64URL.EncodeToString(body)
}

// Ranges returns the ranges of a token of this database and its current epoch, and
// InvalidArgument for any other. Its caller still has to find the events. It
// passes the error to cellatomic.Refusal, because the epoch is the one in which
// its process opened the database.
func (i Issuer) Ranges(token string) ([]Range, error) {
	t, err := Parse(token)
	if err != nil {
		return nil, err
	}
	if t.Source != i.source {
		return nil, invalid("the command token belongs to another database")
	}
	if t.Epoch != i.epoch {
		return nil, cellatomic.TokenRestored()
	}
	return t.Ranges, nil
}

// Unknown is the error for a token whose events the database does not have.
func Unknown() error {
	return invalid("the command token names events that the database does not have")
}

// Parse reads a token of any database.
func Parse(token string) (Token, error) {
	bad := invalid("invalid command token")
	text, ok := strings.CutPrefix(token, format)
	body, err := base64URL.DecodeString(text)
	if !ok || err != nil {
		return Token{}, bad
	}
	d := decoder{body: body}
	t := Token{Source: d.text(), Epoch: d.text()}
	for len(d.body) > 0 && !d.failed {
		// Each position includes the source. Bound the number of copies
		// before decoding another range.
		if len(t.Ranges) == maxRanges {
			return Token{}, bad
		}
		r := Range{Stream: store.StreamRef{Type: d.text(), ID: d.text()}, First: d.number(), Last: d.number()}
		shard := d.number()
		if r.First == 0 || r.Last < r.First || r.Last > math.MaxInt64 || shard >= store.MaxShards ||
			!cellatomic.ValidStream(r.Stream.Type, r.Stream.ID) {
			return Token{}, bad
		}
		r.Position = store.Position{Source: t.Source, Epoch: t.Epoch, Shard: int(shard), Key: d.text()}.String()
		if _, err := store.ParsePosition(r.Position); err != nil {
			return Token{}, bad
		}
		t.Ranges = append(t.Ranges, r)
	}
	if d.failed {
		return Token{}, bad
	}
	return t, nil
}

func invalid(reason string) error { return connect.NewError(connect.CodeInvalidArgument, reason) }

func appendText(b []byte, s string) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

type decoder struct {
	body   []byte
	failed bool
}

func (d *decoder) number() uint64 {
	n, size := binary.Uvarint(d.body)
	if size <= 0 {
		d.failed = true
		return 0
	}
	d.body = d.body[size:]
	return n
}

// text reads a string, which is never empty.
func (d *decoder) text() string {
	n := d.number()
	if n == 0 || n > uint64(len(d.body)) {
		d.failed = true
		return ""
	}
	s := string(d.body[:n])
	d.body = d.body[n:]
	return s
}
