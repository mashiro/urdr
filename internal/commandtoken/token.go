// Package commandtoken encodes the events that a command wrote as a token.
// The Cell that issues a token can later tell that every part of it is as
// issued, without reading the recorded command. The parts are readable to
// whoever holds the token.
package commandtoken

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"math"
	"strings"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

const (
	format = "c3."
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

// Token is what a token says. Parse reads it without checking who issued it.
type Token struct {
	Source string
	// Epoch identifies the history of the source at the commit. It has no order.
	Epoch string
	// Expires is the end of the query period, in microseconds. The outcome of
	// the command can stay recorded for a longer or a shorter time.
	Expires time.Time
	// Ranges is empty for a command that wrote no events.
	Ranges []Range
}

// Issuer issues and verifies the tokens of one database.
type Issuer struct {
	source, epoch string
	key           []byte
}

// NewIssuer returns the issuer of a database in its current epoch. The key
// must be stored with the database and never sent to a client.
func NewIssuer(source, epoch string, key []byte) Issuer {
	if source == "" || epoch == "" || len(key) < 16 {
		panic("urdr: incomplete identity of a database")
	}
	return Issuer{source, epoch, key}
}

// Epoch returns the current epoch, which a Cell records with each command.
func (i Issuer) Epoch() string { return i.epoch }

// DefaultLifetime is the query period of a token unless a Cell sets another.
const DefaultLifetime = 24 * time.Hour

// Expiry returns the end of the query period of a command that commits at now.
// A Cell records it with the outcome, so that a replay does not extend it.
func Expiry(now time.Time, lifetime time.Duration) time.Time {
	return now.Add(lifetime).UTC().Truncate(time.Microsecond)
}

// Issue returns the token of a command that committed in the epoch, for queries
// before expires. It leaves out a range without events. The same arguments give
// the same token.
func (i Issuer) Issue(epoch string, expires time.Time, ranges ...Range) string {
	if expires.UnixMicro() <= 0 {
		panic("urdr: a token needs the end of its query period")
	}
	body := appendText(nil, i.source)
	body = appendText(body, epoch)
	body = binary.AppendUvarint(body, uint64(expires.UnixMicro()))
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
	return i.sign(format + base64URL.EncodeToString(body))
}

func (i Issuer) sign(text string) string {
	mac := hmac.New(sha256.New, i.key)
	mac.Write([]byte(text))
	return text + "." + base64URL.EncodeToString(mac.Sum(nil)[:16])
}

// Verify returns the ranges of a token that this database issued in its
// current epoch, and InvalidArgument for any other. After its query period a
// genuine token is FailedPrecondition, whatever became of its events. The caller
// passes the error to cellatomic.Refusal, because the epoch is the one in which
// its process opened the database.
func (i Issuer) Verify(token string, now time.Time) ([]Range, error) {
	t, err := Parse(token)
	if err != nil {
		return nil, err
	}
	if t.Source != i.source {
		return nil, invalid("the command token belongs to another database")
	}
	if !hmac.Equal([]byte(i.sign(token[:strings.LastIndexByte(token, '.')])), []byte(token)) {
		return nil, invalid("the command token was changed after the database issued it")
	}
	if t.Epoch != i.epoch {
		return nil, cellatomic.TokenRestored()
	}
	if !now.Before(t.Expires) {
		return nil, cellatomic.TokenExpired()
	}
	return t.Ranges, nil
}

// Parse reads a token without checking that a database issued it.
func Parse(token string) (Token, error) {
	bad := invalid("invalid command token")
	text, ok := strings.CutPrefix(token, format)
	text, _, signed := strings.Cut(text, ".")
	body, err := base64URL.DecodeString(text)
	if !ok || !signed || err != nil {
		return Token{}, bad
	}
	d := decoder{body: body}
	t := Token{Source: d.text(), Epoch: d.text()}
	expires := d.number()
	if expires == 0 || expires > math.MaxInt64 {
		return Token{}, bad
	}
	t.Expires = time.UnixMicro(int64(expires)).UTC()
	for len(d.body) > 0 && !d.failed {
		// Each position includes the source. Bound the number of copies
		// before decoding another range from an unverified token.
		if len(t.Ranges) == maxRanges {
			return Token{}, bad
		}
		r := Range{Stream: store.StreamRef{Type: d.text(), ID: d.text()}, First: d.number(), Last: d.number()}
		shard := d.number()
		if r.First == 0 || r.Last < r.First || r.Last > math.MaxInt64 || shard >= store.MaxShards {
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
