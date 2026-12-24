package foundationdb

import (
	"crypto/sha256"
	"math"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// The value of a log row is a format of this adapter, which no client sees:
//
//	hash of the rest (32 bytes) | length of the epoch (1 byte) | epoch | record
//
// The epoch is the one of the commit. It must be the one of the row's place in
// the log, which tells a damaged or partly restored log. The record has no
// position, because the row's key is the place.

// encodeEvent returns the value of a log row.
func encodeEvent(epoch string, rec *v.ClusterRecord) ([]byte, error) {
	if epoch == "" || len(epoch) > math.MaxUint8 {
		return nil, gap()
	}
	raw := make([]byte, sha256.Size, sha256.Size+1+len(epoch)+proto.Size(rec))
	raw = append(raw, byte(len(epoch)))
	raw = append(raw, epoch...)
	raw, err := proto.MarshalOptions{}.MarshalAppend(raw, rec)
	if err != nil {
		return nil, invalid()
	}
	hash := sha256.Sum256(raw[sha256.Size:])
	copy(raw, hash[:])
	return raw, nil
}

// decodeEvent reads the value of a log row into rec and returns the epoch
// stored with it, which the caller compares to the row's place.
func decodeEvent(raw []byte, rec *v.ClusterRecord) (epoch string, ok bool) {
	if len(raw) <= sha256.Size {
		return "", false
	}
	body := raw[sha256.Size:]
	if sha256.Sum256(body) != [sha256.Size]byte(raw[:sha256.Size]) {
		return "", false
	}
	n := int(body[0])
	if n == 0 || len(body) <= 1+n {
		return "", false
	}
	if proto.Unmarshal(body[1+n:], rec) != nil || !rec.HasEvent() || rec.GetPosition() != "" {
		return "", false
	}
	return string(body[1 : 1+n]), true
}
