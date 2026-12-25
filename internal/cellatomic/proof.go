package cellatomic

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

type preparedRequest interface {
	GetCommand() string
	GetCommandId() string
	GetPayload() []byte
	GetEphemeralOutcome() bool
	GetDecideBefore() *timestamppb.Timestamp
}

// ProofKey binds both targets in order, within one Cell. A new preparation
// after a finite retention period must not inherit the earlier proof.
func ProofKey(r preparedRequest, epoch string, refs []store.StreamRef) [32]byte {
	b := protowire.AppendString(nil, epoch)
	b = protowire.AppendString(b, r.GetCommand())
	b = protowire.AppendString(b, r.GetCommandId())
	hash := sha256.Sum256(r.GetPayload())
	b = append(b, hash[:]...)
	b = append(b, byte(len(refs)))
	for _, ref := range refs {
		b = protowire.AppendString(b, ref.Type)
		b = protowire.AppendString(b, ref.ID)
	}
	if r.GetEphemeralOutcome() {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	if d := r.GetDecideBefore(); d != nil {
		b = binary.BigEndian.AppendUint64(b, uint64(d.GetSeconds()))
		b = binary.BigEndian.AppendUint32(b, uint32(d.GetNanos()))
	}
	return sha256.Sum256(b)
}

// WantsProof excludes execution, history reads and ordinary outcome reads.
func WantsProof(r *v.LookupDecisionRequest) bool {
	return r.GetPrepared() && r.GetReconcileErased() && r.GetEpoch() != "" && !r.HasHistoryAfterVersion()
}

// Proof holds only the committed versions and a rejection bit. The checksum
// covers the key too, so a misplaced record cannot confirm another decision.
func Proof(key [32]byte, versions []uint64, rejected bool) []byte {
	data := make([]byte, 33, 49)
	copy(data, key[:])
	if rejected {
		data[32] = 1
	}
	for _, v := range versions {
		data = binary.BigEndian.AppendUint64(data, v)
	}
	sum := sha256.Sum256(data)
	copy(data, sum[:])
	return data
}

// ConfirmErased reports a retained decision on a deleted target. A missing
// record never proves that the command was rejected.
func ConfirmErased(r *v.LookupDecisionRequest, refs []store.StreamRef, data []byte) error {
	bad := connect.NewError(connect.CodeDataLoss, "invalid retained command proof")
	if len(data) != 33+8*len(refs) || data[32] > 1 {
		return bad
	}
	versions := make([]uint64, len(refs))
	for i := range versions {
		versions[i] = binary.BigEndian.Uint64(data[33+8*i:])
	}
	rejected := data[32] == 1
	if !bytes.Equal(data, Proof(ProofKey(r, r.GetEpoch(), refs), versions, rejected)) {
		return bad
	}
	return Erased(r, r.GetEpoch(), versions, rejected)
}
