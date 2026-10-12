package urdr

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// personalField is an event field marked as personal data.
type personalField struct {
	field protoreflect.FieldDescriptor
	// subject is the field holding the subject's id; nil for the stream.
	subject protoreflect.FieldDescriptor
}

// sealedPrefix marks a sealed value, so values stored before a field was
// marked read as they are.
const sealedPrefix = "urdr1:"

// personalFields finds the fields of the union's events marked as personal
// data.
func personalFields(union protoreflect.OneofDescriptor) (map[protoreflect.FieldNumber][]personalField, error) {
	found := map[protoreflect.FieldNumber][]personalField{}
	cases := union.Fields()
	for i := range cases.Len() {
		c := cases.Get(i)
		if c.Message() == nil {
			continue
		}
		fields := c.Message().Fields()
		for j := range fields.Len() {
			f := fields.Get(j)
			if !proto.HasExtension(f.Options(), urdrv1.E_Personal) {
				continue
			}
			if f.IsList() || f.IsMap() || (f.Kind() != protoreflect.StringKind && f.Kind() != protoreflect.BytesKind) {
				return nil, fmt.Errorf("urdr: %s is marked as personal data but is not a string or bytes field", f.FullName())
			}
			pf := personalField{field: f}
			if name := proto.GetExtension(f.Options(), urdrv1.E_Personal).(*urdrv1.PersonalData).GetSubjectField(); name != "" {
				pf.subject = fields.ByName(protoreflect.Name(name))
				if pf.subject == nil || pf.subject.Kind() != protoreflect.StringKind || pf.subject.IsList() {
					return nil, fmt.Errorf("urdr: %s names %q as its subject, which is not a string field of %s", f.FullName(), name, c.Message().FullName())
				}
			}
			found[c.Number()] = append(found[c.Number()], pf)
		}
	}
	return found, nil
}

// subjectOf returns whose data the field of the event is.
func subjectOf(stream store.StreamRef, event protoreflect.Message, f personalField) string {
	if f.subject == nil {
		return stream.String()
	}
	return event.Get(f.subject).String()
}

// seal returns a copy of the event with its personal data encrypted under
// its subjects' keys, creating missing keys.
func (s *Stream[S, E]) seal(ctx context.Context, ref store.StreamRef, e E, union protoreflect.FieldDescriptor, fields []personalField) (E, error) {
	sealed := proto.Clone(e).(E)
	event := sealed.ProtoReflect().Mutable(union).Message()
	var subjects []string
	for _, f := range fields {
		if event.Has(f.field) {
			subjects = append(subjects, subjectOf(ref, event, f))
		}
	}
	if len(subjects) == 0 {
		return e, nil
	}
	keys, err := s.app.engine.Store.SubjectKeys(ctx, subjects, &ref)
	if err != nil {
		return e, err
	}
	for _, f := range fields {
		if !event.Has(f.field) {
			continue
		}
		subject := subjectOf(ref, event, f)
		key, ok := keys[subject]
		if !ok {
			return e, fmt.Errorf("urdr: no key for subject %q", subject)
		}
		v := event.Get(f.field)
		var plain []byte
		if f.field.Kind() == protoreflect.StringKind {
			plain = []byte(v.String())
		} else {
			plain = v.Bytes()
		}
		ct, err := encrypt(key, plain)
		if err != nil {
			return e, err
		}
		if f.field.Kind() == protoreflect.StringKind {
			event.Set(f.field, protoreflect.ValueOfString(sealedPrefix+base64.RawStdEncoding.EncodeToString(ct)))
		} else {
			event.Set(f.field, protoreflect.ValueOfBytes(append([]byte(sealedPrefix), ct...)))
		}
	}
	return sealed, nil
}

// open decrypts the event's personal data in place, emptying the fields of
// forgotten subjects.
func (s *Stream[S, E]) open(ctx context.Context, ref store.StreamRef, e E, union protoreflect.FieldDescriptor, fields []personalField) error {
	event := e.ProtoReflect().Mutable(union).Message()
	sealed := map[int][]byte{}
	var subjects []string
	for i, f := range fields {
		if !event.Has(f.field) {
			continue
		}
		v := event.Get(f.field)
		if f.field.Kind() == protoreflect.StringKind {
			str, ok := strings.CutPrefix(v.String(), sealedPrefix)
			if !ok {
				continue
			}
			ct, err := base64.RawStdEncoding.DecodeString(str)
			if err != nil {
				return err
			}
			sealed[i] = ct
		} else {
			ct, ok := bytes.CutPrefix(v.Bytes(), []byte(sealedPrefix))
			if !ok {
				continue
			}
			sealed[i] = ct
		}
		subjects = append(subjects, subjectOf(ref, event, f))
	}
	if len(sealed) == 0 {
		return nil
	}
	keys, err := s.app.engine.Store.SubjectKeys(ctx, subjects, nil)
	if err != nil {
		return err
	}
	for i, ct := range sealed {
		f := fields[i]
		key, ok := keys[subjectOf(ref, event, f)]
		if !ok {
			event.Clear(f.field)
			continue
		}
		plain, err := decrypt(key, ct)
		if err != nil {
			return err
		}
		if f.field.Kind() == protoreflect.StringKind {
			event.Set(f.field, protoreflect.ValueOfString(string(plain)))
		} else {
			event.Set(f.field, protoreflect.ValueOfBytes(plain))
		}
	}
	return nil
}

func encrypt(key, plain []byte) ([]byte, error) {
	gcm, err := newGCM(key)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(nonce, nonce, plain, nil), nil
}

func decrypt(key, sealed []byte) ([]byte, error) {
	gcm, err := newGCM(key)
	if err != nil {
		return nil, err
	}
	if len(sealed) < gcm.NonceSize() {
		return nil, errors.New("urdr: sealed personal data is too short")
	}
	return gcm.Open(nil, sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():], nil)
}

func newGCM(key []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// Forget deletes a subject's key: its personal data in stored events then
// reads as empty, and the snapshots of the streams holding it are dropped.
// A stream's own data belongs to the subject named after the stream, e.g.
// "account-1". Read-model tables are the application's to clean.
func (a *App) Forget(ctx context.Context, subject string) error {
	return a.engine.Store.Forget(ctx, subject)
}
