// Package scoped encodes values that belong to one database.
package scoped

import (
	"encoding/base64"
	"encoding/binary"
	"hash/crc32"
	"strings"
)

var (
	base64URL = base64.RawURLEncoding.Strict()
	table     = crc32.MakeTable(crc32.Castagnoli)
)

// Encode returns body as opaque text in the named format. The text has only
// characters that need no escaping in a URL or a state key. It ends in a
// checksum of everything before, because nothing else tells a reader who does
// not know the body that a part of it is missing.
func Encode(format, source string, body []byte) string {
	scope := format + "." + base64URL.EncodeToString([]byte(source)) + "."
	sum := crc32.Update(crc32.Checksum([]byte(scope), table), table, body)
	return scope + base64URL.EncodeToString(binary.BigEndian.AppendUint32(body[:len(body):len(body)], sum))
}

// Decode reads what Encode returned for a source and a body that are not empty.
// The checksum finds damage. It does not prove who encoded the value.
func Decode(format, value string) (source string, body []byte, ok bool) {
	parts := strings.Split(value, ".")
	if len(parts) != 3 || parts[0] != format {
		return "", nil, false
	}
	src, err := base64URL.DecodeString(parts[1])
	if err != nil || len(src) == 0 {
		return "", nil, false
	}
	raw, err := base64URL.DecodeString(parts[2])
	if err != nil || len(raw) <= crc32.Size {
		return "", nil, false
	}
	source, body = string(src), raw[:len(raw)-crc32.Size]
	// Base64 also ignores line breaks, so compare the text.
	return source, body, Encode(format, source, body) == value
}
