package store

import (
	"encoding/base64"
	"errors"
	"strings"
)

// ScopePosition binds an opaque position to its durable database identity.
// An empty position remains empty (no causal dependency).
func ScopePosition(source, position string) string {
	if position == "" {
		return ""
	}
	return "s1." + base64.RawURLEncoding.EncodeToString([]byte(source)) + "." + base64.RawURLEncoding.EncodeToString([]byte(position))
}

// ScopeOutcome returns the command position on its original database.
// Outcomes copied between cells already carry that database's identity.
func ScopeOutcome(source, token string) string {
	if strings.HasPrefix(token, "s1.") {
		return token
	}
	return ScopePosition(source, token)
}

// PositionSource decodes a scoped token or subscription cursor. Callers must
// compare source with the intended database before using the local position.
func PositionSource(value string) (source, position string, err error) {
	if value == "" {
		return "", "", nil
	}
	parts := strings.Split(value, ".")
	if len(parts) != 3 || parts[0] != "s1" {
		return "", "", errors.New("urdr: position has no source identity")
	}
	src, e1 := base64.RawURLEncoding.DecodeString(parts[1])
	pos, e2 := base64.RawURLEncoding.DecodeString(parts[2])
	if e1 != nil || e2 != nil || len(src) == 0 || len(pos) == 0 {
		return "", "", errors.New("urdr: invalid source position")
	}
	return string(src), string(pos), nil
}

// LocalPosition validates a source-scoped position before removing its scope.
func LocalPosition(source, value string) (string, error) {
	if value == "" {
		return "", nil
	}
	got, local, err := PositionSource(value)
	if err != nil {
		return "", err
	}
	if got != source {
		return "", errors.New("urdr: position belongs to another database")
	}
	return local, nil
}
