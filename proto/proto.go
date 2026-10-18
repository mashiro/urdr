// Package proto holds urdr's own protos (urdr/v1) and protovalidate's
// buf/validate/validate.proto, which they and applications import, so that
// "urdr proto" writes them out for an application's buf workspace without
// the Buf Schema Registry.
package proto

import "embed"

// Files holds urdr/v1/*.proto and buf/validate/validate.proto (with its
// LICENSE), at their import paths.
//
//go:embed urdr/v1/*.proto buf/validate/validate.proto buf/validate/LICENSE
var Files embed.FS
