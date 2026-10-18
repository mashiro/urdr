package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	ucli "github.com/urfave/cli/v3"

	urdrproto "github.com/mashiro/urdr/proto"
)

// protoCommand returns "urdr proto", which writes the protos that an
// application's protos import (urdr/v1 and buf/validate) into a directory
// of its buf workspace.
func (c *cli) protoCommand() *ucli.Command {
	return &ucli.Command{
		Name:      "proto",
		Usage:     "writes urdr's protos and protovalidate's into a directory, for the application's buf workspace to list as a module",
		Arguments: args("dir"),
		Action: func(_ context.Context, cmd *ucli.Command) error {
			dir := cmd.StringArg("dir")
			if dir == "" {
				return errors.New("the directory is empty; name one, e.g. third_party/proto")
			}
			return writeProtos(dir)
		},
	}
}

// writeProtos writes urdrproto.Files into dir at their import paths, and
// removes the other .proto files of dir/urdr/v1, which an earlier urdr may
// have written.
func writeProtos(dir string) error {
	keep := map[string]bool{}
	err := fs.WalkDir(urdrproto.Files, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := urdrproto.Files.ReadFile(path)
		if err != nil {
			return err
		}
		out := filepath.Join(dir, filepath.FromSlash(path))
		keep[out] = true
		if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
			return err
		}
		return os.WriteFile(out, data, 0o644)
	})
	if err != nil {
		return err
	}
	own := filepath.Join(dir, "urdr", "v1")
	entries, err := os.ReadDir(own)
	if err != nil {
		return err
	}
	for _, e := range entries {
		path := filepath.Join(own, e.Name())
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".proto") && !keep[path] {
			if err := os.Remove(path); err != nil {
				return fmt.Errorf("removing %s, which this urdr does not have: %w", path, err)
			}
		}
	}
	return nil
}
