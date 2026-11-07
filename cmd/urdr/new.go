package main

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime/debug"
	"strings"
	"text/template"

	ucli "github.com/urfave/cli/v3"
)

// starter holds the templates urdr new writes: starter/project the files
// of a module and its buf workspace, and starter/app the application,
// which examples/starter holds as urdr new writes it.
//
//go:embed starter
var starter embed.FS

// urdrModule is urdr's module path.
const urdrModule = "github.com/mashiro/urdr"

// starterData is what the starter's templates are written with.
type starterData struct {
	// Module is the application's module path, and Name its last element.
	Module, Name string
	// Version is the urdr version go.mod requires, or empty for go mod
	// tidy to take the latest.
	Version string
}

// newCommand returns "urdr new", which starts an application in a new
// directory.
func (c *cli) newCommand() *ucli.Command {
	var module string
	return &ucli.Command{
		Name: "new",
		Usage: "starts an application in a new directory: a Go module with a service of tasks (commands, queries, " +
			"a projection, a reactor, authentication and a server), its buf workspace, and urdr's protos",
		Arguments: args("dir"),
		Flags: []ucli.Flag{
			&ucli.StringFlag{Name: "module", Destination: &module,
				Usage: "the Go module `path`; the directory's name by default"},
		},
		Action: func(_ context.Context, cmd *ucli.Command) error {
			dir := cmd.StringArg("dir")
			if dir == "" {
				return errors.New("the directory is empty; name one, e.g. myservice")
			}
			if module == "" {
				abs, err := filepath.Abs(dir)
				if err != nil {
					return err
				}
				module = filepath.Base(abs)
			}
			if err := newApplication(dir, starterData{Module: module, Name: path.Base(module), Version: urdrVersion()}); err != nil {
				return err
			}
			_, err := fmt.Fprintf(c.stdout, `Wrote %s. Then, in it:

  mise install    # Go and buf, as mise.toml pins them
  go get tool     # urdr and the code generators
  buf generate
  go mod tidy
  go test ./...
  USERS=alice:dev-token go run ./cmd/server

README.md says more.
`, dir)
			return err
		},
	}
}

// newApplication writes the starter into dir, which must not exist or be
// empty, and urdr's protos into its third_party/proto.
func newApplication(dir string, data starterData) error {
	if entries, err := os.ReadDir(dir); err == nil && len(entries) > 0 {
		return fmt.Errorf("%s is not empty", dir)
	} else if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, root := range []string{"starter/project", "starter/app"} {
		if err := writeStarter(dir, root, data); err != nil {
			return err
		}
	}
	return writeProtos(filepath.Join(dir, "third_party", "proto"))
}

// writeStarter writes the templates under root (a directory of starter)
// into dir, each without its .tmpl suffix.
func writeStarter(dir, root string, data starterData) error {
	return fs.WalkDir(starter, root, func(name string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		text, err := starter.ReadFile(name)
		if err != nil {
			return err
		}
		tmpl, err := template.New(name).Option("missingkey=error").Parse(string(text))
		if err != nil {
			return err
		}
		var out bytes.Buffer
		if err := tmpl.Execute(&out, data); err != nil {
			return err
		}
		rel := strings.TrimSuffix(strings.TrimPrefix(name, root+"/"), ".tmpl")
		file := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			return err
		}
		return os.WriteFile(file, out.Bytes(), 0o644)
	})
}

// urdrVersion is the version of urdr this command was built from, as a
// module of the build, or empty when it was built from a checkout of
// urdr.
func urdrVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	for _, m := range append([]*debug.Module{&info.Main}, info.Deps...) {
		// A build in a checkout has a version ending in +dirty, or none.
		if m.Path == urdrModule && m.Replace == nil && strings.HasPrefix(m.Version, "v") && !strings.Contains(m.Version, "+") {
			return m.Version
		}
	}
	return ""
}
