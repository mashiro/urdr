package publish_test

import (
	"go/importer"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// A shared contract may use store internally. Applications must be able to
// name every input and result without importing it, even through a type alias.
func TestApplicationAPIHidesStoreTypes(t *testing.T) {
	t.Parallel()
	// Read the compiler's export data so inferred types are visible too.
	out, err := exec.CommandContext(t.Context(), "go", "list", "-export", "-deps",
		"-f", "{{.ImportPath}} {{.Export}}", "..", "../admin", "../celltest", "../cluster",
		"../httpjson", "../otel", "../proto", "../subscriber", "../urdrtest", "./...").Output()
	if err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			t.Fatalf("go list: %v\n%s", err, exit.Stderr)
		}
		t.Fatal(err)
	}
	archives := make(map[string]string)
	for line := range strings.Lines(string(out)) {
		path, file, _ := strings.Cut(strings.TrimSpace(line), " ")
		archives[path] = file
	}
	imp := importer.ForCompiler(token.NewFileSet(), "gc", func(path string) (io.ReadCloser, error) {
		return os.Open(archives[path])
	})
	for path := range archives {
		if path != urdrModule && !strings.HasPrefix(path, urdrModule+"/") {
			continue
		}
		if strings.Contains(path, "/internal/") || path == urdrModule+"/store" {
			continue
		}
		pkg, err := imp.Import(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range pkg.Scope().Names() {
			if token.IsExported(name) {
				checkAPIType(t, pkg.Scope().Lookup(name))
			}
		}
	}
}

func checkAPIType(t *testing.T, obj types.Object) {
	check := func(name string, typ types.Type) {
		types.TypeString(typ, func(pkg *types.Package) string {
			if pkg.Path() == urdrModule+"/store" {
				t.Errorf("%s.%s exposes a store type in %s", obj.Pkg().Path(), name, typ)
			}
			return pkg.Name()
		})
	}
	typ := obj.Type()
	if named, ok := typ.(*types.Named); ok && named.Obj() == obj {
		for method := range named.Methods() {
			if method.Exported() {
				check(obj.Name()+"."+method.Name(), method.Type())
			}
		}
		typ = named.Underlying()
	}
	switch s := typ.(type) {
	case *types.Struct:
		for field := range s.Fields() {
			if field.Exported() {
				check(obj.Name()+"."+field.Name(), field.Type())
			}
		}
	case *types.Interface:
		for method := range s.Methods() {
			if method.Exported() {
				check(obj.Name()+"."+method.Name(), method.Type())
			}
		}
	default:
		check(obj.Name(), types.Unalias(typ))
	}
}
