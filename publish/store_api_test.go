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
		checkAPITypes(t, pkg)
	}
}

// Follow types reachable from exported declarations, including unnamed
// results, private aliases and promoted fields. Skip implementation state.
func checkAPITypes(t *testing.T, pkg *types.Package) {
	seen := make(map[types.Type]bool)
	var visit func(string, types.Type)
	visit = func(name string, typ types.Type) {
		typ = types.Unalias(typ)
		if seen[typ] {
			return
		}
		seen[typ] = true
		switch s := typ.(type) {
		case *types.Named:
			for arg := range s.TypeArgs().Types() {
				visit(name, arg)
			}
			owner := s.Obj().Pkg()
			if owner != nil && owner.Path() == urdrModule+"/store" {
				t.Errorf("%s.%s exposes %s", pkg.Path(), name, s)
			}
			if owner != pkg {
				return
			}
			if s.Obj().Exported() {
				name = s.Obj().Name()
			}
			for param := range s.TypeParams().TypeParams() {
				visit(name, param)
			}
			for method := range s.Methods() {
				if method.Exported() {
					visit(name+"."+method.Name(), method.Type())
				}
			}
			visit(name, s.Underlying())
		case *types.Struct:
			for field := range s.Fields() {
				if field.Exported() || field.Embedded() {
					visit(name+"."+field.Name(), field.Type())
				}
			}
		case *types.Interface:
			for method := range s.Methods() {
				if method.Exported() {
					visit(name+"."+method.Name(), method.Type())
				}
			}
			for embedded := range s.EmbeddedTypes() {
				visit(name, embedded)
			}
		case *types.Signature:
			for param := range s.TypeParams().TypeParams() {
				visit(name, param)
			}
			visit(name, s.Params())
			visit(name, s.Results())
		case *types.Tuple:
			for v := range s.Variables() {
				visit(name, v.Type())
			}
		case *types.TypeParam:
			visit(name, s.Constraint())
		case *types.Union:
			for term := range s.Terms() {
				visit(name, term.Type())
			}
		case *types.Map:
			visit(name, s.Key())
			visit(name, s.Elem())
		case interface{ Elem() types.Type }:
			visit(name, s.Elem())
		}
	}
	for _, name := range pkg.Scope().Names() {
		if token.IsExported(name) {
			visit(name, pkg.Scope().Lookup(name).Type())
		}
	}
}
