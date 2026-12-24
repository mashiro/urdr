// Command checkapi rejects store types reachable through application APIs.
package main

import (
	"go/importer"
	"go/token"
	"go/types"
	"io"
	"log"
	"os"
	"os/exec"
	"strings"
)

const urdrModule = "github.com/mashiro/urdr"

func main() {
	log.SetFlags(0)
	// Read current export data, including inferred types. Run as a linter
	// because the Go test cache cannot track a subprocess's dependencies.
	cmd := exec.Command("go", "list", "-export", "-deps", "-f", "{{.ImportPath}} {{.Export}}", "./...")
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		log.Fatal(err)
	}
	archives := make(map[string]string)
	var paths []string
	for line := range strings.Lines(string(out)) {
		path, file, _ := strings.Cut(strings.TrimSpace(line), " ")
		archives[path] = file
		if file != "" && applicationPackage(path) {
			paths = append(paths, path)
		}
	}
	imp := importer.ForCompiler(token.NewFileSet(), "gc", func(path string) (io.ReadCloser, error) {
		return os.Open(archives[path])
	})
	ok := true
	for _, path := range paths {
		pkg, err := imp.Import(path)
		if err != nil {
			log.Fatal(err)
		}
		if !checkAPITypes(pkg) {
			ok = false
		}
	}
	if !ok {
		os.Exit(1)
	}
}

func applicationPackage(path string) bool {
	if path == urdrModule {
		return true
	}
	local, ok := strings.CutPrefix(path, urdrModule+"/")
	if !ok || strings.Contains(path, "/internal/") {
		return false
	}
	top, _, _ := strings.Cut(local, "/")
	switch top {
	case "cmd", "examples", "receipts", "store", "tests", "tools":
		return false
	}
	return true
}

// Follow types reachable from exported declarations, including unnamed
// results, private aliases and promoted fields. Skip implementation state.
func checkAPITypes(pkg *types.Package) bool {
	ok := true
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
				log.Printf("%s.%s exposes %s", pkg.Path(), name, s)
				ok = false
				return
			}
			if owner == nil || owner != pkg && !strings.Contains(owner.Path(), "/internal/") {
				return
			}
			if owner == pkg && s.Obj().Exported() {
				name = s.Obj().Name()
			}
			for param := range s.TypeParams().TypeParams() {
				visit(name, param)
			}
			for method := range types.NewMethodSet(types.NewPointer(s)).Methods() {
				if method.Obj().Exported() {
					visit(name+"."+method.Obj().Name(), method.Obj().Type())
				}
			}
			visit(name, s.Underlying())
		case *types.Struct:
			for field := range s.Fields() {
				if field.Exported() {
					visit(name+"."+field.Name(), field.Type())
				} else if field.Embedded() {
					// A private embedded type only exposes promoted members.
					// The method set above already includes its methods.
					base := types.Unalias(field.Type())
					if ptr, ok := base.(*types.Pointer); ok {
						base = ptr.Elem()
					}
					if fields, ok := base.Underlying().(*types.Struct); ok {
						visit(name, fields)
					}
				}
			}
		case *types.Interface:
			for method := range s.Methods() {
				if method.Exported() {
					visit(name+"."+method.Name(), method.Type())
				}
			}
			if !s.IsMethodSet() {
				for embedded := range s.EmbeddedTypes() {
					visit(name, embedded)
				}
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
	return ok
}
