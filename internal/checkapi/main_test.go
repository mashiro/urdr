package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"testing"
)

type packages map[string]*types.Package

func (p packages) Import(path string) (*types.Package, error) {
	return p[path], nil
}

func TestApplicationBoundary(t *testing.T) {
	t.Parallel()
	imports := packages{}
	build := func(path, source string) *types.Package {
		t.Helper()
		files := token.NewFileSet()
		file, err := parser.ParseFile(files, "api.go", source, 0)
		if err != nil {
			t.Fatal(err)
		}
		cfg := types.Config{Importer: imports}
		pkg, err := cfg.Check(path, files, []*ast.File{file}, nil)
		if err != nil {
			t.Fatal(err)
		}
		imports[pkg.Name()] = pkg
		return pkg
	}
	build(urdrModule+"/store", "package store; type Record struct{}")
	build(urdrModule+"/feature/internal/state", `package state
		import "store"
		type Wrapper struct { Value store.Record }
		type Runner func(store.Record)
		func (Runner) run() store.Record
		type Helper struct{}
		func (*Helper) Load() store.Record
	`)
	path := urdrModule + "/feature"
	if !applicationPackage(path) {
		t.Fatal("new application packages must be checked")
	}
	for _, decl := range []string{
		`import "store"; type owner = store.Record; func Lookup() *owner`,
		`import "state"; func Get() state.Wrapper`,
		`import "state"; type helper = state.Helper; type Public struct{ helper }`,
		`import "state"; type helper = state.Helper; func Get() struct{ helper }`,
		`import "state"; type wrapper = state.Wrapper; type Public struct{ *wrapper }`,
		`import "state"; type hidden struct{ state.Wrapper }; type Public struct{ hidden; Wrapper int }`,
	} {
		if checkAPITypes(build(path, "package feature; "+decl)) {
			t.Errorf("missed a public store type in %s", decl)
		}
	}
	if !checkAPITypes(build(path, `package feature
		import "state"
		type runner = state.Runner
		type wrapper = state.Wrapper
		type Public struct { runner; data state.Wrapper; wrapper; Value int }
		type helper = state.Helper
		type Shadow struct{ helper }
		func (Shadow) Load() int
		type Recursive struct{ *recursive }
		type recursive struct{ *Recursive }
	`)) {
		t.Fatal("private implementation details are allowed")
	}
}
