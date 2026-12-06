package main

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// examplesStarter is what examples/starter is written with.
var examplesStarter = starterData{Module: "github.com/mashiro/urdr/examples/starter", Name: "starter"}

// readTree returns the files under dir, by their slash path, leaving out
// the directories skip names.
func readTree(t *testing.T, dir string, skip ...string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			for _, s := range skip {
				if rel == s {
					return filepath.SkipDir
				}
			}
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[rel] = string(data)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

// examples/starter is the application urdr new writes, with the code buf
// generates from its proto. URDR_UPDATE_STARTER=1 (mise run gen) writes it
// again from the templates.
func TestExamplesStarterIsWhatUrdrNewWrites(t *testing.T) {
	want := filepath.Join("..", "..", "examples", "starter")
	if os.Getenv("URDR_UPDATE_STARTER") != "" {
		for path := range readTree(t, want, "gen") {
			if err := os.Remove(filepath.Join(want, filepath.FromSlash(path))); err != nil {
				t.Fatal(err)
			}
		}
		if err := writeStarter(want, "starter/app", examplesStarter); err != nil {
			t.Fatal(err)
		}
		return
	}
	dir := t.TempDir()
	if err := writeStarter(dir, "starter/app", examplesStarter); err != nil {
		t.Fatal(err)
	}
	got, have := readTree(t, dir), readTree(t, want, "gen")
	for path, data := range got {
		if have[path] != data {
			t.Errorf("examples/starter/%s is not what urdr new writes; run mise run gen", path)
		}
	}
	for path := range have {
		if _, ok := got[path]; !ok {
			t.Errorf("examples/starter/%s is not written by urdr new; run mise run gen", path)
		}
	}
}

func TestNewWritesAnApplication(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "todo")
	if code, stdout, stderr := urdr(t, "new", dir); code != 0 || !strings.Contains(stdout, "go get tool") {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	files := readTree(t, dir)
	for _, path := range []string{
		"go.mod", "mise.toml", "buf.yaml", ".gitignore", ".golangci.yml", "buf.gen.yaml", "README.md",
		"AGENTS.md", "CLAUDE.md",
		"proto/tasks/v1/tasks.proto", "tasks/tasks.go", "tasks/auth.go", "tasks/tasks_test.go", "cmd/server/main.go",
		"third_party/proto/urdr/v1/options.proto", "third_party/proto/buf/validate/validate.proto",
	} {
		if _, ok := files[path]; !ok {
			t.Errorf("%s not written", path)
		}
	}
	// The module is named after the directory without --module.
	if !strings.HasPrefix(files["go.mod"], "module todo\n") || !strings.Contains(files["tasks/tasks.go"], `"todo/gen/tasks/v1"`) {
		t.Errorf("go.mod = %q, want module todo", files["go.mod"])
	}
	// AGENTS.md is for the application, CLAUDE.md has Claude Code read it,
	// and the commands and files it names are the README's and the ones
	// written.
	if !strings.Contains(files["AGENTS.md"], "working on todo,") {
		t.Errorf("AGENTS.md does not name the application:\n%s", files["AGENTS.md"])
	}
	if files["CLAUDE.md"] != "@AGENTS.md\n" {
		t.Errorf("CLAUDE.md = %q, want @AGENTS.md", files["CLAUDE.md"])
	}
	for _, command := range []string{
		"buf generate    # gen/ from proto/\n", "go test ./...\n", "golangci-lint run\n",
		"USERS=alice:dev-token go run ./cmd/server\n", "go tool urdr proto third_party/proto",
	} {
		if !strings.Contains(files["AGENTS.md"], command) || !strings.Contains(files["README.md"], command) {
			t.Errorf("AGENTS.md and README.md do not both give the command %q", command)
		}
	}
	for _, path := range []string{"README.md", "proto/tasks/v1/tasks.proto", "tasks/tasks.go", "tasks/auth.go", "cmd/server/main.go"} {
		if _, ok := files[path]; !ok || !strings.Contains(files["AGENTS.md"], path) {
			t.Errorf("AGENTS.md does not name %s, or it is not written", path)
		}
	}
	// mise.toml pins the Go, buf and golangci-lint urdr is built with.
	repo, err := os.ReadFile(filepath.Join("..", "..", "mise.toml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range []string{"go", "buf", "golangci-lint"} {
		pin := regexp.MustCompile(`(?m)^` + tool + ` = ".*"$`)
		if got, want := pin.FindString(files["mise.toml"]), pin.FindString(string(repo)); got == "" || got != want {
			t.Errorf("mise.toml pins %q, want %q as urdr's", got, want)
		}
	}

	// A directory holding only .git is fine; one with files in it is refused.
	repo2 := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(filepath.Join(repo2, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := urdr(t, "new", repo2); code != 0 {
		t.Errorf("urdr new into a directory holding .git: exit %d, %s", code, stderr)
	}
	if code, _, stderr := urdr(t, "new", dir, "--module", "example.com/todo"); code == 0 || !strings.Contains(stderr, "not empty") {
		t.Errorf("urdr new into a directory with files: exit %d, %s", code, stderr)
	}
	if code, _, _ := urdr(t, "new"); code == 0 {
		t.Error("urdr new without a directory succeeded")
	}
}

// What urdr new writes builds, on this urdr, and passes its tests, go vet
// and, when golangci-lint is installed, its lint. It needs buf, and
// fetches the application's dependencies.
func TestANewApplicationBuildsAndPassesItsTests(t *testing.T) {
	if testing.Short() {
		t.Skip("builds an application")
	}
	if _, err := exec.LookPath("buf"); err != nil {
		t.Skip("buf is not installed")
	}
	t.Parallel()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "app")
	if code, stdout, stderr := urdr(t, "new", dir, "--module", "example.com/app"); code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	steps := [][]string{
		{"go", "mod", "edit", "-replace", urdrModule + "=" + root},
		{"go", "get", "tool"},
		{"buf", "generate"},
		{"go", "mod", "tidy"},
		{"go", "vet", "./..."},
		{"go", "test", "./..."},
	}
	if _, err := exec.LookPath("golangci-lint"); err == nil {
		// mise run check lints urdr beside this test, and golangci-lint
		// refuses a second run at once unless told to allow it.
		steps = append(steps, []string{"golangci-lint", "run", "--allow-parallel-runners", "./..."})
	}
	for _, args := range steps {
		cmd := exec.CommandContext(t.Context(), args[0], args[1:]...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", strings.Join(args, " "), err, out)
		}
	}
}
