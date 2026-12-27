package main

import (
	"io/fs"
	"os"
	"os/exec"
	pathpkg "path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// examplesStarter is what examples/starter is written with.
var examplesStarter = starterData{Module: "github.com/mashiro/urdr/examples/starter", Name: "starter"}

// readTree returns the files under dir, by their slash path, leaving out
// the files and directories whose path matches one of the patterns in skip
// (path.Match).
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
		if slices.ContainsFunc(skip, func(pattern string) bool {
			ok, err := pathpkg.Match(pattern, rel)
			if err != nil {
				t.Fatal(err)
			}
			return ok
		}) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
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
		for path := range readTree(t, want, "gen", ".env.local") {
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
	got, have := readTree(t, dir), readTree(t, want, "gen", ".env.local")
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
	code, stdout, stderr := urdr(t, "new", dir)
	if code != 0 {
		t.Fatalf("exit %d: %s%s", code, stdout, stderr)
	}
	var steps []string
	for line := range strings.Lines(stdout) {
		if strings.HasPrefix(line, "  ") {
			command, _, _ := strings.Cut(line, "#")
			steps = append(steps, strings.TrimSpace(command))
		}
	}
	want := []string{
		"mise install", "go get tool", "buf generate", "go mod tidy",
		"go test ./...", "golangci-lint run", "go run ./cmd/server",
	}
	if !slices.Equal(steps, want) {
		t.Errorf("urdr new steps = %q, want %q", steps, want)
	}
	if code, help, stderr := urdr(t, "new", "--help"); code != 0 || strings.Contains(help, "authentication") {
		t.Errorf("urdr new --help: exit %d: %s%s", code, help, stderr)
	}
	files := readTree(t, dir)
	for _, path := range []string{
		"go.mod", "mise.toml", "buf.yaml", ".gitignore", ".golangci.yml", "buf.gen.yaml", "README.md", ".env",
		"AGENTS.md", "CLAUDE.md",
		"proto/tasks/v1/tasks.proto", "tasks/tasks.go", "tasks/tasks_test.go", "cmd/server/main.go", "cmd/server/telemetry.go",
		"third_party/proto/urdr/v1/options.proto", "third_party/proto/buf/validate/validate.proto",
	} {
		if _, ok := files[path]; !ok {
			t.Errorf("%s not written", path)
		}
	}
	if !strings.Contains(files[".env"], "\nADDR=127.0.0.1:8080\n") {
		t.Error("starter must listen on loopback by default")
	}
	if ignore := strings.Fields(files[".gitignore"]); slices.Contains(ignore, ".env") || slices.Contains(ignore, "/.env") || !slices.Contains(ignore, ".env.local") {
		t.Errorf("git must keep .env and ignore .env.local: %q", ignore)
	}
	if _, ok := files["tasks/auth.go"]; ok {
		t.Error("starter includes an authentication implementation")
	}
	// The module is named after the directory without --module.
	if !strings.HasPrefix(files["go.mod"], "module todo\n") || !strings.Contains(files["tasks/tasks.go"], `"todo/gen/tasks/v1"`) {
		t.Errorf("go.mod = %q, want module todo", files["go.mod"])
	}
	// AGENTS.md is for the application, and CLAUDE.md has Claude Code read
	// it.
	if !strings.Contains(files["AGENTS.md"], "working on todo,") {
		t.Errorf("AGENTS.md does not name the application:\n%s", files["AGENTS.md"])
	}
	if files["CLAUDE.md"] != "@AGENTS.md\n" {
		t.Errorf("CLAUDE.md = %q, want @AGENTS.md", files["CLAUDE.md"])
	}
	checkAgentsMD(t, files)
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

// checkAgentsMD checks that what the AGENTS.md urdr new writes names is
// there: each line of its sh block is in README.md; each backticked path
// or file name is a file or directory urdr new wrote, except urdr's docs/
// and the gen/ buf generate writes; each backticked name of the
// starter's code (tasks.X, or a lower-case name but the proto's oneof and
// the exhaustive linter) is in tasks/tasks.go or tasks/tasks_test.go;
// and each name of one of urdr's packages (urdr.X, urdrtest.X,
// sqlitetest.X) is a function or type that package declares. Other names
// (methods, error codes, proto fields) are not checked.
func checkAgentsMD(t *testing.T, files map[string]string) {
	t.Helper()
	agents := files["AGENTS.md"]
	fence := regexp.MustCompile("(?s)```sh\n(.*?)```")
	block := fence.FindStringSubmatch(agents)
	if block == nil {
		t.Fatal("AGENTS.md has no sh block")
	}
	for line := range strings.Lines(block[1]) {
		if !strings.Contains(files["README.md"], line) {
			t.Errorf("README.md lacks the line %q of AGENTS.md's sh block", line)
		}
	}

	code := files["tasks/tasks.go"] + files["tasks/tasks_test.go"]
	packages := map[string]string{"urdr": "../..", "urdrtest": "../../urdrtest", "postgrestest": "../../store/postgres/postgrestest"}
	name := regexp.MustCompile(`^(?:([a-z]+)\.)?([A-Za-z][A-Za-z0-9]*)$`)
	fileName := regexp.MustCompile(`\.(proto|go|md|ya?ml)$`)
	text := fence.ReplaceAllString(agents, "")
	for _, m := range regexp.MustCompile("`([^`]+)`").FindAllStringSubmatch(text, -1) {
		token, _, _ := strings.Cut(m[1], "(") // urdrtest.Settle(t, app) names urdrtest.Settle
		switch n := name.FindStringSubmatch(token); {
		case !strings.Contains(token, " ") && (strings.Contains(token, "/") || fileName.MatchString(token)):
			if strings.HasPrefix(token, "docs/") || token == "gen/" {
				continue
			}
			if !written(files, token) {
				t.Errorf("AGENTS.md names %s, which urdr new does not write", token)
			}
		case n == nil:
		case n[1] == "tasks" || n[1] == "" && n[2][0] >= 'a' && n[2] != "oneof" && n[2] != "exhaustive":
			if !regexp.MustCompile(`\b` + n[2] + `\b`).MatchString(code) {
				t.Errorf("AGENTS.md names %s, which tasks/tasks.go and tasks/tasks_test.go lack", token)
			}
		case packages[n[1]] != "":
			if !declares(t, packages[n[1]], n[2]) {
				t.Errorf("AGENTS.md names %s, which %s does not declare", token, n[1])
			}
		}
	}
}

// written reports whether path is a file in files or a directory holding
// one, or, without a slash, the name of a file in files.
func written(files map[string]string, path string) bool {
	dir := strings.TrimSuffix(path, "/") + "/"
	for f := range files {
		if f == path || strings.HasPrefix(f, dir) || !strings.Contains(path, "/") && filepath.Base(f) == path {
			return true
		}
	}
	return false
}

// declares reports whether the package in dir declares a function or a
// type named name.
func declares(t *testing.T, dir, name string) bool {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	decl := regexp.MustCompile(`(?m)^(?:func|type) ` + name + `\b`)
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if decl.Match(data) {
			return true
		}
	}
	return false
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

// The server that urdr new writes is run as a process, since main loads the
// files and telemetry reads the environment.
func TestStarterSettings(t *testing.T) {
	t.Parallel()
	server := filepath.Join(t.TempDir(), "server")
	if out, err := exec.Command("go", "build", "-o", server, "../../examples/starter/cmd/server").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	run := func(t *testing.T, dotenv string, env ...string) string {
		cmd := exec.CommandContext(t.Context(), server)
		cmd.Dir, cmd.Env = t.TempDir(), env
		if err := os.WriteFile(filepath.Join(cmd.Dir, ".env"), []byte(dotenv), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("the server started: %s", out)
		}
		return string(out)
	}
	t.Run("a malformed file does not show its text", func(t *testing.T) {
		for _, bad := range []string{"secret", "A='secret", "A='x' secret", "A B=secret"} {
			if out := run(t, bad+"\n"); strings.Contains(out, "secret") {
				t.Errorf("%q: %s", bad, out)
			}
		}
		if out := run(t, "A='secret\n"); !strings.Contains(out, ".env") || !strings.Contains(out, "KEY=value") {
			t.Errorf("the error does not say what to fix: %s", out)
		}
	})
	t.Run("OTEL_SDK_DISABLED", func(t *testing.T) {
		// Setting up an unknown exporter fails, and storage only opens after that.
		dotenv := "DATABASE_URL=postgres://127.0.0.1:1/none\nOTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:1\nOTEL_TRACES_EXPORTER=unknown\n"
		if out := run(t, dotenv); !strings.Contains(out, "exporter") {
			t.Fatalf("telemetry did not start: %s", out)
		}
		if out := run(t, dotenv, "OTEL_SDK_DISABLED=true"); strings.Contains(out, "exporter") {
			t.Errorf("telemetry started: %s", out)
		}
	})
}
