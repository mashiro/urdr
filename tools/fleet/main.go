package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

func (r run) checkTools() error {
	if _, err := exec.LookPath("session-manager-plugin"); err != nil {
		return err
	}
	if r.enabled() {
		_, err := exec.LookPath("duckdb")
		return err
	}
	return nil
}

const usage = `Usage: fleet COMMAND [options]

  create                   Create or reuse shared AWS resources
  delete                   Retire the shared resources after all trials
  build [--scenario NAME]  Build and check deployment bundles offline
  regions [--scenario NAME] Rank enabled regions without creating resources
  plan [--scenario NAME]   Read AWS capacity and price estimates
  launch [--scenario NAME] Build and run a paid Spot trial
  inspect RUN              Check saved results locally
  check-cleanup RUN        Read AWS and record remaining resources
  cleanup RUN              Terminate remaining hosts and remove the deadline

Run from the repository root. NAME is cart (default) or fdb.
Set LOAD_POOLS to the pool file for create, delete, plan and launch.
For launch set LOAD_RUN to a unique 32-digit lowercase hexadecimal ID.
RUN accepts that ID or the saved run directory. LOAD_CART overrides cart.json
and LOAD_FDB overrides fdb.json.
`

var runID = regexp.MustCompile("^[a-f0-9]{32}$")

func dataDir() (string, error) {
	base := os.Getenv("XDG_DATA_HOME")
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		base = filepath.Join(home, ".local", "share")
	}
	return filepath.Join(base, "urdr", "load-tests"), nil
}
func runDir(id string) (string, error) {
	base, err := dataDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "urdr-"+id), nil
}

// workload reads a scenario's topology file into the fields of a run
// that describe what it measures.
func workload(scenario, path string) (run, error) {
	var r run
	b, err := os.ReadFile(path)
	if err != nil {
		return r, err
	}
	switch scenario {
	case "cart":
		r.cart = new(spec.Cart)
		err = json.Unmarshal(b, r.cart)
		r.layout = *r.cart
	case "fdb":
		r.fdb = new(spec.FDB)
		err = json.Unmarshal(b, r.fdb)
		r.layout = *r.fdb
	default:
		return r, fmt.Errorf("unknown scenario %q, choose cart or fdb", scenario)
	}
	if err != nil {
		return r, err
	}
	r.pool.Types = r.layout.Types()
	return r, r.layout.Validate()
}

// scenario returns the scenario a run holds.
func (r run) scenario() string {
	if r.fdb != nil {
		return "fdb"
	}
	return "cart"
}

func savedRun(ctx context.Context, action, root string, call api) error {
	if id := strings.TrimPrefix(root, "urdr-"); runID.MatchString(id) {
		var err error
		root, err = runDir(id)
		if err != nil {
			return err
		}
	}
	if action != "inspect" {
		return resumeCleanup(ctx, root, call, action == "cleanup")
	}
	for _, scenario := range []string{"cart", "fdb"} {
		r, err := workload(scenario, filepath.Join(root, scenario+".json"))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		r.root = root
		return r.inspect(ctx)
	}
	return errors.New("the run directory holds no workload file")
}

func driver(ctx context.Context, args []string, call api) error {
	if len(args) == 0 {
		return errors.New("expected a command, run fleet help")
	}
	action := args[0]
	if action == "help" || action == "--help" || action == "-h" {
		fmt.Print(usage)
		return nil
	}
	flags := flag.NewFlagSet(action, flag.ContinueOnError)
	flags.Usage = func() { _, _ = fmt.Fprint(flags.Output(), usage) }
	scenario := "cart"
	switch action {
	case "regions", "plan", "launch", "build":
		flags.StringVar(&scenario, "scenario", "cart", "cart or fdb")
	case "create", "delete", "inspect", "check-cleanup", "cleanup":
	default:
		return fmt.Errorf("unknown command %q, run fleet help", action)
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if action == "inspect" || action == "check-cleanup" || action == "cleanup" {
		if flags.NArg() != 1 || flags.Arg(0) == "" {
			return fmt.Errorf("fleet %s requires a run ID or directory", action)
		}
		return savedRun(ctx, action, flags.Arg(0), call)
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	manage := action == "create" || action == "delete"
	launch := action == "launch"
	id := os.Getenv("LOAD_RUN")
	if launch && !runID.MatchString(id) {
		return errors.New("set LOAD_RUN to a unique 32-digit lowercase hex ID")
	}
	poolsFile := os.Getenv("LOAD_POOLS")
	if action != "build" && action != "regions" && poolsFile == "" {
		return errors.New("set LOAD_POOLS to a private pool file")
	}
	var r run
	if !manage {
		path := os.Getenv("LOAD_" + strings.ToUpper(scenario))
		if path == "" {
			path = source + scenario + ".json"
		}
		var err error
		if r, err = workload(scenario, path); err != nil {
			return err
		}
	}
	if action == "build" || launch {
		if err := buildPayload(ctx, r.fdb != nil); err != nil {
			return err
		}
	}
	if action == "build" {
		return r.checkBundles()
	}
	if action == "regions" && poolsFile == "" {
		return selectRegion(ctx, call, action, r, id, nil)
	}
	return withPools(ctx, call, action, poolsFile, r, id)
}

func (r run) checkBundles() error {
	dir, err := os.MkdirTemp(output, "bundle-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	r.root = dir
	paths, err := r.bundles()
	if err != nil {
		return err
	}
	for role, path := range paths {
		hash, size, e := digest(path)
		if e != nil {
			return e
		}
		fmt.Println(role, size, hash)
	}
	return nil
}

func withPools(ctx context.Context, call api, action, poolsFile string, r run, id string) error {
	manage := action == "create" || action == "delete"
	b, err := os.ReadFile(poolsFile)
	if err != nil {
		return err
	}
	var pools []pool
	if err = json.Unmarshal(b, &pools); err != nil {
		return err
	}
	seen := map[string]bool{}
	if len(pools) == 0 {
		return errors.New("no pools")
	}
	for _, p := range pools {
		if p.Region == "" || seen[p.Region] || len(p.Subnets) == 0 {
			return errors.New("incomplete or repeated region")
		}
		seen[p.Region] = true
		if manage || p.Vpc != "" || p.Image != "" {
			if !regexp.MustCompile("^vpc-[0-9a-f]+$").MatchString(p.Vpc) || !regexp.MustCompile("^ami-[0-9a-f]+$").MatchString(p.Image) || p.Template != "" || p.Version != "" || p.SchedulerRole != "" || p.AutomationRole != "" {
				return errors.New("managed pools require Vpc and Image without external templates or roles")
			}
		}
	}
	if !manage {
		return selectRegion(ctx, call, action, r, id, pools)
	}
	for _, p := range pools {
		if _, err = p.shared(ctx, call, action); err != nil {
			return fmt.Errorf("%s: %w", p.Region, err)
		}
		fmt.Println(p.Region, action, "urdr-load-"+p.Vpc)
	}
	return nil
}

func (p pool) resolve(ctx context.Context, call api) (pool, error) {
	if p.Vpc != "" {
		var err error
		p, err = p.shared(ctx, call, "plan")
		if err != nil {
			return p, err
		}
	}
	if p.Template == "" || !regexp.MustCompile("^[1-9][0-9]*$").MatchString(p.Version) || p.AutomationRole == "" || p.SchedulerRole == "" {
		return p, errors.New("incomplete pool")
	}
	return p, nil
}

func selectRegion(ctx context.Context, call api, action string, r run, id string, pools []pool) error {
	rows, err := survey(ctx, call, pools, r.layout, time.Now())
	if err != nil {
		return err
	}

	// All three commands use the same winner, even when setup is missing.
	result := struct {
		Selected      string
		SetupRequired string `json:",omitempty"`
		Regions       []candidate
	}{Regions: rows}
	winner := &rows[0]
	if winner.Excluded == "" {
		result.Selected = winner.Region
		if !winner.Configured {
			result.SetupRequired = "add the selected region to LOAD_POOLS and prepare its resources"
		} else {
			winner.pool, err = winner.resolve(ctx, call)
			if err != nil {
				result.SetupRequired = err.Error()
			}
		}
	}
	if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
		return err
	}
	if result.Selected == "" {
		return errors.New("no eligible region; check the regional exclusions")
	}
	if action == "regions" {
		return nil
	}
	if result.SetupRequired != "" {
		return fmt.Errorf("%s: %s", result.Selected, result.SetupRequired)
	}
	if action != "launch" {
		return nil
	}
	return launchTrial(ctx, call, r, id, rows)
}

func launchTrial(ctx context.Context, call api, r run, id string, plans []candidate) error {
	r.id, r.pool, r.pause, r.aws = "urdr-"+id, plans[0].pool, 5*time.Second, call
	if err := r.checkTools(); err != nil {
		return err
	}
	root, err := runDir(id)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(root), 0700); err != nil {
		return err
	}
	if err = os.Mkdir(root, 0700); err != nil {
		return err
	}
	fmt.Println("Run directory", root)
	r.root = root
	if err = r.save("plan.json", plans); err != nil {
		return err
	}
	if err = r.save(r.scenario()+".json", r.layout); err != nil {
		return err
	}
	paths, err := r.bundles()
	defer func() {
		for _, path := range paths {
			_ = os.Remove(path)
		}
	}()
	if err != nil {
		return err
	}
	r.start = time.Now()
	if err = r.save("stop", r.start.Add(r.limit()-5*time.Minute).Unix()); err != nil {
		return err
	}
	err = r.execute(ctx, func(ctx context.Context, nodes []instance) error {
		work, cancel := context.WithDeadline(ctx, r.start.Add(r.limit()-5*time.Minute))
		defer cancel()
		j := job{run: r, nodes: nodes, paths: paths, tx: r.tunnel}
		return j.execute(work)
	})
	if r.enabled() {
		err = errors.Join(err, r.inspect(ctx))
	}
	return err
}

func main() {
	syscall.Umask(0077)
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer cancel()
	if err := driver(ctx, os.Args[1:], cloud); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
