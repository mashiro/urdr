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
RUN accepts that ID or the saved run directory. LOAD_CART overrides cart.json.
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

func readCart(path string) (*spec.Cart, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cart spec.Cart
	if err = json.Unmarshal(b, &cart); err != nil {
		return nil, err
	}
	return &cart, cart.Validate()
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
	cart, err := readCart(filepath.Join(root, "cart.json"))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return (run{root: root, cart: cart}).inspect(ctx)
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
	var cart *spec.Cart
	if !manage {
		switch scenario {
		case "cart":
			path := os.Getenv("LOAD_CART")
			if path == "" {
				path = source + "cart.json"
			}
			var err error
			cart, err = readCart(path)
			if err != nil {
				return err
			}
		case "fdb":
		default:
			return fmt.Errorf("unknown scenario %q, choose cart or fdb", scenario)
		}
	}
	if action == "build" || launch {
		if err := buildPayload(ctx, cart == nil); err != nil {
			return err
		}
	}
	if action == "build" {
		return checkBundles(cart)
	}
	if action == "regions" && poolsFile == "" {
		return selectRegion(ctx, call, action, cart, id, nil)
	}
	return withPools(ctx, call, action, poolsFile, cart, id)
}

func checkBundles(cart *spec.Cart) error {
	dir, err := os.MkdirTemp(output, "bundle-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	r := run{root: dir, cart: cart}
	if cart != nil {
		r.pool.Types = cart.Types()
	}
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

func withPools(ctx context.Context, call api, action, poolsFile string, cart *spec.Cart, id string) error {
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
		return selectRegion(ctx, call, action, cart, id, pools)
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

func selectRegion(ctx context.Context, call api, action string, cart *spec.Cart, id string, pools []pool) error {
	var machines []string
	if cart != nil {
		machines = cart.Types()
	}
	rows, err := survey(ctx, call, pools, machines, time.Now())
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
	return launchTrial(ctx, call, cart, id, rows)
}

func launchTrial(ctx context.Context, call api, cart *spec.Cart, id string, plans []candidate) error {
	r := run{cart: cart, id: "urdr-" + id, pool: plans[0].pool, pause: 5 * time.Second, aws: call}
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
	if cart != nil {
		if err = r.save("cart.json", cart); err != nil {
			return err
		}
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
