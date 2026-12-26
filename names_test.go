package urdr_test

import (
	"context"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/urdrtest"
)

func TestStoredNamesAreNotShared(t *testing.T) {
	t.Parallel()
	effect := func(name, stored string) urdr.ActionOption { return urdr.WithStoredEffect(name, stored) }
	stored := urdr.WithStoredName
	type handler struct {
		name string
		opts []urdr.ActionOption
	}
	with := func(name string, opts ...urdr.ActionOption) handler { return handler{name, opts} }
	for name, c := range map[string]struct {
		handlers []handler
		want     string // Empty if they are fine.
	}{
		"swapped with a free name":       {[]handler{with("new", stored("old")), with("other")}, ""},
		"the old name is used again":     {[]handler{with("new", stored("old")), with("old")}, "both use"},
		"the old name was used before":   {[]handler{with("old"), with("new", stored("old"))}, "both use"},
		"two with one stored name":       {[]handler{with("a", stored("old")), with("b", stored("old"))}, "both use"},
		"the names are swapped":          {[]handler{with("a", stored("b")), with("b", stored("a"))}, "both use"},
		"the same name twice":            {[]handler{with("a"), with("a")}, "duplicate processing ID a"},
		"stored under its own name":      {[]handler{with("a", stored("a"))}, "WithStoredName"},
		"a handler with two old names":   {[]handler{with("a", stored("old"), stored("older"))}, "two stored names"},
		"stored under no name":           {[]handler{with("a", stored(""))}, "WithStoredName"},
		"effects":                        {[]handler{with("a", effect("x", "old-x"), effect("y", "old-y"))}, ""},
		"effects of two handlers":        {[]handler{with("a", effect("x", "old")), with("b", effect("y", "old"))}, ""},
		"two effects with one name":      {[]handler{with("a", effect("x", "old"), effect("y", "old"))}, "same stored name"},
		"an effect with two names":       {[]handler{with("a", effect("x", "old"), effect("x", "older"))}, "two stored names"},
		"the names of effects swapped":   {[]handler{with("a", effect("x", "y"), effect("y", "x"))}, "another effect"},
		"an effect stored under itself":  {[]handler{with("a", effect("x", "x"))}, "WithStoredEffect"},
		"an effect stored under no name": {[]handler{with("a", effect("x", ""))}, "WithStoredEffect"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			app, stream := taskApp(urdrtest.NewCluster())
			action := urdr.NewAction(app, "action")
			defer func() {
				p, _ := recover().(string)
				if (p == "") != (c.want == "") || !strings.Contains(p, c.want) {
					t.Errorf("registration panicked with %q, want %q", p, c.want)
				}
			}()
			for _, h := range c.handlers {
				urdr.On(action, stream, (*task.TaskEvent).GetCreated, h.name, func(context.Context, urdr.ActionContext, *task.Created) error { return nil }, h.opts...)
			}
		})
	}
}

// TestAStoredEffectNameIsNotUsedAgain calls the name that a renamed effect had.
func TestAStoredEffectNameIsNotUsedAgain(t *testing.T) {
	t.Parallel()
	for name, use := range map[string]func(context.Context, urdr.ActionContext) error{
		"key":      func(_ context.Context, a urdr.ActionContext) error { a.Effect("old"); return nil },
		"item key": func(_ context.Context, a urdr.ActionContext) error { a.ItemEffect("old", "x"); return nil },
		"step": func(ctx context.Context, a urdr.ActionContext) error {
			return urdr.Step(ctx, a, "old", func(context.Context) error { return nil })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			app, stream := taskApp(urdrtest.NewCluster())
			action := urdr.NewAction(app, "action")
			urdr.On(action, stream, (*task.TaskEvent).GetCreated, "handler", func(ctx context.Context, a urdr.ActionContext, _ *task.Created) error {
				return use(ctx, a)
			}, urdr.WithStoredEffect("new", "old"))
			defer func() {
				if p, _ := recover().(string); !strings.Contains(p, `the stored name of "new"`) {
					t.Errorf("panicked with %q", p)
				}
			}()
			urdrtest.React(t, action, stream, urdr.Envelope[*task.TaskEvent]{ID: "1", Version: 1, Position: "p", Event: task.TaskEvent_builder{Created: &task.Created{}}.Build()})
		})
	}
}

// TestReactNamesARenamedStepAsTheCode checks that a test of a handler has only the
// names in its code.
func TestReactNamesARenamedStepAsTheCode(t *testing.T) {
	t.Parallel()
	app, stream := taskApp(urdrtest.NewCluster())
	action := urdr.NewAction(app, "action")
	urdr.On(action, stream, (*task.TaskEvent).GetCreated, "handler", func(ctx context.Context, a urdr.ActionContext, _ *task.Created) error {
		return urdr.Step(ctx, a, "new", func(context.Context) error { return nil })
	}, urdr.WithStoredEffect("new", "old"))
	event := urdr.Envelope[*task.TaskEvent]{ID: "1", Version: 1, Position: "p", Event: task.TaskEvent_builder{Created: &task.Created{}}.Build()}
	if r := urdrtest.React(t, action, stream, event); r.Err != nil || len(r.Steps) != 1 || r.Steps[0] != "new" {
		t.Errorf("the steps = %v, %v", r.Steps, r.Err)
	}
	if r := urdrtest.React(t, action, stream, event, urdrtest.Recorded("new")); r.Err != nil || len(r.Steps) != 0 {
		t.Errorf("the steps after a recorded one = %v, %v", r.Steps, r.Err)
	}
}
