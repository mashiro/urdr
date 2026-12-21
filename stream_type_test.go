package urdr_test

import (
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/urdrtest"
)

func TestNewStreamRejectsInvalidNames(t *testing.T) {
	for _, name := range []string{"", "a\x00b", "\xff", strings.Repeat("a", 513)} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("accepted %q", name)
				}
			}()
			urdr.NewStream[tasks.Task, *task.TaskEvent](urdr.New(urdrtest.NewCluster()), name)
		}()
	}
}
