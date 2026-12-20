package urdr_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	task "github.com/mashiro/urdr/examples/starter/gen/tasks/v1"
	"github.com/mashiro/urdr/examples/starter/tasks"
	"github.com/mashiro/urdr/urdrtest"
)

// A stream type the cluster does not serve panics with both the type and
// the types served.
func TestStreamTypeMismatchNamesTypes(t *testing.T) {
	app := urdr.ConnectClient(urdrtest.NewCluster("cart", "order"))
	defer func() {
		msg := fmt.Sprint(recover())
		if !strings.Contains(msg, `"task"`) || !strings.Contains(msg, `["cart" "order"]`) {
			t.Fatalf("panic = %q, want the type and the served types", msg)
		}
	}()
	urdr.NewStream[tasks.Task, *task.TaskEvent](app, "task")
}
