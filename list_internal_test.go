package urdr

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"
)

func ordered[V SortValue](t *testing.T, values ...V) {
	t.Helper()
	keys := make([]string, len(values))
	for i, value := range values {
		keys[i] = sortable(value)
	}
	if !slices.IsSorted(keys) || len(slices.Compact(slices.Clone(keys))) != len(keys) {
		t.Errorf("%v sort as %q", values, keys)
	}
}

func TestSortValuesKeepTheirOrder(t *testing.T) {
	ordered[int64](t, math.MinInt64, -256, -1, 0, 1, 255, 256, math.MaxInt64)
	ordered[int32](t, math.MinInt32, -1, 0, 1, math.MaxInt32)
	ordered[uint64](t, 0, 1, 1<<40, math.MaxUint64)
	ordered(t, false, true)
	ordered(t, "", "B", "a", "a1", "b", "é")
	now := time.Now()
	ordered(t, nil, timestamppb.New(time.Unix(-5, 0)), timestamppb.New(time.Unix(-5, 1)), timestamppb.New(now), timestamppb.New(now.Add(1)), timestamppb.New(now.Add(time.Second)))
	if got := truncate(strings.Repeat("a", 511) + "é"); got != strings.Repeat("a", 511) {
		t.Errorf("a cut character: %q", got[500:])
	}
}
