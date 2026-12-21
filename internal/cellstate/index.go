package cellstate

import (
	"net/url"
	"strings"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// DeliveryChange describes the effect of a state transaction on one
// subscriber's lane. Retried events remain suppressed until acknowledged.
type DeliveryChange struct {
	Failed         *bool
	Skips, Retried int
}

// DeliveryChanges compares the original and final states, even when a
// transaction updates the same key more than once.
func DeliveryChanges(current, next map[string]*v.StateEntry) (map[string]DeliveryChange, error) {
	var changes map[string]DeliveryChange
	for key, e := range next {
		kind, rest, _ := strings.Cut(key, "/")
		if kind != "failing" && kind != "skipped" {
			continue
		}
		encoded, pos, _ := strings.Cut(rest, "/")
		name, err := url.PathUnescape(encoded)
		if err != nil || name == "" || Component(name) != encoded {
			continue
		}
		if kind == "failing" && key != Failing(name) || kind == "skipped" && pos == "" {
			continue
		}
		if changes == nil {
			changes = make(map[string]DeliveryChange)
		}
		delta := changes[name]
		if kind == "failing" {
			failed := e != nil
			delta.Failed = &failed
		} else {
			if err := delta.countSkip(current[key], -1); err != nil {
				return nil, err
			}
			if err := delta.countSkip(e, 1); err != nil {
				return nil, err
			}
		}
		changes[name] = delta
	}
	return changes, nil
}

func (d *DeliveryChange) countSkip(e *v.StateEntry, delta int) error {
	if e.GetVersion() == 0 {
		return nil
	}
	var sk SkipRecord
	if err := Decode(e, &sk); err != nil {
		return err
	}
	d.Skips += delta
	if sk.Retried {
		d.Retried += delta
	}
	return nil
}
