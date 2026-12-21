package urdr

import (
	"errors"

	"github.com/mashiro/urdr/store"
)

func retried(err error) error {
	if errors.Is(err, store.ErrNotSkipped) {
		return nil
	}
	return err
}
