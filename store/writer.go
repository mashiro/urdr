package store

// Writer identifies the current store transaction for Skip, ChangeTimer and
// ForgetSteps. Pass it only to the adapter that supplied it during the callback.
type Writer interface{ StoreWriter() }
