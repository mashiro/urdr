//go:build fdb

package foundationdb

/*
#cgo LDFLAGS: -lfdb_c
#define FDB_API_VERSION 740
#include <foundationdb/fdb_c.h>
#include <stdlib.h>
#include <string.h>

// Match the transaction defaults set by Open on the Go database handle.
static fdb_error_t configure_probe(FDBTransaction *tx) {
    int64_t timeout = 5000, retries = 20;
    fdb_error_t err = fdb_transaction_set_option(tx, FDB_TR_OPTION_TIMEOUT, (const uint8_t*)&timeout, sizeof timeout);
    if (!err) err = fdb_transaction_set_option(tx, FDB_TR_OPTION_RETRY_LIMIT, (const uint8_t*)&retries, sizeof retries);
    return err;
}

static fdb_error_t check_key(FDBTransaction *tx, const uint8_t *key, int size, int *nonempty) {
    FDBFuture *f = fdb_transaction_get(tx, key, size, 0);
    fdb_error_t err = fdb_future_block_until_ready(f);
    fdb_bool_t present;
    const uint8_t *value;
    int length;
    if (!err) err = fdb_future_get_value(f, &present, &value, &length);
    if (!err) *nonempty = present && length > 0;
    fdb_future_destroy(f);
    return err;
}

// FDB's string vector need not start on a pointer boundary.
static const char *address_at(const void *bytes, int index) {
    const char *address;
    memcpy(&address, (const unsigned char*)bytes + index * sizeof address, sizeof address);
    return address;
}
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// probe owns a read-only placement transaction on the same cluster file.
type probe struct{ tx *C.FDBTransaction }

func waitProbe(f *C.FDBFuture) C.fdb_error_t {
	defer C.fdb_future_destroy(f)
	if e := C.fdb_future_block_until_ready(f); e != 0 {
		return e
	}
	return C.fdb_future_get_error(f)
}

// inspectPlacement shares the FDB network already started by Open.
func inspectPlacement(path string, read func(probe) (any, error)) (any, error) {
	name := C.CString(path)
	defer C.free(unsafe.Pointer(name))
	var db *C.FDBDatabase
	if e := C.fdb_create_database(name, &db); e != 0 {
		return nil, fdb.Error{Code: int(e)}
	}
	defer C.fdb_database_destroy(db)
	var p probe
	if e := C.fdb_database_create_transaction(db, &p.tx); e != 0 {
		return nil, fdb.Error{Code: int(e)}
	}
	defer C.fdb_transaction_destroy(p.tx)
	if e := C.configure_probe(p.tx); e != 0 {
		return nil, fdb.Error{Code: int(e)}
	}
	for {
		if e := C.fdb_transaction_set_option(p.tx, C.FDB_TR_OPTION_INCLUDE_PORT_IN_ADDRESS, nil, 0); e != 0 {
			return nil, fdb.Error{Code: int(e)}
		}
		result, err := read(p)
		if err == nil {
			e := waitProbe(C.fdb_transaction_commit(p.tx))
			if e == 0 {
				return result, nil
			}
			err = fdb.Error{Code: int(e)}
		}
		var cause fdb.Error
		if !errors.As(err, &cause) {
			return nil, err
		}
		if e := waitProbe(C.fdb_transaction_on_error(p.tx, C.fdb_error_t(cause.Code))); e != 0 {
			return nil, fdb.Error{Code: int(e)}
		}
	}
}

func (p probe) addresses(key fdb.Key) ([]string, error) {
	data := (*C.uint8_t)(unsafe.Pointer(unsafe.SliceData(key)))
	size := C.int(len(key))
	var present C.int
	if e := C.check_key(p.tx, data, size, &present); e != 0 {
		return nil, fdb.Error{Code: int(e)}
	}
	if present == 0 {
		return nil, fmt.Errorf("missing key")
	}
	f := C.fdb_transaction_get_addresses_for_key(p.tx, data, size)
	defer C.fdb_future_destroy(f)
	if e := C.fdb_future_block_until_ready(f); e != 0 {
		return nil, fdb.Error{Code: int(e)}
	}
	var array **C.char
	var n C.int
	if e := C.fdb_future_get_string_array(f, &array, &n); e != 0 {
		return nil, fdb.Error{Code: int(e)}
	}
	addresses := make([]string, int(n))
	for i := range addresses {
		addresses[i] = C.GoString(C.address_at(unsafe.Pointer(array), C.int(i)))
	}
	return addresses, nil
}
