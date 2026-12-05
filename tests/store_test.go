package urdr_test

import "os"

// storeKind is the store the tests run on (URDR_TEST_STORE): sqlite,
// sqlstore-postgres or mysql, or empty for the PostgreSQL adapter.
func storeKind() string { return os.Getenv("URDR_TEST_STORE") }

// onSQLite reports whether the tests run on the SQLite adapter.
func onSQLite() bool { return storeKind() == "sqlite" }

// onDefault reports whether the tests run on the default adapter
// (store/sqlstore), on PostgreSQL or MySQL.
func onDefault() bool { return storeKind() == "sqlstore-postgres" || storeKind() == "mysql" }

// onMySQL reports whether the tests run on MySQL.
func onMySQL() bool { return storeKind() == "mysql" }

// microTimes reports whether urdr's tables hold times as Unix
// microseconds, as SQLite's and the default adapter's do.
func microTimes() bool { return onSQLite() || onDefault() }

// keyColumn is the column of urdr_commands and urdr_schedule that holds
// the command's key.
func keyColumn() string {
	if onDefault() {
		return "command_key"
	}
	return "key"
}
