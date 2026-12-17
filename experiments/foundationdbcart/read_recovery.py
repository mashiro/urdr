"""Run the private process recovery check under the shared lock."""
from read_native import edit, main, script, transport

if __name__ == "__main__":
    tests = ("exit_gateway_test.go", "exit_test.go", "recovery_fdb_test.go")
    main(tuple(transport / name for name in tests),
         edit(script, "^TestNativeReads$", "^(TestExitBoundary|TestReadRecovery)$"))
