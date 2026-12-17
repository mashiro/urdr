"""Check single-URL recovery under the same offline guard as READ_NATIVE."""
from read_native import edit, main, script, transport

if __name__ == "__main__":
    files = ("exit_gateway", "exit", "recovery_fdb", "endpoint", "endpoint_proxy", "endpoint_fdb")
    main(tuple(transport / f"{name}_test.go" for name in files),
         edit(script, "^TestNativeReads$", "^(TestPassiveSwitch|TestExitBoundary|TestReadEndpoint)$"))
