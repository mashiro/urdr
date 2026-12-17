"""Run the endpoint fixture on #49's offline test package."""
import os
from pathlib import Path
import tempfile

from read_rpc import here, prepare, test, transport


def with_endpoint(tmp):
    files = prepare(tmp)
    for name in ("endpoint_proxy_test.go", "endpoint_test.go", "exit_gateway_test.go",
                 "endpoint_memory_test.go"):
        (tmp / name).write_bytes((transport / name).read_bytes())
        files.append(name)
    return files


if __name__ == "__main__":
    os.environ.update(GOTOOLCHAIN="local", GOWORK="off", GOPROXY="off", GONOPROXY="none",
                      GOSUMDB="off", GOTELEMETRY="off", GOMAXPROCS="2",
                      BUF_DISABLE_VERSION_CHECK="1", GOFLAGS="-p=1 -mod=readonly")
    with tempfile.TemporaryDirectory(dir=here) as directory:
        test(Path(directory), with_endpoint)
