"""Exercise both gateways and exactly one subscriber on Docker."""

import json
import subprocess
import sys
import time
import urllib.request

import run as r

binary = "cart"
if len(sys.argv) > 1:
    from spot import revisions, verify_calls

    binary = revisions[sys.argv[1]]

try:
    r.setup(3)
    r.start(
        "pg",
        1,
        "512m",
        "-e",
        "POSTGRES_PASSWORD=demo",
        "postgres:19.0",
        volume="/var/lib/postgresql",
    )
    for i in range(2):
        for role in ("storage", "api"):
            r.start(
                role + str(i),
                1,
                "384m",
                "-v",
                f"{r.local}/{binary}:/cart:ro",
                "-p",
                "127.0.0.1::8080",
                "-e",
                f"GATEWAY=http://storage{i}:8080",
                "-e",
                "OTEL_SDK_DISABLED=true",
                r.image,
                "sh",
                "-ec",
                f"echo {r.cluster} >/tmp/fdb.cluster; exec /cart {role}",
            )
    time.sleep(3)
    r.start(
        "consumer",
        1,
        "384m",
        "-v",
        f"{r.local}/{binary}:/cart:ro",
        "-e",
        "DATABASE_URL=postgres://postgres:demo@pg/postgres?sslmode=disable",
        "-e",
        "GATEWAY=http://storage0:8080",
        r.image,
        "/cart",
        "subscriber",
    )
    for i in range(2):
        subprocess.run(
            [
                "k6",
                "run",
                "-q",
                "-e",
                "BASE_URL=" + r.endpoint("api" + str(i)),
                "-e",
                "VUS=4",
                "-e",
                "DURATION=3s",
                "-e",
                "COMMAND_IDS=1",
                "../../tests/load/cart.js",
            ],
            check=True,
        )
    time.sleep(2)
    counts = []
    for i in range(2):
        r.storage = r.endpoint("storage" + str(i))
        counts.append(r.metrics()["events"])
        if binary != "cart":

            def calls(url):
                with urllib.request.urlopen(url + "/bench", timeout=3) as response:
                    return {op: v["Calls"] for op, v in json.load(response).items()}

            api = calls(r.endpoint("api" + str(i)))
            rpc = calls(r.storage)
            print(binary, api, rpc)
            verify_calls(sys.argv[1], rpc, api["AddItem"])
    print(counts)
    assert min(counts) > 0 and sum(counts) == int(
        r.sql("select count(*) from receipts")
    )
finally:
    r.cleanup()
