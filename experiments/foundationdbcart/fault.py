"""Exercise replay across process and coordinator loss with an independent ledger."""

import itertools
import json
import threading
import time
import urllib.error
import urllib.request

import run as r


def post(op, **data):
    request = urllib.request.Request(
        r.app + "/urdrtest.load.v1.LoadService/" + op,
        json.dumps(data).encode(),
        {"Content-Type": "application/json", "Connect-Protocol-Version": "1"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def fault():
    r.setup(3)
    r.services()
    cart = post("CreateCart", commandId="fault")["cartId"]
    ledger = []
    errors = []
    stop = threading.Event()

    def write():
        while not stop.is_set():
            request = {
                "commandId": str(len(ledger)),
                "cartId": cart,
                "sku": "unit",
                "quantity": 1,
            }
            try:
                result = post("AddItem", **request)
                ledger.append((time.monotonic(), request, result))
                time.sleep(0.02)
            except (OSError, ValueError) as exc:
                errors.append(str(exc))
                time.sleep(0.1)

    writer = threading.Thread(target=write)
    writer.start()
    try:
        time.sleep(8)
        print(r.cli("status details"), flush=True)
        assert ledger
        killed = time.monotonic()
        r.docker("kill", r.net + "db3")
        offline = time.monotonic()
        before = len(ledger)
        while time.monotonic() - offline < 60 and len(ledger) < before + 60:
            time.sleep(0.1)
        print(r.cli("status details"), flush=True)
        offline_count = len(ledger) - before
        print(
            "offline successes",
            offline_count,
            "first after kill seconds",
            ledger[before][0] - killed if offline_count else None,
            "max gap",
            max(b[0] - a[0] for a, b in itertools.pairwise(ledger)),
            flush=True,
        )
    finally:
        restored = time.monotonic()
        r.docker("start", r.net + "db3")
        time.sleep(5)
        stop.set()
        writer.join()
    for _ in range(60):
        status = r.cli("status")
        if "healthy" in status.lower() and "1 machines" in status:
            break
        time.sleep(1)
    print("restored status after seconds", time.monotonic() - restored, status)
    print("acknowledged", len(ledger), "transport errors", errors)
    token = ledger[-1][2]["token"]
    assert int(post("GetSkuTotals", sku="unit", after=token)["items"]) == len(ledger)
    r.docker("kill", r.net + "app", r.net + "storage")
    # Simulate losing all delivery acknowledgements while retaining SQL.
    print(r.cli("writemode on; clear progress"))
    r.docker("start", r.net + "storage", r.net + "app")
    r.app = r.endpoint("app")
    r.storage = r.endpoint("storage")
    time.sleep(2)
    assert post("CreateCart", commandId="fault")["cartId"] == cart
    assert int(post("GetSkuTotals", sku="unit", after=token)["items"]) == len(ledger)
    for _, req, res in ledger:
        assert post("AddItem", **req) == res
    try:
        post("AddItem", **(ledger[0][1] | {"quantity": 2}))
        raise AssertionError("changed command accepted")
    except urllib.error.HTTPError as exc:
        assert exc.code == 400 and json.load(exc)["code"] == "invalid_argument"
    assert post("GetTotals", cartId=cart)["items"] == len(ledger)
    assert post("GetCart", cartId=cart)["lines"] == {"unit": len(ledger)}
    received = r.sql(
        "select received from progress; select count(*) from receipts; select items from totals"
    )
    print("progress/receipts/units", received, "after restart", r.metrics())
    assert list(map(int, received.splitlines())) == [
        len(ledger) + 1,
        len(ledger) + 1,
        len(ledger),
    ]
    assert offline_count > 0 and r.metrics()["acks"] > 0
    print("all outcomes matched, no losses or duplicate effects")


if __name__ == "__main__":
    try:
        fault()
    finally:
        r.cleanup()
