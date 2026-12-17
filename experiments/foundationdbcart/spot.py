"""Read saved trial results offline."""
nodes = 11
revisions = {"base": "cf21140", "tuned": "f7bcf80"}


def schedule():
    arms = [("base", 4, 2), ("tuned", 4, 2), ("tuned", 4, 1), ("tuned", 3, 2)]
    return [(*arm, (128, 256, 32, 256, 128)) for arm in arms]


def verify_calls(version, calls, adds):
    commits = calls["CommitDecision"]
    expected = 2 * adds + (commits if version == "base" else 0)
    if not (
        adds > 0
        and commits >= adds
        and calls["LookupDecision"] >= commits
        and abs(calls["ReadHistory"] - expected) <= adds * 0.05
    ):
        raise ValueError((version, calls, adds))




def settled(data, roles):
    moving = data.get("moving_data", {})
    return (
        data.get("state", {}).get("healthy")
        and moving.get("in_flight_bytes") == moving.get("in_queue_bytes") == 0
        and any(
            r["role"] == "storage" and r.get("stored_bytes", 0) > 1_000_000
            for r in roles
        )
    )


def summary(gateways, row):
    n, adds, units, mismatch, received = map(int, row.split("|"))
    if not (
        n == received == sum(g["events"] for g in gateways)
        and adds == units
        and not mismatch
    ):
        raise ValueError((gateways, row))
    return adds
