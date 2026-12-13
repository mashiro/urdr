"""Reject partial or failed generator reports, including log truncation."""

import re
import sys
from pathlib import Path

import yaml


def check(text, count):
    results = re.findall(
        r"URDR_RESULT generator=(\d+) checks: (\d+) passed, (\d+) failed", text
    )
    if len(results) != count or {int(i) for i, _, _ in results} != set(range(count)):
        raise ValueError("Missing or duplicate generator summary")
    if any(int(passed) < 1 or int(failed) for _, passed, failed in results):
        raise ValueError("Unsuccessful checks")
    return sum(int(passed) for _, passed, _ in results)


if __name__ == "__main__":
    count = yaml.safe_load(Path("load.yaml").read_text())["k6"]["count"]
    print(
        check(Path(sys.argv[1]).read_text(), count),
        "checks passed across",
        count,
        "generators",
    )
