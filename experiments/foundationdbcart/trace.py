"""Collect a separate sampled storage RPC run."""

import datetime
import json
import os
import time

import run as r

os.environ["TRACE"] = "1"
try:
    r.setup(1)
    r.services()
    start = datetime.datetime.now(datetime.UTC).isoformat()
    r.load("32,128", "20s")
    end = datetime.datetime.now(datetime.UTC).isoformat()
    time.sleep(7)
    query = """query($from:Time,$to:Time) {
      traces(from:$from,to:$to,limit:1000,search:"service_name:fdbcart-storage") {
        limit hasNextPage endCursor items { rootSpan { name } durationMs }
      }
    }"""
    page = json.loads(
        r.cmd("otelop", "query", query, "-f", "from=" + start, "-f", "to=" + end)
    )["data"]["traces"]
    print("spans", json.dumps(page))
    assert page["items"] and not page["hasNextPage"]
finally:
    r.cleanup()
