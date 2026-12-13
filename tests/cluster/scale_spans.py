"""Summarize sampled RPC timings after the final export interval."""
import collections
import datetime
import json
import sys

from scale import percentile
from run import run


def timestamp(value):
    return datetime.datetime.fromtimestamp(value, datetime.UTC).isoformat()


def timings(url, window):
    query = """query($from:Time,$to:Time,$after:String) {
      traces(from:$from,to:$to,after:$after,limit:1000,search:"service_name:scale218") {
        endCursor hasNextPage items { rootSpan { name } durationMs }
      }
    }"""
    start = window["start"]
    samples = collections.defaultdict(list)
    cursor = []
    while True:
        result = run("otelop", "query", "--url", url, query,
                     "-f", "from="+timestamp(start), "-f", "to="+timestamp(start+window["seconds"]),
                     *cursor)
        page = json.loads(result)["data"]["traces"]
        for item in page["items"]:
            name = item["rootSpan"]["name"].split("/")[-1]
            samples[name].append(item["durationMs"])
        if not page["hasNextPage"]:
            break
        cursor = ["-f", "after="+page["endCursor"]]
    if "CommitDecision" not in samples:
        raise ValueError("missing standalone demo spans")
    return {k: [len(v), percentile(v, 95)] for k, v in samples.items()}


if __name__ == "__main__":
    for line in sys.stdin:
        window = json.loads(line)
        print(json.dumps({"start": window["start"], "rpc": timings(sys.argv[1], window)}), flush=True)
