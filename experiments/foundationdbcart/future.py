"""Compare the pinned binding and the same binding with commit timers."""

import json
import subprocess
import sys
import time
from xml.etree import ElementTree

import local_commit as experiment
import run as r


def capture():
    # Copy only numeric metrics. Read after load to avoid polling the cluster.
    for i in range(1, 4):
        raw = r.docker(
            "exec",
            r.net + "db" + str(i),
            "sh",
            "-ec",
            """grep -hE 'Type="(ProxyMetrics|TLogMetrics)"' /tmp/trace*.xml""",
        )
        for line in raw.splitlines():
            a = ElementTree.fromstring(line).attrib
            keys = (
                "TxnCommitIn",
                "TxnCommitVersionAssigned",
                "TxnCommitResolved",
                "TxnCommitOut",
                "TxnCommitErrors",
                "TxnConflicts",
                "TxnRejectedForQueuedTooLong",
                "CommitBatchIn",
                "CommitBatchOut",
                "CommitBatchesMemBytesCount",
                "BytesInput",
                "BytesDurable",
                "Version",
                "QueueCommittedVersion",
                "QueueDiskBytesUsed",
            )
            m = {k: int(a[k].split()[-1]) for k in keys if k in a}
            print(
                "server",
                json.dumps(
                    dict(
                        time=float(a["Time"]),
                        elapsed=float(a["Elapsed"]),
                        host=i,
                        role=a["Type"],
                        id=a["ID"],
                        **m,
                    )
                ),
            )


def run(binary, number):
    experiment.space()
    print("run", number, binary)
    flags = "-test.run=^TestLocalSweep$" if number else ""
    subprocess.run(
        [
            "docker",
            "run",
            "--pull=never",
            "--rm",
            "--network",
            r.net,
            "--cpus",
            "3",
            "-e",
            f"FUTURE_RUN={number}",
            "-e",
            "LOCAL_SWEEP=" + ("1" if number else ""),
            "-v",
            f"{r.local}/{binary}:/check:ro",
            r.image,
            "sh",
            "-ec",
            f"echo {r.cluster} >/tmp/fdb.cluster; exec /check -test.v {flags}",
        ],
        check=True,
    )


if __name__ == "__main__":
    try:
        r.setup(3)
        if sys.argv[1] == "test":
            run("probed", 0)
        elif sys.argv[1] == "fault":
            experiment.fault("probed")
        elif sys.argv[1] == "measure":
            for index, binary in enumerate(
                ("original", "probed", "probed", "original"), 1
            ):
                run(binary, index)
            time.sleep(7)
            capture()
        else:
            raise ValueError(sys.argv[1])
    finally:
        r.cleanup()
