"""Matched 32 VU checks with the original binding and projection."""

import sys
import time
from contextlib import redirect_stdout

import local_commit as experiment
import run as r


def main(control, stage=experiment.stage):
    experiment.space()
    try:
        # Keep private network addresses out of the saved App logs.
        with redirect_stdout(None):
            r.setup(3)
        experiment.postgres()
        experiment.role("storage")
        time.sleep(3)
        experiment.role("subscriber")
        time.sleep(2)
        r.metrics = experiment.get
        print(r.sql("show fsync;show synchronous_commit"))
        stage(0, 160, 32, 10)
        stage(1, 160, 32, 30)
        if control:
            return
        stage(2, 160, 128, 30)
        stage(3, 160, 256, 30)
        stage(4, 160, 32, 30)
        print("pause 30")
        time.sleep(30)
        stage(5, 160, 32, 30)
    finally:
        r.cleanup()


if __name__ == "__main__":
    main(sys.argv[1] == "fresh")
