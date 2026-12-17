"""Compare ordinary Docker stops on two disposable singleton databases."""
import json
import time

import local_commit as trial
import read_run
import run as r


def tree(name):
    return r.docker("exec", name, "sh", "-ec", """
ps -eo pid,ppid,comm,args | grep -E '^[ ]*[0-9]+ +[0-9]+ +(docker-init|fdbserver) '
for pid in 1 $(pgrep -x fdbserver | grep -vx 1 || true); do
    grep -E '^(Name|Pid|PPid|SigBlk|SigIgn|SigCgt):' /proc/$pid/status
done
""")


def record_stop(name, *, timeout=None):
    start = time.monotonic()
    flags = [] if timeout is None else ["--timeout", str(timeout)]
    print(r.docker("stop", *flags, name))
    print("seconds", time.monotonic()-start)
    state = json.loads(r.docker("inspect", "--format", "{{json .State}}", name))
    print("state", json.dumps(state))
    if state["Status"] != "exited" or state["Running"]:
        raise RuntimeError("container still running")


def events(ident):
    end = str(int(time.time())+1)
    print(r.docker("events", "--filter", "container="+ident, "--since", "60s",
                   "--filter", "event=kill", "--filter", "event=die",
                   "--filter", "event=stop", "--until", end, "--format",
                   '{{.TimeNano}} {{.Action}} signal={{index .Actor.Attributes "signal"}} exit={{index .Actor.Attributes "exitCode"}}'))


def cleanup():
    if r.names:
        r.docker("stop", *r.names)
        r.docker("rm", *r.names)
    if r.volumes:
        r.docker("volume", "rm", *r.volumes)
    r.docker("network", "rm", r.net)


def compare(init):
    trial.space()
    name = r.net+"db1"
    print("init", init, name)
    try:
        r.setup(1, init=init)
        read_run.guard()
        print(tree(name))
        print(r.docker("exec", name, "sh", "-ec",
                       "grep MemAvailable /proc/meminfo; cat /proc/pressure/memory"))
        ident = r.docker("inspect", "--format", "{{.Id}}", name)
        record_stop(name)
        events(ident)
    finally:
        cleanup()
        trial.space()


if __name__ == "__main__":
    import sys
    if not __debug__ or sys.argv[1:] not in (["direct"], ["init"]):
        raise SystemExit("python3 -B stop_probe.py direct|init")
    compare(sys.argv[1] == "init")
