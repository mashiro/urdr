"""Drain app exporters before closing and downloading the otelop database."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def drain(runner):
    command = """cd "$HOME/urdr-results" && touch stop &&
        timeout 45 bash -c 'until test -f done; do test ! -f failed || exit 1; sleep 1; done'"""
    if runner.run(command, stream_logs=False, timeout=55) != 0:
        raise RuntimeError("Remote process did not shut down cleanly")


def download(runner, dest):
    dest.mkdir()
    runner.rsync(
        source="urdr-results/",
        target=str(dest) + "/",
        up=False,
        stream_logs=False,
        timeout=180,
    )
    if dest.name.startswith("k6-") and not (dest / "start.txt").is_file():
        raise RuntimeError(f"Missing k6 start time in {dest}")


def collect(handles):
    root = Path(os.environ["LOAD_RESULTS"])
    nodes = {
        role: handle.get_command_runners(force_cached=True)
        for role, handle in handles.items()
    }
    errors = []
    unsafe = set()
    with ThreadPoolExecutor(max_workers=32) as pool:
        for role in ("app", "db", "otelop"):
            jobs = [pool.submit(drain, r) for r in nodes.get(role, [])]
            for i, job in enumerate(jobs):
                if job.exception():
                    errors.append(f"{role}-{i}: {job.exception()}")
                    if role == "otelop":
                        unsafe.add((role, i))
        jobs = {
            pool.submit(download, r, root / f"{role}-{i}"): f"{role}-{i}"
            for role, runners in nodes.items()
            if role in ("k6", "otelop")
            for i, r in enumerate(runners)
            if (role, i) not in unsafe
        }
        for job, name in jobs.items():
            if job.exception():
                errors.append(f"{name}: {job.exception()}")
    if "otelop" in nodes:
        db = root / "otelop-0" / "otelop.duckdb"
        if (
            not db.is_file()
            or not db.stat().st_size
            or db.with_suffix(".duckdb.wal").exists()
        ):
            errors.append("Missing or uncheckpointed otelop database")
    if errors:
        raise RuntimeError("Incomplete capture: " + ", ".join(errors))
