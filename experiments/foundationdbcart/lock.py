import fcntl
import os
import subprocess
import sys

with open(os.environ["LOAD_LOCK"], "a") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    sys.exit(subprocess.call(sys.argv[1:]))
