import run as r

try:
    r.setup(3)
    r.services()
    r.load("32", "10s", "await")
finally:
    r.cleanup()
