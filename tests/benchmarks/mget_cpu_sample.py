"""Measure scheduled CPU time on the two Redis benchmark cores, in units of one core."""
from pathlib import Path
import sys
import time

cores = {'cpu' + cpu for cpu in sys.argv[1].split(',')}
assert len(cores) == 2

def runtime_ns():
    rows = [row.split() for row in Path('/proc/schedstat').read_text().splitlines()]
    values = [int(row[-3]) for row in rows if row and row[0] in cores]
    assert len(values) == 2
    return sum(values)

start = time.monotonic_ns()
before = runtime_ns()
time.sleep(5)
used = runtime_ns() - before
print(100 * used / (time.monotonic_ns() - start))
