"""Verify hardware counters on this host and collect them on the Redis main thread."""
import csv
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

root = Path('/tmp')
perf = (root/'mrange-perf-path').read_text().strip()
events_file = root/'mget-pmu-events'
counts_file = root/'mget-pmu-counts'
pid_file = root/'mget-pmu-pid'

def parse_counts(events):
    counts = {}
    for row in csv.reader(counts_file.read_text().splitlines(), delimiter=';'):
        if len(row) < 5 or row[2] not in events:
            continue
        if not row[0].isdigit() or float(row[4]) < 90:
            continue
        counts[row[2]] = int(row[0])
    if set(counts) != set(events) or min(counts.values()) <= 0:
        raise ValueError(counts_file.read_text())
    return counts

def command(events):
    return [perf, 'stat', '--no-big-num', '-x', ';', '-o', str(counts_file), '-e', ','.join(events)]

mode, target = sys.argv[1:]
if mode == 'check':
    warm = 'a=bytearray(64*1024*1024); sum(a[::64])'
    for misses in ['LLC-load-misses', 'cache-misses']:
        events = ['cycles','instructions',misses]
        ret = subprocess.call(command(events) + ['--','taskset','-c',target,'python3','-c',warm])
        try:
            counts = parse_counts(events)
        except ValueError as error:
            print(str(error), flush=True)
            continue
        if ret == 0:
            events_file.write_text(','.join(events))
            print(json.dumps(counts), flush=True)
            break
    else:
        sys.exit('Hardware preflight failed; no MGET measurements started')
elif mode == 'start':
    proc = subprocess.Popen(command(events_file.read_text().split(',')) +
                            ['--no-inherit','-t',target], stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    pid_file.write_text(str(proc.pid))
    time.sleep(.2)
    if proc.poll() is not None:
        sys.exit('perf stat attach failed')
elif mode == 'stop':
    os.kill(int(pid_file.read_text()), signal.SIGINT)
    for _ in range(60):
        try:
            print(json.dumps(parse_counts(events_file.read_text().split(','))))
            break
        except ValueError:
            time.sleep(.05)
    else:
        sys.exit(counts_file.read_text())
