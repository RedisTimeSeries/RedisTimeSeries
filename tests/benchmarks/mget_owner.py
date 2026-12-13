"""Attribute perf CPU samples to the binary executing inside MGET, outside its index scan."""
import bisect
import collections
import json
import struct
import subprocess
import sys

pid, perf = sys.argv[1:]
with open('/proc/'+pid+'/cwd/mget-windows.bin','rb') as f:
    windows = list(struct.iter_unpack('=4Q', f.read()))
starts = [w[0] for w in windows]
buckets = collections.Counter()
for line in subprocess.check_output([perf, 'script', '--ns', '-i', '/tmp/comparison.data',
                                     '-F', 'time,period,dso'], text=True).splitlines():
    stamp, weight, dso = line.strip().split(None, 2)
    sec, frac = stamp.rstrip(':').split('.')
    t = int(sec)*10**9 + int(frac.ljust(9,'0'))
    i = bisect.bisect_right(starts,t)-1
    if i < 0 or t > windows[i][3]:
        phase = 'outside'
    elif windows[i][1] <= t <= windows[i][2]:
        phase = 'index'
    else:
        phase = 'remaining'
    owner = 'timeseries' if 'redistimeseries-' in dso else 'redis' if 'redis-server' in dso else 'other'
    buckets[phase+'_'+owner] += int(weight)
print(json.dumps(dict(windows=len(windows), cpu_ns=buckets)))
