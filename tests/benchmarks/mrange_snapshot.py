import json
from pathlib import Path
import subprocess
import sys
import time

role, port, cpus, operation = sys.argv[1:]
proc = Path('/proc')
def cli(*args):
    return subprocess.check_output(['redis-cli', '-p', port, '--raw', *args], universal_newlines=True)
def fields(path, prefix):
    return [line.split()[1:] for line in path.read_text().splitlines() if line.startswith(prefix)]
subprocess.run(['sysctl', '-qw', 'kernel.sched_schedstats=1'], check=True)
keys, vals = fields(proc/'net/snmp', 'Tcp:')
tcp = dict(zip(keys, map(int, vals)))
out = dict(time=time.time(), tcp={k:tcp[k] for k in ['RetransSegs','OutSegs','InSegs']}, cores={})
for c in cpus.split(','):
    name = 'cpu'+c+' '
    sched = fields(proc/'schedstat', name)[0]
    times = fields(proc/'stat', name)[0]
    out['cores'][c] = dict(wait_ns=int(sched[-2]), runtime_ns=int(sched[-3]), steal_ticks=int(times[7]))
if role == 'server':
    info = cli('INFO','modules')
    out['index'] = {k: int(v) for k,v in (line.split(':',1) for line in info.splitlines() if line.startswith('timeseries_probe_'))}
    assert 'timeseries_probe_scans' in out['index'], info
    stats = cli('INFO','commandstats')
    line = next((s.split(':',1)[1] for s in stats.splitlines() if s.lower().startswith('cmdstat_'+operation+':')), '')
    out['command'] = dict(x.split('=') for x in line.split(',') if x)
    pid = next(s.split(':')[1] for s in cli('INFO','server').splitlines() if s.startswith('process_id:'))
    out['redis_main_wait_ns'] = int((proc/pid/'schedstat').read_text().split()[1])
print(json.dumps(out))
