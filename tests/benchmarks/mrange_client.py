"""Profile just the measured client and Redis on the disposable loopback host."""
import gzip
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time

args = sys.argv[1:]
port = args[args.index('-p') + 1]
info = subprocess.check_output(['redis-cli', '-p', port, '--raw', 'INFO', 'server'], text=True)
server = next(line.split(':')[1] for line in info.splitlines() if line.startswith('process_id:'))
uid, gid = int(os.environ['SUDO_UID']), int(os.environ['SUDO_GID'])
report = Path(tempfile.mkdtemp(prefix='mrange-profile-'))
perf = Path('/tmp/mrange-perf-path').read_text().strip()
p = subprocess.Popen(args, user=uid, group=gid)
waits = {}
try:
    with (report/'perf.log').open('w') as log, gzip.open(report/'sockets.txt.gz', 'wt') as sockets:
        recorder = subprocess.Popen([perf, 'record', '-e', 'cpu-clock', '-F', '99', '--call-graph', 'fp',
                                     '-p', f'{server},{p.pid}', '-o', str(report/'perf.data')],
                                    stdout=log, stderr=log)
        try:
            sample_at = 0
            while p.poll() is None:
                for path in Path(f'/proc/{p.pid}/task').glob('*/schedstat'):
                    try:
                        waits[path.parent.name] = int(path.read_text().split()[1])
                    except (FileNotFoundError, ProcessLookupError, IndexError):
                        pass
                now = time.monotonic()
                if now >= sample_at:
                    sample_at = now + 0.5
                    rows = subprocess.check_output(['ss', '-HOnitp', 'state', 'established',
                           f'( sport = :{port} or dport = :{port} )'], text=True)
                    lines = rows.splitlines()
                    endpoints = {l.split()[2] for l in lines if f'pid={p.pid},' in l}
                    sockets.write(f'@ {now:.6f}\n')
                    for line in lines:
                        fields = line.split()
                        if len(fields) >= 4 and (fields[2] in endpoints or fields[3] in endpoints):
                            sockets.write(line+'\n')
                time.sleep(0.05)
        finally:
            if recorder.poll() is None:
                recorder.send_signal(signal.SIGINT)
            recorder.wait(timeout=20)
    for name, options in [('symbols', ['--no-children', '-g', 'none']),
                          ('stacks', ['--children', '-g', 'graph,1,caller'])]:
        with (report/(name+'.txt')).open('w') as f:
            subprocess.run([perf,'report','--stdio','-i',str(report/'perf.data'),'--percent-limit','0.3',
                            '--sort','comm,dso,symbol',*options], stdout=f, check=True)
    archive = shutil.make_archive(str(report), 'gztar', root_dir=report)
    os.chmod(archive, 0o644)
    Path('/tmp/mrange-profile-path').write_text(archive)
    Path('/tmp/mrange-client-wait.json').write_text(json.dumps(waits))
finally:
    if p.poll() is None:
        p.terminate()
        p.wait()
sys.exit(p.returncode)
