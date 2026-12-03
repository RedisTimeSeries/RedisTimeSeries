"""Sample the benchmark threads' cumulative runnable wait until the client exits."""
import json
from pathlib import Path
import subprocess
import sys
import time

p = subprocess.Popen(sys.argv[1:])
totals = {}
while p.poll() is None:
    for path in Path('/proc/{}/task'.format(p.pid)).glob('*/schedstat'):
        try:
            totals[path.parent.name] = int(path.read_text().split()[1])
        except (FileNotFoundError, ProcessLookupError, IndexError):
            pass
    time.sleep(0.05)
Path('/tmp/mrange-client-wait.json').write_text(json.dumps(totals))
sys.exit(p.returncode)
