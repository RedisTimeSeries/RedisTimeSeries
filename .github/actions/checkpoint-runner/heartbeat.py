"""Independent S3 heartbeat, bounded to the diagnostic job's six-hour window."""
import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from liveness import collect

INTERVAL = 60
LIFETIME = 6 * 3600 + 300


def publish(aws, directory):
    run = os.environ['GITHUB_RUN_ID']
    attempt = os.environ['GITHUB_RUN_ATTEMPT']
    if not run.isdigit() or not attempt.isdigit():
        raise ValueError('Invalid run identity')
    stamp = datetime.datetime.now(datetime.timezone.utc)
    record = {'utc': stamp.isoformat(), 'monotonic': time.monotonic(),
              'run_id': run, 'attempt': attempt, 'liveness': collect()}
    key = ('redistimeseries/diagnostics/MOD-20156/' + run + '/' + attempt + '/' +
           stamp.strftime('%Y%m%dT%H%M%S%fZ') + '.json')
    with tempfile.TemporaryDirectory(dir=directory) as temp:
        body = Path(temp) / 'heartbeat.json'
        body.write_text(json.dumps(record))
        subprocess.run([aws, 's3api', 'put-object', '--bucket', 'redismodules',
                        '--key', key, '--body', str(body), '--content-type', 'application/json',
                        '--cli-connect-timeout', '5', '--cli-read-timeout', '10'],
                       check=True, timeout=20, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL)
    return key


def run(aws, directory, baseline=False):
    deadline = time.monotonic() + LIFETIME
    while time.monotonic() < deadline:
        started = time.monotonic()
        try:
            publish(aws, directory)
            marker = 'heartbeat_success'
        except (OSError, subprocess.SubprocessError) as error:
            marker = 'heartbeat_failed=' + type(error).__name__
            if baseline:
                raise RuntimeError(marker) from None
        with (directory / 'heartbeat-status.log').open('a') as output:
            print(datetime.datetime.now(datetime.timezone.utc).isoformat(), marker,
                  file=output, flush=True)
        if baseline:
            return
        time.sleep(max(0, INTERVAL - (time.monotonic() - started)))


if __name__ == '__main__':
    run(sys.argv[1], Path(sys.argv[2]), '--baseline' in sys.argv[3:])
