"""Collect samples independently of the test step and publish completed batches."""
import datetime
from pathlib import Path
import os
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
PYTHON = str(Path(sys.executable).resolve(strict=True))
# This action runs only on hosted macOS Intel, whose Node installation is here.
# Never accept an executable from command-line input or resolve it through PATH.
NODE = '/usr/local/bin/node'
REPORT_FILENAME = 'runner-health.log'
SAMPLER = HERE / 'macos-resources.py'


def upload_report(directory, baseline):
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    name = f'runner-health-{os.environ["GITHUB_RUN_ATTEMPT"]}-{stamp}'
    try:
        subprocess.run([NODE, HERE / 'publish.mjs', name, REPORT_FILENAME],
                       cwd=directory, check=True, timeout=45)
    except (OSError, subprocess.SubprocessError) as error:
        if baseline:
            raise
        print(f'Checkpoint upload failed: {error}', flush=True)
        # Keep pending samples and retry after the next sample.
        return False
    (directory / REPORT_FILENAME).unlink()
    return True


def monitor(directory, baseline):
    report = directory / REPORT_FILENAME
    next_upload = time.monotonic() if baseline else time.monotonic() + 300
    prior_warning = False
    previous_sample = None
    while True:
        started = time.monotonic()
        wall_time = time.time()
        result = subprocess.run([PYTHON, '-u', SAMPLER, '--once'], capture_output=True, text=True)
        with report.open('a') as output:
            if previous_sample is not None:
                print(f'sample_gap_seconds={wall_time - previous_sample:.3f}', file=output)
            output.write(result.stdout)
            if result.returncode:
                print(f'sampler_exit={result.returncode}', file=output)
        previous_sample = wall_time
        warning = '::warning::' in result.stdout
        if time.monotonic() >= next_upload or (warning and not prior_warning):
            uploaded = upload_report(directory, baseline)
            next_upload = time.monotonic() + (300 if uploaded else 0)
            if baseline and uploaded:
                return
        prior_warning = warning
        time.sleep(max(0, 60 - (time.monotonic() - started)))


if __name__ == '__main__':
    monitor(Path(sys.argv[1]), '--baseline' in sys.argv[2:])
