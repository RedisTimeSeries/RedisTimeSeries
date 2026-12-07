"""Stream bounded samples while an independent thread publishes checkpoints."""
import datetime
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import threading
import time

HERE = Path(__file__).resolve().parent
PYTHON = str(Path(sys.executable).resolve(strict=True))
NODE = '/usr/local/bin/node'
REPORT_FILENAME = 'runner-health.log'
SAMPLER = HERE / 'macos-resources.py'
INTERVAL = 60
SAMPLE_TIMEOUT = 45
SNAPSHOT_BYTES = 256 * 1024


def event(directory, message):
    # Only controlled markers, never exception text, credentials or command arguments.
    with (directory / 'monitor-status.log').open('a') as output:
        print(datetime.datetime.now(datetime.timezone.utc).isoformat(),
              f'monotonic={time.monotonic():.3f}', message, file=output, flush=True)


def tail(path):
    try:
        with path.open('rb') as source:
            source.seek(max(0, os.fstat(source.fileno()).st_size - SNAPSHOT_BYTES))
            return source.read(SNAPSHOT_BYTES)
    except FileNotFoundError:
        return b''


def upload_report(directory, baseline=False):
    event(directory, 'upload_begin')
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    name = f'runner-health-{os.environ["GITHUB_RUN_ATTEMPT"]}-{stamp}'
    # Immutable snapshot: never delete or truncate a file the sampler is writing.
    with tempfile.TemporaryDirectory(dir=directory) as staging:
        report = Path(staging) / REPORT_FILENAME
        report.write_bytes(tail(directory / REPORT_FILENAME) + b'\nMONITOR_STATUS\n' +
                           tail(directory / 'monitor-status.log'))
        try:
            subprocess.run([NODE, HERE / 'publish.mjs', name, REPORT_FILENAME],
                           cwd=staging, check=True, timeout=45,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except (OSError, subprocess.SubprocessError) as error:
            event(directory, 'upload_failed=' + type(error).__name__)
            if baseline:
                raise
            return False
    event(directory, 'upload_success')
    return True


def sample(directory):
    event(directory, 'sample_begin')
    # Stream each flushed probe immediately; partial output survives a hung sampler.
    with (directory / REPORT_FILENAME).open('a') as output:
        try:
            result = subprocess.run([PYTHON, '-u', SAMPLER], stdout=output,
                                    stderr=subprocess.DEVNULL, timeout=SAMPLE_TIMEOUT)
            event(directory, f'sample_exit={result.returncode}')
        except (OSError, subprocess.SubprocessError) as error:
            event(directory, 'sample_failed=' + type(error).__name__)


def publish_loop(directory, stop):
    while not stop.wait(INTERVAL):
        try:
            upload_report(directory)
        except OSError as error:
            event(directory, 'publisher_failed=' + type(error).__name__)


def monitor(directory, baseline):
    if baseline:
        sample(directory)
        upload_report(directory, True)
        return
    stop = threading.Event()
    publisher = threading.Thread(target=publish_loop, args=(directory, stop), daemon=True)
    publisher.start()
    previous_sample = None
    try:
        while True:
            started = time.monotonic()
            if previous_sample is not None:
                event(directory, f'sample_gap_seconds={started - previous_sample:.3f}')
            previous_sample = started
            event(directory, f'publisher_alive={int(publisher.is_alive())}')
            sample(directory)
            time.sleep(max(0, INTERVAL - (time.monotonic() - started)))
    finally:
        stop.set()
        publisher.join(timeout=50)


if __name__ == '__main__':
    monitor(Path(sys.argv[1]), '--baseline' in sys.argv[2:])
