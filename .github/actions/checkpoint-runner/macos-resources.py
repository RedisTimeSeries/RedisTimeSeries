#!/usr/bin/env python3
"""Bounded host-health snapshots retained by the checkpoint action."""
import datetime
import json
from liveness import collect
import os
import re
import shutil
from pathlib import Path
import subprocess
import time

SYSCTL = '/usr/sbin/sysctl'


def report_test_progress(workspace):
    try:
        with (workspace / 'test_output.log').open('rb') as log:
            progress = os.fstat(log.fileno())
            log.seek(max(0, progress.st_size - 65536))
            # Include only a test identifier, never arbitrary test output.
            tail = re.sub(rb'\x1b\[[0-9;]*m', b'', log.read())
            tests = re.findall(rb'\b(test_\w+:test_\w+)\b', tail)
            if tests:
                print('last_test_in_output=' + tests[-1].decode('ascii'), flush=True)
    except FileNotFoundError:
        pass  # The build or test setup may still be running.
    else:
        quiet = max(0, int(time.time() - progress.st_mtime))
        print(f'test_output_bytes={progress.st_size} test_output_quiet_seconds={quiet}', flush=True)
        if quiet >= 300:
            print('::warning::No new test output for at least 5 minutes', flush=True)


def process_summary(output):
    rows = []
    for line in output.splitlines():
        fields = line.split(None, 4)
        if len(fields) == 5:
            rows.append(fields[:4] + [os.path.basename(fields[4])])
    rows.sort(key=lambda fields: float(fields[2]), reverse=True)
    return 'PID PPID CPU_PERCENT RSS_KB EXECUTABLE\n' + '\n'.join(' '.join(row) for row in rows[:10])


def snapshot():
    print('RUNNER_DIAGNOSTICS', datetime.datetime.now(datetime.timezone.utc).isoformat(), flush=True)
    workspace = Path(os.environ.get('GITHUB_WORKSPACE', '.'))
    print("probe_begin=workspace_disk", flush=True)
    disk = shutil.disk_usage(workspace)
    print(f'workspace_disk_free_mib={disk.free // (1024 ** 2)}', flush=True)
    if disk.free / disk.total < 0.05:
        print('::warning::Runner workspace disk has less than 5% free', flush=True)

    print("probe_begin=test_progress", flush=True)
    report_test_progress(workspace)
    print('RUNNER_LIVENESS ' + json.dumps(collect()), flush=True)

    for command in [['/usr/bin/vm_stat'], [SYSCTL, 'vm.swapusage'],
                    [SYSCTL, '-n', 'kern.memorystatus_vm_pressure_level'],
                    [SYSCTL, '-n', 'vm.loadavg'],
                    ['/usr/bin/curl', '--silent', '--output', '/dev/null',
                     '--connect-timeout', '3', '--max-time', '5',
                     '--write-out', 'github_http_code=%{http_code} github_request_seconds=%{time_total}\n',
                     'https://github.com/'],
                    ['/bin/ps', '-axo', 'pid=,ppid=,%cpu=,rss=,comm=']]:
        print("probe_begin=" + " ".join(command[:2]), flush=True)
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=10)
            output = result.stdout
            if command[-1] == 'kern.memorystatus_vm_pressure_level' and result.returncode == 0:
                level = output.strip()
                output = f'vm_pressure_level={level}'
                if level in ('2', '4'):
                    print('::warning::macOS reports elevated VM pressure: ' + level, flush=True)
            if command[0] == '/bin/ps':
                # Keep executable names only, including unrelated CPU-heavy processes.
                output = process_summary(output)
            print(command[0], 'exit=', result.returncode, '\n' + output, flush=True)
        except (OSError, subprocess.TimeoutExpired) as error:
            print(command[0], type(error).__name__, flush=True)


if __name__ == '__main__':
    snapshot()
