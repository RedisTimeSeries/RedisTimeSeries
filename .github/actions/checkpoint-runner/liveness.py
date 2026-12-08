"""Allowlisted process identities; never collect command arguments or environment."""
import os
import subprocess

NAMES = {'Runner.Listener', 'Runner.Worker', 'hosted-compute-agent', 'start_hca.sh',
         'Python', 'python3', 'python', 'node', 'bash', 'sh', 'redis-server'}


def parse_processes(output, own_pid):
    rows = {}
    for line in output.splitlines():
        fields = line.split(None, 5)
        if len(fields) != 6:
            continue
        try:
            pid, ppid, pgid = map(int, fields[:3])
        except ValueError:
            continue
        name = os.path.basename(fields[5]).split()[0]
        rows[pid] = {'pid': pid, 'ppid': ppid, 'pgid': pgid,
                     'session': fields[3], 'state': fields[4],
                     'name': name if name in NAMES else 'other'}
    ancestry = set()
    cursor = own_pid
    while cursor in rows and cursor not in ancestry:
        ancestry.add(cursor)
        cursor = rows[cursor]['ppid']
    selected = [row for pid, row in rows.items()
                if row['name'] != 'other' or pid in ancestry]
    # Keep runner and own ancestry even on a host with many test processes.
    selected.sort(key=lambda row: (row['pid'] not in ancestry and
                                  row['name'] not in {'Runner.Listener', 'Runner.Worker',
                                                      'hosted-compute-agent'}, row['pid']))
    return {'observer_pid': own_pid, 'process_count': len(rows),
            'selected_count': len(selected), 'truncated': len(selected) > 128,
            'processes': selected[:128]}


def collect():
    try:
        result = subprocess.run(['/bin/ps', '-axo', 'pid=,ppid=,pgid=,sess=,stat=,comm='],
                                capture_output=True, text=True, timeout=5, check=True)
        return parse_processes(result.stdout, os.getpid())
    except (OSError, subprocess.SubprocessError) as error:
        return {'observer_pid': os.getpid(), 'probe_error': type(error).__name__}
