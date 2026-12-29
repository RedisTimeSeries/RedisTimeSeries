"""writes to a compaction source must honor ACLs on the rule's aggregated series."""
import os
import signal

import redis

from includes import *
from test_helper_classes import _get_ts_info
from utils import get_timeout

SRC = 'src'
AGG1S = 'agg1s'


def _seed(admin, samples):
    admin.execute_command('FLUSHALL')
    admin.execute_command('TS.CREATE', SRC)
    admin.execute_command('TS.CREATE', AGG1S)
    admin.execute_command('TS.CREATERULE', SRC, AGG1S, 'AGGREGATION', 'SUM', 1000)
    for timestamp, value in samples:
        admin.execute_command('TS.ADD', SRC, timestamp, value)


def _state(admin):
    return {
        'source': admin.execute_command('TS.RANGE', SRC, '-', '+'),
        'aggregated': admin.execute_command('TS.RANGE', AGG1S, '-', '+'),
        'rules': _get_ts_info(admin, SRC).rules,
    }


def _is_denied(conn, *command):
    try:
        reply = conn.execute_command(*command)
    except redis.exceptions.NoPermissionError:
        return True
    return (reply and isinstance(reply, list) and
            all(isinstance(r, redis.exceptions.NoPermissionError) for r in reply))


@skip(on_cluster=True, onVersionLowerThan='7.4.0')
def test_acl_source_write_requires_aggregated_write_access(env):
    samples = [(1000, 1), (1200, 2), (2000, 10), (2500, 20), (3000, 7), (10000, 5)]
    commands = {
        'in-order TS.ADD': ('TS.ADD', SRC, 11000, 1),
        'out-of-order TS.ADD': ('TS.ADD', SRC, 1500, 4),
        'out-of-order TS.MADD': ('TS.MADD', SRC, 1500, 4),
        'TS.DEL of a whole bucket': ('TS.DEL', SRC, 1000, 1999),
        'TS.DEL of part of a bucket': ('TS.DEL', SRC, 2500, 2500),
    }
    with env.getConnection() as admin, env.getConnection() as writer:
        admin.execute_command('ACL', 'SETUSER', 'src_writer', 'on', '>pw', '~' + SRC, '+@all')
        writer.execute_command('AUTH', 'src_writer', 'pw')
        for name, command in commands.items():
            _seed(admin, samples)
            before = _state(admin)
            env.assertEqual(len(before['aggregated']), 3, message=name)
            env.assertEqual(len(before['rules']), 1, message=name)
            env.assertTrue(_is_denied(writer, *command), message=f'{name}: expected NOPERM')
            after = _state(admin)
            for part in before:
                env.assertEqual(after[part], before[part], message=f'{name}: {part} changed')


@skip(on_cluster=True, onVersionLowerThan='7.4.0')
def test_acl_compaction_does_not_depend_on_default_user(env):
    default_user_keys = {
        'default user has no access to the aggregated series': '~' + SRC,
        'default user is read-only': '%R~*',
    }
    samples = [(1000, 1), (1200, 2), (2000, 10), (2500, 20), (3000, 7), (10000, 5)]
    writes = {
        'TS.DEL of the latest bucket': (samples, ('TS.DEL', SRC, 10000, 10000), [1000, 2000]),
        'TS.DEL across older buckets': (samples, ('TS.DEL', SRC, 1200, 2500), [1000, 3000]),
        'out-of-order TS.ADD': ([(10000, 5)], ('TS.ADD', SRC, 1000, 1), [1000]),
    }
    with env.getConnection() as admin:
        admin.execute_command('ACL', 'SETUSER', 'admin', 'on', '>pw', '~*', '&*', '+@all')
        admin.execute_command('AUTH', 'admin', 'pw')
        pid = admin.info('server')['process_id']
        for user_case, keys in default_user_keys.items():
            admin.execute_command('ACL', 'SETUSER', 'default', 'resetkeys', keys)
            for write, (seed, command, aggregated_timestamps) in writes.items():
                name = f'{user_case}, {write}'
                _seed(admin, seed)
                try:
                    with TimeLimit(get_timeout()):
                        admin.execute_command(*command)
                except ShardConnectionTimeoutException:
                    os.kill(pid, signal.SIGKILL)
                    env.assertTrue(False, message=f'{name}: the server hung')
                    return
                state = _state(admin)
                env.assertEqual([sample[0] for sample in state['aggregated']],
                                aggregated_timestamps, message=name)
                env.assertEqual(len(state['rules']), 1, message=name)
        admin.execute_command('ACL', 'SETUSER', 'default', 'allkeys')
