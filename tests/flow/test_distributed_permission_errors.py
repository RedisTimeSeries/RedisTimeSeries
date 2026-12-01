"""MOD-21473: align denial semantics for users present on every shard.

The same test user and key permissions are configured on every shard.
"""
import pytest
from redis.exceptions import NoPermissionError

from distributed_query_utils import distributed_cluster, shard_connection
from utils import slot_table


def _check_permissions(protocol, transport):
    env = distributed_cluster(protocol, transport)
    keys = [f'acl:{{{slot_table[slot]}}}'.encode() for slot in (0, 8192, 16383)]
    with env.getClusterConnectionIfNeeded() as client:
        for i, key in enumerate(keys):
            client.execute_command('TS.CREATE', key, 'LABELS', 'metric', 'acl', 'sensor', i)
            client.execute_command('TS.ADD', key, 1, i + 1)
    commands = [('TS.MGET', 'FILTER', 'metric=acl')]
    for command in ('TS.MRANGE', 'TS.MREVRANGE'):
        commands.append((command, '-', '+', 'FILTER', 'metric=acl'))
        commands.append((command, '-', '+', 'FILTER', 'metric=acl',
                         'GROUPBY', 'metric', 'REDUCE', 'sum'))
    try:
        for permissions, visible in ((b'~' + keys[0], {b'0'}), (b'~no-match', set())):
            for shard in range(1, 4):
                with shard_connection(env, shard, protocol) as admin:
                    admin.execute_command('ACL', 'SETUSER', 'query_reader', 'on',
                                          '>test-pass', '+@all', 'resetkeys', permissions)
            for shard in range(1, 4):
                with shard_connection(env, shard, protocol) as restricted:
                    restricted.execute_command('AUTH', 'query_reader', 'test-pass')
                    for command in commands:
                        with pytest.raises(NoPermissionError):
                            restricted.execute_command(*command)
                    assert set(restricted.execute_command('TS.QUERYINDEX', 'metric=acl')) == set(keys)
                    assert set(restricted.execute_command(
                        'TS.QUERYLABELS', 'VALUES', 'sensor', 'FILTER', 'metric=acl')) == visible
            with shard_connection(env, 1, protocol) as admin:
                assert len(admin.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'metric=acl')) == 3
        for shard in range(1, 4):
            with shard_connection(env, shard, protocol) as admin:
                admin.execute_command('ACL', 'SETUSER', 'query_reader', 'resetkeys', '~*')
        with shard_connection(env, 1, protocol) as allowed:
            allowed.execute_command('AUTH', 'query_reader', 'test-pass')
            for command in commands:
                # GEARS/RESP3 MGET success is independently fixed and covered by MOD-21471.
                # Denial above is checked for this combination as well.
                if command[0] == 'TS.MGET' and protocol == 3 and transport == 'gears':
                    continue
                assert len(allowed.execute_command(*command)) == (1 if 'GROUPBY' in command else 3)
    finally:
        for shard in range(1, 4):
            with shard_connection(env, shard, protocol) as admin:
                admin.execute_command('ACL', 'DELUSER', 'query_reader')


def test_permissions_gears_resp2():
    _check_permissions(2, 'gears')


def test_permissions_gears_resp3():
    _check_permissions(3, 'gears')


def test_permissions_internal_resp2():
    _check_permissions(2, 'internal')


def test_permissions_internal_resp3():
    _check_permissions(3, 'internal')
