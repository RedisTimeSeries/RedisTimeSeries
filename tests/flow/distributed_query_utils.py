"""Shared cluster setup and connections for distributed query regressions."""
import os
from contextlib import contextmanager

import redis
from includes import Env, RLEC_CLUSTER


def distributed_cluster(protocol, transport):
    # These focused cases create disposable OSS shards, not an Enterprise endpoint.
    if RLEC_CLUSTER:
        Env().skip()
    env = Env(env='oss-cluster', shardsCount=3, protocol=protocol,
              useSlaves=False, useAof=False,
              redisConfigFileContent=f'ts-libmr-protocol {transport}\n',
              clusterBusPortProtectedMode=os.getenv('CLUSTER_BUS_PROTECTED_MODE', 'no') or None)
    assert env.isCluster() and env.shardsCount == 3
    for shard in range(1, 4):
        with shard_connection(env, shard, protocol) as connection:
            config = connection.execute_command('CONFIG', 'GET', 'ts-libmr-protocol')
            actual = config[1] if protocol == 2 else config[b'ts-libmr-protocol']
            assert actual.lower() == transport.encode()
    return env


@contextmanager
def shard_connection(env, shard, protocol):
    original = env.getConnection(shard)
    options = dict(original.connection_pool.connection_kwargs, protocol=protocol,
                   decode_responses=False)
    pool = redis.ConnectionPool(connection_class=original.connection_pool.connection_class,
                                **options)
    original.close()
    try:
        with redis.Redis(connection_pool=pool) as connection:
            yield connection
    finally:
        pool.disconnect()


