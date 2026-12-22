import redis
from RLTest import Env

# Every command flagged "readonly" must leave the dataset alone, with valid and invalid arguments:
# such commands run on read-only replicas and for users who hold only read permissions.

KEYS = ['ts{k}', 'ts_agg{k}', 'ts_ret{k}']
WRONG_TYPE = ['str{k}']

CASES = {
    'ts.get': [['ts{k}'], ['ts_agg{k}', 'LATEST']],
    'ts.info': [['ts{k}'], ['ts{k}', 'DEBUG'], ['ts_ret{k}']],
    'ts.mget': [['FILTER', 'sensor=1'], ['LATEST', 'WITHLABELS', 'FILTER', 'sensor=1']],
    'ts.mrange': [['-', '+', 'FILTER', 'sensor=1'],
                  ['-', '+', 'LATEST', 'WITHLABELS', 'AGGREGATION', 'max', 5, 'FILTER', 'sensor=1',
                   'GROUPBY', 'type', 'REDUCE', 'sum']],
    'ts.mrevrange': [['-', '+', 'LATEST', 'FILTER', 'sensor=1']],
    'ts.nrange': [[2, 'ts{k}', 'ts_agg{k}', '-', '+'], [1, 'ts_agg{k}', '-', '+', 'LATEST']],
    'ts.nrevrange': [[1, 'ts{k}', '-', '+']],
    'ts.queryindex': [['sensor=1'], ['sensor=(1,2)']],
    'ts.querylabels': [['LABELS'], ['VALUES', 'sensor'], ['LABELS', 'FILTER', 'sensor=1']],
    'ts.range': [['ts{k}', '-', '+'], ['ts_agg{k}', '-', '+', 'LATEST'],
                 ['ts{k}', '-', '+', 'AGGREGATION', 'twa', 10, 'EMPTY'], ['ts_ret{k}', '-', '+']],
    'ts.read': [['ts{k}', 0], ['ts{k}', 50, 'MAX_COUNT', 5], ['ts{k}', 1000, 'BLOCK', 10, 1]],
    'ts.revrange': [['ts{k}', '-', '+'], ['ts_agg{k}', '-', '+', 'LATEST']],
}


def setup(con):
    con.flushall()
    con.set('str{k}', 'hello')
    con.execute_command('TS.CREATE', 'ts{k}', 'LABELS', 'sensor', '1', 'type', 'temp')
    con.execute_command('TS.CREATE', 'ts_agg{k}', 'LABELS', 'sensor', '1', 'type', 'agg')
    # The last bucket (100..109) stays open, so LATEST computes it on read.
    con.execute_command('TS.CREATERULE', 'ts{k}', 'ts_agg{k}', 'AGGREGATION', 'avg', 10)
    con.execute_command('TS.MADD', *sum((['ts{k}', t, t * 1.5] for t in range(1, 101)), []))
    con.execute_command('TS.CREATE', 'ts_ret{k}', 'RETENTION', 50, 'LABELS', 'sensor', '2')
    con.execute_command('TS.MADD', *sum((['ts_ret{k}', t, t] for t in range(1, 101)), []))


def state(con):
    # Module types have no digest callback (DEBUG DIGEST-VALUE is the same for every key), so compare DUMP.
    keys = sorted(con.keys('*'))
    return (con.info('persistence')['rdb_changes_since_last_save'], keys,
            [con.dump(k) for k in keys], [con.pttl(k) for k in keys])


def changed(before, after):
    return [part for part, b, a in zip(('dirty', 'keys', 'values', 'ttls'), before, after) if b != a]


def variants(args):
    yield 'valid', args
    for i, arg in enumerate(args):
        if arg in KEYS:
            for other in ['missing{k}'] + WRONG_TYPE:
                yield 'key', args[:i] + [other] + args[i + 1:]
        elif isinstance(arg, (int, float)):
            yield 'number', args[:i] + ['abc'] + args[i + 1:]
    yield 'extra arg', args + ['BADARG']
    if args:
        yield 'missing arg', args[:-1]


def test_read_only_commands_do_not_change_data():
    env = Env()
    env.skipOnCluster()
    con = env.getConnection()
    read_only = sorted(name for name, info in con.command().items()
                       if name.startswith('ts.') and 'readonly' in info['flags'])
    env.assertTrue(len(read_only) > 0, message='no read-only commands found')
    env.assertEqual([name for name in read_only if name not in CASES], [], message='read-only command without a case')
    for name in read_only:
        for args in CASES.get(name, []):
            for kind, call in variants(args):
                setup(con)
                before = state(con)
                for _ in range(3):
                    try:
                        con.execute_command(name, *call)
                    except redis.ResponseError:
                        pass
                env.assertEqual(changed(before, state(con)), [], message=f'{name} {call} ({kind})')
