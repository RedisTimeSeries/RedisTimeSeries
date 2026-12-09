# import pytest
# import redis
import time
from utils import set_hertz
from includes import *


def test_latest_flag_get():
    env = Env(decodeResponses=True)
    key1 = 't1{1}'
    key2 = 't2{1}'
    with env.getClusterConnectionIfNeeded() as r:
        assert r.execute_command('TS.CREATE', key1)
        assert r.execute_command('TS.CREATE', key2)
        assert r.execute_command('TS.CREATERULE', key1, key2, 'AGGREGATION', 'SUM', 10)
        assert r.execute_command('TS.add', key1, 1, 1)
        assert r.execute_command('TS.add', key1, 2, 3)
        assert r.execute_command('TS.add', key1, 11, 7)
        assert r.execute_command('TS.add', key1, 13, 1)
        res = r.execute_command('TS.range', key1, 0, 20)
        assert res == [[1, '1'], [2, '3'], [11, '7'], [13, '1']] or res == [[1, b'1'], [2, b'3'], [11, b'7'], [13, b'1']]
        res = r.execute_command('TS.get', key2)
        assert res == [0, '4'] or res == [0, b'4']
        res = r.execute_command('TS.get', key2, "LATEST")
        assert res == [10, '8'] or res == [10, b'8']

        # make sure LATEST haven't changed anything in the keys
        res = r.execute_command('TS.range', key2, 0, 10)
        assert res == [[0, '4']] or res == [[0, b'4']]
        res = r.execute_command('TS.range', key1, 0, 20)
        assert res == [[1, '1'], [2, '3'], [11, '7'], [13, '1']] or res == [[1, b'1'], [2, b'3'], [11, b'7'], [13, b'1']]

def test_latest_skips_bucket_without_valid_samples():
    # MOD-21468: when the open bucket holds only NaN, closing it writes nothing for the
    # aggregations that skip NaN, so LATEST must not report that bucket either.
    env = Env(decodeResponses=True)
    src = 'nan_src{1}'
    # Value of the closed bucket [0, 10), which holds the single sample (0, 1).
    closed = {'avg': '1', 'min': '1', 'max': '1', 'range': '0', 'sum': '1', 'count': '1',
              'first': '1', 'last': '1', 'twa': '1',
              'var.p': '0', 'var.s': '0', 'std.p': '0', 'std.s': '0'}
    dest = {agg: f'nan_{agg}{{1}}' for agg in list(closed) + ['countnan', 'countall']}
    with env.getClusterConnectionIfNeeded() as r:
        r.execute_command('TS.CREATE', src)
        for agg, key in dest.items():
            r.execute_command('TS.CREATE', key, 'LABELS', 'nan_latest', agg)
            r.execute_command('TS.CREATERULE', src, key, 'AGGREGATION', agg, 10)
        for ts, value in ((0, 1), (10, 'NaN'), (12, 'NaN')):
            r.execute_command('TS.ADD', src, ts, value)

        for agg, value in closed.items():
            env.assertEqual(r.execute_command('TS.GET', dest[agg], 'LATEST'), [0, value], message=agg)
            env.assertEqual(r.execute_command('TS.RANGE', dest[agg], '-', '+', 'LATEST'), [[0, value]],
                            message=agg)
            env.assertEqual(r.execute_command('TS.REVRANGE', dest[agg], '-', '+', 'LATEST'), [[0, value]],
                            message=agg)

        # NaN is a valid sample for COUNTNAN and COUNTALL, so their open bucket is still reported.
        env.assertEqual(r.execute_command('TS.GET', dest['countnan'], 'LATEST'), [10, '2'])
        env.assertEqual(r.execute_command('TS.RANGE', dest['countnan'], '-', '+', 'LATEST'), [[10, '2']])
        env.assertEqual(r.execute_command('TS.GET', dest['countall'], 'LATEST'), [10, '2'])
        env.assertEqual(r.execute_command('TS.RANGE', dest['countall'], '-', '+', 'LATEST'),
                        [[0, '1'], [10, '2']])

        # Multi-series commands take the same path (through LibMR on a cluster).
        flt = 'nan_latest=(%s)' % ','.join(closed)
        conn = env.getConnection(1)
        res = conn.execute_command('TS.MRANGE', '-', '+', 'LATEST', 'FILTER', flt)
        env.assertEqual({key: samples for key, _, samples in res},
                        {dest[agg]: [[0, value]] for agg, value in closed.items()})
        res = conn.execute_command('TS.MGET', 'LATEST', 'FILTER', flt)
        env.assertEqual({key: sample for key, _, sample in res},
                        {dest[agg]: [0, value] for agg, value in closed.items()})

        # Once the open bucket gets a valid sample, LATEST reports it again.
        r.execute_command('TS.ADD', src, 15, 3)
        env.assertEqual(r.execute_command('TS.GET', dest['avg'], 'LATEST'), [10, '3'])
        env.assertEqual(r.execute_command('TS.RANGE', dest['min'], '-', '+', 'LATEST'), [[0, '1'], [10, '3']])


def test_latest_after_rebuilding_open_bucket():
    # MOD-21468: an out-of-order insert, an ON_DUPLICATE upsert or a TS.DEL inside the open bucket
    # rebuilds the rule context. The rebuilt context must skip NaN like regular compaction does,
    # and LATEST must follow whether a valid sample is left in the bucket.
    env = Env(decodeResponses=True)
    aggs = ['avg', 'min', 'count', 'last', 'countnan', 'countall']
    with env.getClusterConnectionIfNeeded() as r:
        def series(name, samples):
            src = f'{name}{{1}}'
            r.execute_command('TS.CREATE', src, 'DUPLICATE_POLICY', 'LAST')
            for agg in aggs:
                r.execute_command('TS.CREATE', f'{name}_{agg}{{1}}')
                r.execute_command('TS.CREATERULE', src, f'{name}_{agg}{{1}}', 'AGGREGATION', agg, 10)
            for ts, value in samples:
                r.execute_command('TS.ADD', src, ts, value)
            return src

        def latest(name):
            return {agg: r.execute_command('TS.GET', f'{name}_{agg}{{1}}', 'LATEST') for agg in aggs}

        # Out-of-order valid sample into an open bucket that held only NaN: [NaN, 5, NaN].
        src = series('ooo', [(0, 1), (10, 'NaN'), (15, 'NaN')])
        r.execute_command('TS.ADD', src, 12, 5)
        env.assertEqual(latest('ooo'), {'avg': [10, '5'], 'min': [10, '5'], 'count': [10, '1'],
                                        'last': [10, '5'], 'countnan': [10, '2'], 'countall': [10, '3']})
        # Closing the bucket writes the same values.
        r.execute_command('TS.ADD', src, 20, 1)
        env.assertEqual(r.execute_command('TS.RANGE', 'ooo_avg{1}', '-', '+'), [[0, '1'], [10, '5']])
        env.assertEqual(r.execute_command('TS.RANGE', 'ooo_countnan{1}', '-', '+'), [[10, '2']])
        env.assertEqual(r.execute_command('TS.RANGE', 'ooo_countall{1}', '-', '+'), [[0, '1'], [10, '3']])

        # Upsert replaces the only NaN of the open bucket with 7: COUNTNAN has nothing left to report.
        src = series('up', [(0, 1), (10, 'NaN')])
        r.execute_command('TS.ADD', src, 10, 7, 'ON_DUPLICATE', 'LAST')
        env.assertEqual(latest('up'), {'avg': [10, '7'], 'min': [10, '7'], 'count': [10, '1'],
                                       'last': [10, '7'], 'countnan': [], 'countall': [10, '1']})

        # TS.DEL of the only valid sample in the open bucket leaves [NaN]: LATEST falls back to
        # the closed bucket. (A NaN upsert never replaces a valid sample, so TS.DEL is the way.)
        src = series('del', [(0, 1), (10, 'NaN'), (12, 5)])
        r.execute_command('TS.DEL', src, 12, 12)
        env.assertEqual(latest('del'), {'avg': [0, '1'], 'min': [0, '1'], 'count': [0, '1'],
                                        'last': [0, '1'], 'countnan': [10, '1'], 'countall': [10, '1']})


def test_rev_latest_without_latest_sample():
    # MOD-21468: a reverse LATEST query reads the open bucket first. When there is no latest sample
    # to report, AGGREGATION and FILTER_BY_TS must still get the closed buckets.
    env = Env(decodeResponses=True)
    with env.getClusterConnectionIfNeeded() as r:
        # The open bucket [10, 20) holds only NaN for AVG, and no NaN for COUNTNAN.
        for name, agg, samples in (('rev_avg', 'avg', ((0, 1), (5, 2), (10, 'NaN'))),
                                   ('rev_cn', 'countnan', ((0, 1), (5, 'NaN'), (10, 3)))):
            r.execute_command('TS.CREATE', f'{name}_src{{1}}')
            r.execute_command('TS.CREATE', f'{name}{{1}}', 'LABELS', 'rev_latest', agg)
            r.execute_command('TS.CREATERULE', f'{name}_src{{1}}', f'{name}{{1}}', 'AGGREGATION', agg, 10)
            for ts, value in samples:
                r.execute_command('TS.ADD', f'{name}_src{{1}}', ts, value)

        # [0, 9] ends before the latest bucket.
        for rng in (['-', '+'], [0, 9]):
            for extra in (['AGGREGATION', 'max', 10], ['AGGREGATION', 'twa', 10], ['FILTER_BY_TS', 0]):
                env.assertEqual(r.execute_command('TS.REVRANGE', 'rev_avg{1}', *rng, 'LATEST', *extra),
                                [[0, '1.5']], message=str(rng + extra))
        env.assertEqual(r.execute_command('TS.GET', 'rev_cn{1}', 'LATEST'), [0, '1'])
        env.assertEqual(r.execute_command('TS.REVRANGE', 'rev_cn{1}', '-', '+', 'LATEST', 'AGGREGATION', 'sum', 10),
                        [[0, '1']])
        res = env.getConnection(1).execute_command('TS.MREVRANGE', '-', '+', 'LATEST', 'AGGREGATION', 'max', 10,
                                                   'FILTER', 'rev_latest=(avg,countnan)')
        env.assertEqual({key: samples for key, _, samples in res}, {'rev_avg{1}': [[0, '1.5']], 'rev_cn{1}': [[0, '1']]})
