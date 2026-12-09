from test_helper_classes import TSInfo
# from utils import Env
from includes import *


def test_rename_src():
    env = Env()
    with env.getClusterConnectionIfNeeded() as r:
        assert r.execute_command('TS.CREATE', 'a1{1}')
        assert r.execute_command('TS.CREATE', 'b{1}')

        env.assertTrue(r.execute_command('RENAME', 'a1{1}', 'a2{1}'))
        aInfo = TSInfo(r.execute_command('TS.INFO', 'a2{1}'))
        env.assertEqual(aInfo.sourceKey, None)
        env.assertEqual(aInfo.rules, [])

        assert r.execute_command('TS.CREATERULE', 'a2{1}', 'b{1}', 'AGGREGATION', 'AVG', 5000)
        bInfo = TSInfo(r.execute_command('TS.INFO', 'b{1}'))
        env.assertEqual(bInfo.sourceKey, b'a2{1}')
        env.assertEqual(bInfo.rules, [])

        env.assertTrue(r.execute_command('RENAME', 'a2{1}', 'a3{1}'))
        bInfo = TSInfo(r.execute_command('TS.INFO', 'b{1}'))
        env.assertEqual(bInfo.sourceKey, b'a3{1}')
        env.assertEqual(bInfo.rules, [])


def test_rename_dst():
    env = Env()
    with env.getClusterConnectionIfNeeded() as r:
        assert r.execute_command('TS.CREATE', 'a{2}')
        assert r.execute_command('TS.CREATE', 'b{2}')
        assert r.execute_command('TS.CREATERULE', 'a{2}', 'b{2}', 'AGGREGATION', 'AVG', 5000)

        env.assertTrue(r.execute_command('RENAME', 'b{2}', 'b1{2}'))
        aInfo = TSInfo(r.execute_command('TS.INFO', 'a{2}'))
        env.assertEqual(aInfo.sourceKey, None)
        env.assertEqual(aInfo.rules[0][0], b'b1{2}')

        assert r.execute_command('TS.CREATE', 'c{2}')
        assert r.execute_command('TS.CREATERULE', 'a{2}', 'c{2}', 'AGGREGATION', 'COUNT', 2000)

        assert r.execute_command('TS.CREATE', 'd{2}')
        assert r.execute_command('TS.CREATERULE', 'a{2}', 'd{2}', 'AGGREGATION', 'SUM', 3000)

        env.assertTrue(r.execute_command('RENAME', 'c{2}', 'c1{2}'))
        aInfo = TSInfo(r.execute_command('TS.INFO', 'a{2}'))
        env.assertEqual(aInfo.sourceKey, None)
        env.assertEqual(aInfo.rules[0][0], b'b1{2}')
        env.assertEqual(aInfo.rules[1][0], b'c1{2}')
        env.assertEqual(aInfo.rules[2][0], b'd{2}')

def test_rename_indexed():
    env = Env()
    with env.getClusterConnectionIfNeeded() as r, env.getConnection(1) as r1:

        assert r.execute_command('TS.ADD', 'a{3}', 100, 200, 'LABELS', 'sensor_id', '2', 'area_id', '32')
        env.assertEqual(r1.execute_command('TS.MGET', 'FILTER', 'area_id=32'), [[b'a{3}', [], [100, b'200']]])

        env.assertTrue(r.execute_command('RENAME', 'a{3}', 'a1{3}'))

        env.assertEqual(r1.execute_command('TS.MGET', 'FILTER', 'area_id=32'), [[b'a1{3}', [], [100, b'200']]])

def test_rename_none_ts():
    env = Env()
    with env.getClusterConnectionIfNeeded() as r:

        assert r.execute_command('TS.CREATE', 'a{4}')
        assert r.execute_command('SET', 'key1{4}', 'val1')
        assert r.execute_command('SET', 'key2{4}', 'val2')

        env.assertTrue(r.execute_command('RENAME', 'key1{4}', 'key3{4}'))
        env.assertTrue(r.execute_command('RENAME', 'key2{4}', 'key1{4}'))

        assert r.execute_command('SET', 'key1{4}', 'val3')
        assert r.execute_command('SET', 'key3{4}', 'val4')

        aInfo = TSInfo(r.execute_command('TS.INFO', 'a{4}'))
        env.assertEqual(aInfo.sourceKey, None)
        env.assertEqual(aInfo.rules, [])


def test_rename_overwrite_indexed():
    env = Env()
    with env.getClusterConnectionIfNeeded() as r, env.getConnection(1) as r1:
        r.execute_command('TS.ADD', 'src{5}', 100, 1, 'LABELS', 'site', 'source')
        r.execute_command('TS.ADD', 'dst{5}', 200, 2, 'LABELS', 'site', 'old')
        env.assertEqual(r1.execute_command('TS.QUERYINDEX', 'site=old'), [b'dst{5}'])

        env.assertTrue(r.execute_command('RENAME', 'src{5}', 'dst{5}'))

        env.assertEqual(TSInfo(r.execute_command('TS.INFO', 'dst{5}')).labels,
                        {b'site': b'source'})
        env.assertEqual(r1.execute_command('TS.QUERYINDEX', 'site=old'), [])
        env.assertEqual(r1.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'site=old'), [])
        env.assertEqual(r1.execute_command('TS.QUERYINDEX', 'site=source'), [b'dst{5}'])
        env.assertEqual(r1.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'site=source'),
                        [[b'dst{5}', [], [[100, b'1']]]])


def test_rename_overwrite_with_unlabeled_series():
    env = Env()
    with env.getClusterConnectionIfNeeded() as r, env.getConnection(1) as r1:
        r.execute_command('TS.ADD', 'src{6}', 100, 1)
        r.execute_command('TS.ADD', 'dst{6}', 200, 2, 'LABELS', 'site', 'old')

        env.assertTrue(r.execute_command('RENAME', 'src{6}', 'dst{6}'))

        env.assertEqual(TSInfo(r.execute_command('TS.INFO', 'dst{6}')).labels, {})
        env.assertEqual(r.execute_command('TS.RANGE', 'dst{6}', '-', '+'), [[100, b'1']])
        env.assertEqual(r1.execute_command('TS.QUERYINDEX', 'site=old'), [])
        env.assertEqual(r1.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'site=old'), [])


def test_rename_overwrite_with_string():
    env = Env()
    with env.getClusterConnectionIfNeeded() as r, env.getConnection(1) as r1:
        r.execute_command('SET', 'src{7}', 'value')
        r.execute_command('TS.ADD', 'dst{7}', 200, 2, 'LABELS', 'site', 'old')

        env.assertTrue(r.execute_command('RENAME', 'src{7}', 'dst{7}'))

        env.assertEqual(r.execute_command('GET', 'dst{7}'), b'value')
        env.assertEqual(r1.execute_command('TS.QUERYINDEX', 'site=old'), [])
        env.assertEqual(r1.execute_command('TS.MRANGE', '-', '+', 'FILTER', 'site=old'), [])
