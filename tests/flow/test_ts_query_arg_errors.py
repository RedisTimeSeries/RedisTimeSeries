from includes import *

# TS_AGG_TYPES_MAX is 16, so 17 aggregators is one too many.
TOO_MANY_AGGS = ','.join(['avg'] * 17)


class testQueryArgErrors:
    """Argument-parser error paths in src/query_language.c.

    All methods share one env: no case writes data, so the series created in
    __init__ stays valid for every method.
    """

    def __init__(self):
        self.env = Env(decodeResponses=True)
        self.env.getClusterConnectionIfNeeded().execute_command(
            'TS.ADD', '{q}:src', 1, 1, 'LABELS', 'name', 'q')

    def _assert_errors(self, conn, cases):
        for args, msg in cases:
            with self.env.assertResponseError(contained=msg):
                conn.execute_command(*args)

    def test_range_args(self):
        # Keyed commands: the cluster client routes them to the key's shard.
        conn = self.env.getClusterConnectionIfNeeded()
        self._assert_errors(conn, [
            (('TS.RANGE', '{q}:src', '-', '+', 'BUCKETTIMESTAMP', 'start', 'AGGREGATION', 'avg', 10),
             'BUCKETTIMESTAMP flag should be the 3rd or 4th flag after AGGREGATION flag'),
            (('TS.RANGE', '{q}:src', '-', '+', 'AGGREGATION', 'avg', 10, 'BUCKETTIMESTAMP'),
             'wrong number of arguments'),
            (('TS.RANGE', '{q}:src', '-', '+', 'EMPTY', 'AGGREGATION', 'avg', 10),
             'EMPTY flag should be the 3rd or 5th flag after AGGREGATION flag'),
            (('TS.RANGE', '{q}:src', '-', '+', 'AGGREGATION', TOO_MANY_AGGS, 10),
             'Too many aggregation types'),
            (('TS.RANGE', '{q}:src', '-', '+', 'FILTER_BY_TS', 'abc'),
             'FILTER_BY_TS one or more arguments are missing'),
        ])
        # The rejected requests left nothing behind: a valid one still works.
        self.env.assertEqual(conn.execute_command('TS.RANGE', '{q}:src', '-', '+'), [[1, '1']])

    def test_multi_series_args(self):
        # Key-less commands: any shard parses them, so send them to the first one.
        conn = self.env.getConnection()
        self._assert_errors(conn, [
            (('TS.MGET', 'FILTER', '='), 'failed parsing labels'),
            (('TS.MGET', 'FILTER', '!='), 'failed parsing labels'),
            (('TS.MGET', 'FILTER', '!=('), 'failed parsing labels'),
            (('TS.MGET', 'FILTER'), 'wrong number of arguments'),
            (('TS.MRANGE', '-', '+'), 'wrong number of arguments'),
        ])
        # The rejected requests left nothing behind: a valid one still works.
        self.env.assertEqual(conn.execute_command('TS.MGET', 'FILTER', 'name=q'),
                             [['{q}:src', [], [1, '1']]])

    def test_unknown_args(self):
        # MOD-22013: a misspelled keyword, or a value left without its keyword, is rejected
        # instead of being ignored.
        conn = self.env.getClusterConnectionIfNeeded()
        self._assert_errors(conn, [(args, 'unknown argument') for args in [
            ('TS.CREATE', '{q}:new', 'RETENTON', 5000),
            ('TS.CREATE', '{q}:new', 5000),
            ('TS.ALTER', '{q}:src', 'ENCODING', 'COMPRESSED'),  # TS.ALTER can't change it
            ('TS.ADD', '{q}:new', 2, 2, 'RETENTON', 5000),
            ('TS.ADD', '{q}:src', 2, 2, 'ON_DUPLICAT', 'LAST'),
            ('TS.INCRBY', '{q}:new', 1, 'TIMESTAMP', 2, 3),
            ('TS.DECRBY', '{q}:new', 1, 'IGNOR', 1, 1),
            ('TS.INFO', '{q}:src', 'DEBUGX'),
            ('TS.RANGE', '{q}:src', '-', '+', 'CUONT', 1),
            ('TS.RANGE', '{q}:src', '-', '+', 1),
            ('TS.REVRANGE', '{q}:src', '-', '+', 'FILTER_BY_TS', 1, 'x'),
            ('TS.NRANGE', 1, '{q}:src', '-', '+', 'COUNT', 1, 1),
            ('TS.NRANGE', 2, '{q}:src', '{q}:src', '-', '+', 'AGGREGATION', 'avg', 'max', 10, 'EMPTX'),
        ]])
        self._assert_errors(self.env.getConnection(), [(args, 'unknown argument') for args in [
            ('TS.MGET', 'LATESX', 'FILTER', 'name=q'),
            ('TS.MGET', 'SELECTED_LABELS', 'name', 'COUNT', 'FILTER', 'name=q'),
            ('TS.MRANGE', '-', '+', 'EXCLUDEEMPTX', 'FILTER', 'name=q'),
            ('TS.MREVRANGE', '-', '+', 'WITHLABELS', 'COUNT', 1, 1, 'FILTER', 'name=q'),
        ]])
        # Nothing was created or written.
        self.env.assertEqual(conn.execute_command('EXISTS', '{q}:new'), 0)
        self.env.assertEqual(conn.execute_command('TS.RANGE', '{q}:src', '-', '+'), [[1, '1']])
