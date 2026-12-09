"""Argument-handling tests generated from commands.json (MOD-21794).

The per-ticket regression tests pin single cases. These cover four bug classes for every
command and keyword that commands.json documents:

* Keyword variants. A misspelled, truncated, extended, empty or NUL-suffixed keyword, and a
  NUL-suffixed number, must return an error and leave the keyspace unchanged.
* Dropped tokens. Leaving out one token, other than an optional flag, must return an error
  and leave the keyspace unchanged, so an incomplete pair list or a keyword without its value
  is rejected. INVALID adds option conflicts and out-of-range numbers, which commands.json
  cannot describe.
* Keywords as data. Every keyword used as a label name or a label value must be stored as a
  label, must not change the series configuration, and must be selectable with
  SELECTED_LABELS.
* Binary data. Keys, label names and label values with NUL and non-UTF-8 bytes must come
  back byte-for-byte in every reply and query, and must not match a value that only shares
  their prefix up to the NUL.

EXAMPLES holds valid commands. test_examples_cover_commands_json fails when a command or a
keyword in commands.json has no example, so a newly documented argument is covered as soon
as it gets one.

KNOWN_FAILURES lists the cases that fail because their bug is still open. Each test asserts
that exact set, so a fix must also delete its entries.
"""
from includes import *
import json
import re
import os

with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', 'commands.json')) as f:
    COMMANDS = json.load(f)


def _walk(args):
    for arg in args:
        yield arg
        yield from _walk(arg.get('arguments', []))


def _keywords(cmd):
    # Tokens, plus the all-caps names that commands.json lists as plain strings (LATEST, REDUCE, DEBUG).
    out = set()
    for arg in _walk(COMMANDS[cmd].get('arguments', [])):
        if 'token' in arg:
            out.add(arg['token'].upper())
        elif arg['type'] in ('string', 'pure-token') and arg['name'].isupper():
            out.add(arg['name'])
    return out


def _first_keywords(arg):
    # Keywords that can start this argument.
    if 'token' in arg:
        return {arg['token'].upper()}
    out = set()
    if arg['type'] == 'block':
        for child in arg['arguments']:
            out |= _first_keywords(child)
            if not child.get('optional'):
                break
    elif arg['type'] == 'oneof':
        for child in arg['arguments']:
            out |= _first_keywords(child)
    elif arg['name'].isupper():
        out.add(arg['name'])
    return out


def _followers(cmd, name):
    # Keywords that may come right after argument `name`: a value list there cannot hold them.
    args = COMMANDS[cmd]['arguments']
    pos = next(i for i, arg in enumerate(args) if arg['name'] == name)
    out = set()
    for arg in args[pos + 1:]:
        out |= _first_keywords(arg)
        if not arg.get('optional'):
            break
    return out


def _flags(cmd):
    # Keywords that can be left out on their own: optional flags, and the choices of an optional
    # oneof that has no keyword of its own ([WITHLABELS | SELECTED_LABELS ...], not ENCODING ...).
    out = set()

    def visit(args, in_optional_oneof):
        for arg in args:
            # A group named in capitals (TS.READ's BLOCK ms min_count) takes values, so it is no flag.
            flag = arg['type'] == 'pure-token' or ('token' not in arg and arg['name'].isupper()
                                                   and not arg.get('arguments'))
            if flag and (arg.get('optional') or in_optional_oneof):
                out.add(arg.get('token', arg['name']).upper())
            bare = arg['type'] == 'oneof' and arg.get('optional', False) and 'token' not in arg
            visit(arg.get('arguments', []), bare)
    visit(COMMANDS[cmd].get('arguments', []), False)
    # commands.json types BUCKETTIMESTAMP as a pure token, but it takes a value.
    return out - {'BUCKETTIMESTAMP'}


KEYWORDS = sorted(set().union(*map(_keywords, COMMANDS)))
LABEL_WRITERS = sorted(c for c, d in COMMANDS.items()
                       if any(a.get('token') == 'LABELS' and a['type'] == 'block' for a in d.get('arguments', [])))
LABEL_READERS = sorted(c for c in COMMANDS if 'SELECTED_LABELS' in _keywords(c))
FILTER_COMMANDS = sorted(c for c, d in COMMANDS.items() if any(a['name'] == 'filterExpr' for a in d['arguments']))

# All keys share one hash tag, so multi-key commands work on a cluster.
S = '{a}s'  # series with samples at 10 and 20
D = '{a}d'  # empty series
N = '{a}n'  # absent before the command
SETUP = [['TS.ADD', S, 10, 1, 'LABELS', 'g', '1'], ['TS.ADD', S, 20, 2], ['TS.CREATE', D, 'LABELS', 'g', '2']]
POLICIES = ('BLOCK', 'FIRST', 'LAST', 'MIN', 'MAX', 'SUM')
AGGREGATORS = ('avg', 'first', 'last', 'min', 'max', 'sum', 'range', 'count', 'std.p', 'std.s', 'var.p', 'var.s',
               'twa', 'countnan', 'countall')
BUCKET_TIMESTAMPS = ('-', 'start', '+', 'end', '~', 'mid')
RANGE_OPTS = ['LATEST', 'FILTER_BY_TS', 10, 20, 'FILTER_BY_VALUE', 0, 5, 'COUNT', 10, 'ALIGN', 0,
              'AGGREGATION', 'avg', 10, 'BUCKETTIMESTAMP', '-', 'EMPTY']
NRANGE_OPTS = [t for o in RANGE_OPTS for t in (['avg', 'max'] if o == 'avg' else [o])]  # one aggregator per key


def _with_options(cmd, *lead):
    # cmd with each creation option once, then once per policy and encoding.
    policy = 'ON_DUPLICATE' if cmd == 'TS.ADD' else 'DUPLICATE_POLICY'
    full = [cmd, *lead, 'RETENTION', 0, 'ENCODING', 'UNCOMPRESSED', 'CHUNK_SIZE', 128, policy, 'LAST']
    if cmd in ('TS.INCRBY', 'TS.DECRBY'):
        full += ['IGNORE', 0, 0.5]
    return ([full + ['LABELS', 'g', '3'], [cmd, *lead, 'ENCODING', 'COMPRESSED']]
            + [[cmd, *lead, policy, p] for p in POLICIES])


# (setup, command) pairs. Strings that are keywords get keyword variants, ints and floats get
# NUL variants, everything else (keys, label data, filters) is left alone.
EXAMPLES = [
    *((SETUP, c) for c in _with_options('TS.CREATE', N)),
    (SETUP, ['TS.DEL', S, 0, 15]),
    (SETUP, ['TS.DEL', S, '-', '+']),
    (SETUP, ['TS.ALTER', S, 'RETENTION', 0, 'CHUNK_SIZE', 128, 'DUPLICATE_POLICY', 'LAST', 'LABELS', 'g', '1']),
    *((SETUP, ['TS.ALTER', S, 'DUPLICATE_POLICY', p]) for p in POLICIES),
    *((SETUP, c) for c in _with_options('TS.ADD', N, 30, 3)),
    (SETUP, ['TS.MADD', S, 30, 3]),  # one sample: TS.MADD writes the valid ones and reports the rest
    *((SETUP, c) for c in _with_options('TS.INCRBY', N, 1.5, 'TIMESTAMP', 30)),
    *((SETUP, c) for c in _with_options('TS.DECRBY', N, 1.5, 'TIMESTAMP', 30)),
    *((SETUP, ['TS.CREATERULE', S, D, 'AGGREGATION', a.upper(), 10, 0]) for a in AGGREGATORS),
    (SETUP + [['TS.CREATERULE', S, D, 'AGGREGATION', 'avg', 10]], ['TS.DELETERULE', S, D]),
    (SETUP, ['TS.RANGE', S, '-', '+', *RANGE_OPTS]),
    *((SETUP, ['TS.REVRANGE', S, '-', '+', *RANGE_OPTS[:-2], bt, 'EMPTY']) for bt in BUCKET_TIMESTAMPS),
    (SETUP, ['TS.NRANGE', 2, S, D, '-', '+', *NRANGE_OPTS]),
    *((SETUP, ['TS.NREVRANGE', 2, S, D, '-', '+', *NRANGE_OPTS[:-2], bt, 'EMPTY']) for bt in BUCKET_TIMESTAMPS),
    *((SETUP, [c, '-', '+', *RANGE_OPTS[:7], 'WITHLABELS', *RANGE_OPTS[7:], 'FILTER', 'g=1', 'GROUPBY', 'g',
               'REDUCE', 'max']) for c in ('TS.MRANGE', 'TS.MREVRANGE')),
    *((SETUP, [c, '-', '+', 'SELECTED_LABELS', 'g', 'EXCLUDEEMPTY', 'FILTER', 'g=1'])
      for c in ('TS.MRANGE', 'TS.MREVRANGE')),
    (SETUP, ['TS.GET', S, 'LATEST']),
    (SETUP, ['TS.READ', S, 0, 'BLOCK', 1, 1, 'MAX_COUNT', 10]),
    (SETUP, ['TS.MGET', 'LATEST', 'WITHLABELS', 'FILTER', 'g=1']),
    (SETUP, ['TS.MGET', 'SELECTED_LABELS', 'g', 'FILTER', 'g=1']),
    (SETUP, ['TS.INFO', S, 'DEBUG']),
    (SETUP, ['TS.QUERYINDEX', 'g=1']),
    (SETUP, ['TS.QUERYLABELS', 'LABELS', 'FILTER', 'g=1']),
    (SETUP, ['TS.QUERYLABELS', 'VALUES', 'g', 'FILTER', 'g=1']),
]

# (setup, command) pairs that must return an error and leave the keyspace unchanged: option
# conflicts and out-of-range numbers.
INVALID = [
    *((SETUP, [c, '-', '+', 'WITHLABELS', 'SELECTED_LABELS', 'g', 'FILTER', 'g=1'])
      for c in ('TS.MRANGE', 'TS.MREVRANGE')),
    (SETUP, ['TS.MGET', 'WITHLABELS', 'SELECTED_LABELS', 'g', 'FILTER', 'g=1']),
    (SETUP, ['TS.MRANGE', '-', '+', 'EXCLUDEEMPTY', 'FILTER', 'g=1', 'GROUPBY', 'g', 'REDUCE', 'max']),
    *((SETUP, ['TS.RANGE', S, '-', '+', *opt]) for opt in (['ALIGN', 0], ['BUCKETTIMESTAMP', '-'], ['EMPTY'])),
    (SETUP, ['TS.CREATERULE', S, S, 'AGGREGATION', 'avg', 10]),
    *((SETUP, ['TS.CREATE', N, *opt]) for opt in (['RETENTION', -1], ['CHUNK_SIZE', 47], ['CHUNK_SIZE', 50],
                                                  ['CHUNK_SIZE', 1048584])),
    *((SETUP, ['TS.INCRBY', N, 1, 'IGNORE', *opt]) for opt in ([-1, 0], [0, -1])),
    (SETUP, ['TS.ADD', S, -1, 1]),
    (SETUP, ['TS.MADD', S, -1, 1]),
    *((SETUP, ['TS.CREATERULE', S, D, 'AGGREGATION', 'avg', b]) for b in (0, -10)),
    *((SETUP, ['TS.RANGE', S, '-', '+', *opt]) for opt in (['COUNT', -1], ['AGGREGATION', 'avg', 0])),
    *((SETUP, ['TS.NRANGE', n, S, D, '-', '+']) for n in (0, 1, 3)),
]

# A minimal command per label writer, for keyword-as-data and binary-data cases.
MINIMAL = {
    'TS.CREATE': ([], ['TS.CREATE', N]),
    'TS.ALTER': ([['TS.CREATE', N]], ['TS.ALTER', N]),
    'TS.ADD': ([], ['TS.ADD', N, 1, 1]),
    'TS.INCRBY': ([], ['TS.INCRBY', N, 1, 'TIMESTAMP', 1]),
    'TS.DECRBY': ([], ['TS.DECRBY', N, 1, 'TIMESTAMP', 1]),
}
# How each SELECTED_LABELS command selects labels, around the label list.
READERS = {
    'TS.MGET': (['TS.MGET', 'SELECTED_LABELS'], ['FILTER', 'g=1']),
    'TS.MRANGE': (['TS.MRANGE', '-', '+', 'SELECTED_LABELS'], ['FILTER', 'g=1']),
    'TS.MREVRANGE': (['TS.MREVRANGE', '-', '+', 'SELECTED_LABELS'], ['FILTER', 'g=1']),
}

# Binary keys and labels: NUL plus a non-UTF-8 byte. Each pair shares its prefix up to the
# NUL, so code that handles them as C strings sees them as equal. The series under test gets
# a binary value under a plain name and a plain value under a binary name; its sibling gets
# the other member of each pair.
K1, K2, KD = b'{a}k\x00\xff1', b'{a}k\x00\xff2', b'{a}d\x00\xff1'
LN, LN2 = b'n\x00\xffa', b'n\x00\xffb'
LV, LV2 = b'v\x00\xffa', b'v\x00\xffb'
LABELS1 = [[b'n', LV], [LN, b'w']]
LABELS2 = [[b'n', LV2], [LN2, b'w']]

# Same option keywords per command, used by the rules below.
_OPTIONS = {
    'TS.CREATE': 'RETENTION ENCODING CHUNK_SIZE DUPLICATE_POLICY LABELS',
    'TS.ALTER': 'RETENTION CHUNK_SIZE DUPLICATE_POLICY LABELS',
    'TS.ADD': 'RETENTION ENCODING CHUNK_SIZE ON_DUPLICATE LABELS',
    'TS.INCRBY': 'TIMESTAMP RETENTION ENCODING CHUNK_SIZE DUPLICATE_POLICY IGNORE LABELS',
    'TS.DECRBY': 'TIMESTAMP RETENTION ENCODING CHUNK_SIZE DUPLICATE_POLICY IGNORE LABELS',
    'TS.RANGE': 'LATEST FILTER_BY_TS FILTER_BY_VALUE COUNT ALIGN BUCKETTIMESTAMP EMPTY',
    'TS.REVRANGE': 'LATEST FILTER_BY_TS FILTER_BY_VALUE COUNT ALIGN BUCKETTIMESTAMP EMPTY',
    'TS.NRANGE': 'LATEST FILTER_BY_TS FILTER_BY_VALUE COUNT ALIGN BUCKETTIMESTAMP EMPTY',
    'TS.NREVRANGE': 'LATEST FILTER_BY_TS FILTER_BY_VALUE COUNT ALIGN BUCKETTIMESTAMP EMPTY',
    'TS.MRANGE': 'LATEST FILTER_BY_TS FILTER_BY_VALUE WITHLABELS SELECTED_LABELS COUNT ALIGN BUCKETTIMESTAMP EMPTY '
                 'EXCLUDEEMPTY',
    'TS.MREVRANGE': 'LATEST FILTER_BY_TS FILTER_BY_VALUE WITHLABELS SELECTED_LABELS COUNT ALIGN BUCKETTIMESTAMP EMPTY '
                    'EXCLUDEEMPTY',
    'TS.MGET': 'LATEST WITHLABELS SELECTED_LABELS',
    'TS.INFO': 'DEBUG',
}
_RANGES = 'TS.DEL TS.RANGE TS.REVRANGE TS.NRANGE TS.NREVRANGE TS.MRANGE TS.MREVRANGE'


def _alt(words):
    return '(' + '|'.join(re.escape(w) for w in words.split()) + ')'


# (regex over the failure id, reason). Every failure must match a rule, and every rule must
# match a failure: a rule that matches nothing is fixed and must be deleted. The rules list
# commands and keywords explicitly, so a new command or keyword with the same bug still fails.
KNOWN_FAILURES = [
    (rf"variant: {_alt(_RANGES)} [-+]( after (?!BUCKETTIMESTAMP)\S+)? -> '[-+]\\x00x' accepted",
     'MOD-21749: NUL-suffixed - and + range bounds'),
    (r"variant: TS\.(CREATE|ADD|INCRBY|DECRBY) (UN)?COMPRESSED -> '(UN)?COMPRESSED\\x00x' accepted wrote",
     'MOD-21749: NUL-suffixed ENCODING value'),
    (r'label: TS\.(CREATE|ALTER|ADD|INCRBY|DECRBY) LABELS ', 'MOD-21792: a label named like an option sets that option'),
    (r'label: TS\.(MGET|MRANGE|MREVRANGE) SELECTED_LABELS ', 'MOD-21746: SELECTED_LABELS stops at any QUERY_TOKENS word'),
    (r'binary: TS\.(CREATE|ALTER|ADD|INCRBY|DECRBY) then TS\.(QUERYINDEX|MGET|MRANGE|MREVRANGE|QUERYLABELS) ',
     'MOD-21793: the label index and filter parsing truncate at NUL'),
    (r'drop: TS\.(CREATE|ALTER|ADD|INCRBY|DECRBY) (g after LABELS|\d after g) accepted wrote$',
     'MOD-21745: an incomplete label pair is dropped'),
    # A dropped keyword leaves its value behind as an unknown token.
    *((rf"{prefix} {re.escape(cmd)} {_alt(kws)} {tail} accepted", 'MOD-22013: unknown or misspelled tokens are ignored')
      for prefix, tail in (('variant:', "-> '[^']*'"), ('drop:', r'after \S+'))
      for cmd, kws in _OPTIONS.items() if cmd != 'TS.INFO' or prefix == 'variant:'),  # DEBUG is a flag: no drop
    (r"variant: TS\.ADD (BLOCK|FIRST|LAST|MIN|MAX|SUM) -> '[^']*' accepted wrote",
     'MOD-22012: TS.ADD ignores an invalid ON_DUPLICATE policy when it creates the series'),
    (r'drop: TS\.ADD (BLOCK|FIRST|LAST|MIN|MAX|SUM) after ON_DUPLICATE accepted wrote$',
     'MOD-22012: TS.ADD ignores ON_DUPLICATE without a policy when it creates the series'),
    (r'invalid: TS\.RANGE \{a\}s - \+ (BUCKETTIMESTAMP -|EMPTY) accepted$',
     'MOD-22015: BUCKETTIMESTAMP and EMPTY without AGGREGATION are ignored, ALIGN is rejected'),
    # No ticket of their own yet; the shared argument parser (MOD-21794 item 2) fixes them.
    (rf"variant: {_alt(_RANGES)} 20 -> '20\\x00x' accepted", 'MOD-21794: a bad FILTER_BY_TS value ends the list and is ignored'),
    (r"variant: TS\.[MN]?(REV)?RANGE ([-+] after BUCKETTIMESTAMP|start|end|mid|~) -> '([-+]|start|end|mid|~)\\x00x'"
     r" accepted", 'MOD-21794: NUL-suffixed BUCKETTIMESTAMP value'),
    (r"variant: TS\.QUERYLABELS (LABELS|VALUES) -> '(LABELS|VALUES)\\x00x' accepted",
     'MOD-21794: NUL-suffixed QUERYLABELS subcommand'),
]


def _variants(token):
    if isinstance(token, (int, float)):
        return [f'{token}\x00x']
    if isinstance(token, str) and token.upper() in KEYWORDS:
        last = 'Y' if token[-1] in 'Xx' else 'X'
        out = [token[:-1] + last, token[:-1], token + 'X', '', token + '\x00x']
        return [v for i, v in enumerate(out) if v != token and v not in out[:i]]
    return []


def _is_key(token):
    return isinstance(token, (str, bytes)) and token[:3] in ('{a}', b'{a}')


def _keys(cmds):
    return sorted({t for c in cmds for t in c if _is_key(t)})


# Drops that leave a valid command: the optional alignTimestamp, one FILTER_BY_TS timestamp,
# and FILTER_BY_VALUE, whose two numbers then join the FILTER_BY_TS list.
VALID_DROPS = re.compile(r'TS\.CREATERULE 0 after 10$|TS\.[MN]?(REV)?RANGE (10 after FILTER_BY_TS|20 after 10'
                         r'|FILTER_BY_VALUE after 20)$')


def _drops(argv):
    # Each token after the last key, other than an optional flag, left out in turn. Tokens up
    # to the last key stay, so every command still names only {a} keys and runs the same way
    # on a cluster.
    flags = _flags(argv[0])
    first = max([i for i, t in enumerate(argv) if _is_key(t)], default=0) + 1
    for pos in range(first, len(argv)):
        what = f'{argv[pos]} after {argv[pos - 1]}'
        flag = isinstance(argv[pos], str) and argv[pos].upper() in flags
        if not flag and not VALID_DROPS.match(f'{argv[0]} {what}'):
            yield what, argv[:pos] + argv[pos + 1:]


def _outcome(err, changed):
    return (' accepted' if not err else '') + (' wrote' if changed else '')


class testGeneratedArgs:
    def __init__(self):
        self.env = Env(decodeResponses=False)
        conn = self.env.getClusterConnectionIfNeeded()
        # Everything goes to the shard that owns {a}; multi-series commands fan out from there.
        if isinstance(conn, redis.RedisCluster):
            conn = conn.get_redis_connection(conn.get_node_from_key('{a}'))
        self.conn = conn

    def _run(self, argv):
        try:
            reply = self.conn.execute_command(*argv)
        except redis.ResponseError as e:
            return True, e
        # TS.MADD reports a rejected sample inside its reply array.
        return isinstance(reply, list) and any(isinstance(r, redis.ResponseError) for r in reply), reply

    def _reset(self, setup):
        self.env.flush()
        for cmd in setup:
            self.conn.execute_command(*cmd)

    def _snapshot(self, keys):
        return [self.conn.execute_command('DUMP', k) for k in keys]

    def _info(self, key):
        reply = self.conn.execute_command('TS.INFO', key)
        return dict(zip(reply[::2], reply[1::2]))

    def _check(self, failures, prefix):
        rules = [(re.compile(p), why) for p, why in KNOWN_FAILURES if p.startswith(prefix)]
        new = sorted(f for f in failures if not any(r.match(f) for r, _ in rules))
        fixed = sorted(f'{why}: {r.pattern}' for r, why in rules if not any(r.match(f) for f in failures))
        self.env.assertEqual(new, [], message='new failures: fix the bug, or add a KNOWN_FAILURES rule with its ticket')
        self.env.assertEqual(fixed, [], message='KNOWN_FAILURES rules that match nothing: delete them')

    def test_examples_cover_commands_json(self):
        for setup, argv in EXAMPLES:
            self.env.assertContains(argv[0], COMMANDS)
        missing = []
        for cmd in COMMANDS:
            used = {str(t).upper() for _, argv in EXAMPLES if argv[0] == cmd for t in argv}
            missing += [f'{cmd} {kw}' for kw in sorted(_keywords(cmd) - used)] if used else [cmd]
        self.env.assertEqual(missing, [], message='commands.json entries without an example in EXAMPLES')
        self.env.assertEqual(sorted(MINIMAL), LABEL_WRITERS)
        self.env.assertEqual(sorted(READERS), LABEL_READERS)

    def _mutations(self, prefix, mutate):
        # Run every mutation of every example. Each must return an error and leave the keyspace unchanged.
        failures = set()
        for setup, argv in EXAMPLES:
            self._reset(setup)
            err, reply = self._run(argv)
            if err and 'unknown command' in str(reply).lower():
                continue  # not in this server build
            self.env.assertFalse(err, message=f'example failed: {argv}: {reply}')
            keys = _keys(setup + [argv])
            self._reset(setup)
            before = self._snapshot(keys)
            for what, bad in mutate(argv):
                err, reply = self._run(bad)
                changed = self._snapshot(keys) != before
                if not err or changed:
                    failures.add(f'{prefix} {argv[0]} {what}' + _outcome(err, changed))
                if changed:
                    self._reset(setup)
        self._check(failures, prefix)

    def test_keyword_variants(self):
        # A token that appears twice (TS.RANGE - ... BUCKETTIMESTAMP -) is named with the token before it.
        def variants(argv):
            for pos, token in enumerate(argv[1:], 1):
                where = f'{token} after {argv[pos - 1]}' if argv.count(token) > 1 else token
                for bad in _variants(token):
                    yield f'{where} -> {bad!r}', argv[:pos] + [bad] + argv[pos + 1:]
        self._mutations('variant:', variants)

    def test_dropped_tokens(self):
        self._mutations('drop:', _drops)

    def test_invalid_commands(self):
        failures = set()
        for setup, argv in INVALID:
            keys = _keys(setup + [argv])
            self._reset(setup)
            before = self._snapshot(keys)
            err, reply = self._run(argv)
            changed = self._snapshot(keys) != before
            if not err or changed:
                failures.add(f'invalid: {" ".join(map(str, argv))}' + _outcome(err, changed))
        self._check(failures, 'invalid:')

    def test_keywords_as_labels(self):
        failures = set()
        for writer in LABEL_WRITERS:
            setup, argv = MINIMAL[writer]
            self._reset(setup)
            self.conn.execute_command(*argv)
            control = {k: v for k, v in self._info(N).items() if k not in (b'labels', b'memoryUsage')}
            for kw in KEYWORDS:
                for labels in ([kw, '5'], ['x', kw, 'y', '5']):
                    case = f'label: {writer} LABELS {" ".join(labels)}'
                    self._reset(setup)
                    err, reply = self._run(argv + ['LABELS'] + labels)
                    if err:
                        failures.add(f'{case} rejected')
                        continue
                    info = self._info(N)
                    pairs = [[n.encode(), v.encode()] for n, v in zip(labels[::2], labels[1::2])]
                    if info[b'labels'] != pairs:
                        failures.add(f'{case} stored {info[b"labels"]}')
                    if {k: v for k, v in info.items() if k not in (b'labels', b'memoryUsage')} != control:
                        failures.add(f'{case} changed the series configuration')
                    for name, value in pairs:
                        if self.conn.execute_command('TS.QUERYINDEX', name + b'=' + value) != [N.encode()]:
                            failures.add(f'{case} not indexed')
        for reader, (head, tail) in READERS.items():
            for kw in sorted(set(KEYWORDS) - _followers(reader, 'labels')):
                self._reset([])
                err, _ = self._run(['TS.CREATE', N, 'LABELS', 'g', '1', kw, '5'])
                if err:
                    continue  # the writer half reports it
                stored = dict(map(tuple, self._info(N)[b'labels'])).get(kw.encode())
                err, reply = self._run(head + [kw] + tail)
                if err or not reply or reply[0][1] != [[kw.encode(), stored]]:
                    failures.add(f'label: {reader} SELECTED_LABELS {kw} -> {reply}')
        self._check(failures, 'label:')

    def _binary_checks(self, key):
        by_value, by_name = b'n=' + LV, LN + b'=w'
        rows = lambda reply: reply if isinstance(reply, Exception) else [r[:2] for r in reply]
        run = lambda *argv: self._run(argv)[1]
        yield 'TS.INFO labels', self._info(key)[b'labels'], LABELS1
        yield 'TS.QUERYINDEX by value', run('TS.QUERYINDEX', by_value), [key]
        yield 'TS.QUERYINDEX by name', run('TS.QUERYINDEX', by_name), [key]
        yield 'TS.QUERYINDEX by prefix', run('TS.QUERYINDEX', 'n=v'), []
        for cmd, head in (('TS.MGET', ['TS.MGET']), ('TS.MRANGE', ['TS.MRANGE', '-', '+']),
                          ('TS.MREVRANGE', ['TS.MREVRANGE', '-', '+'])):
            yield f'{cmd} WITHLABELS', rows(run(*head, 'WITHLABELS', 'FILTER', by_value)), [[key, LABELS1]]
            yield (f'{cmd} SELECTED_LABELS', rows(run(*head, 'SELECTED_LABELS', LN, 'FILTER', by_value)),
                   [[key, [[LN, b'w']]]])
        yield ('TS.MRANGE GROUPBY', rows(run('TS.MRANGE', '-', '+', 'WITHLABELS', 'FILTER', by_value, 'GROUPBY', 'n',
                                             'REDUCE', 'max')),
               [[by_value, [[b'n', LV], [b'__reducer__', b'max'], [b'__source__', key]]]])
        labels = run('TS.QUERYLABELS', 'LABELS', 'FILTER', by_value)
        yield 'TS.QUERYLABELS LABELS', labels if isinstance(labels, Exception) else sorted(labels), sorted([b'n', LN])
        yield 'TS.QUERYLABELS VALUES', run('TS.QUERYLABELS', 'VALUES', LN, 'FILTER', by_value), [b'w']

    def test_binary_data(self):
        failures = set()
        observed = {'TS.INFO', 'TS.QUERYINDEX', 'TS.MGET', 'TS.MRANGE', 'TS.MREVRANGE', 'TS.QUERYLABELS'}
        self.env.assertEqual(sorted(set(FILTER_COMMANDS) - observed), [], message='filter command not checked')
        sibling = ['TS.CREATE', K2, 'LABELS', *(t for pair in LABELS2 for t in pair)]
        for writer in LABEL_WRITERS:
            setup, argv = MINIMAL[writer]
            swap = lambda cmd: [K1 if t == N else t for t in cmd]
            self._reset([sibling] + [swap(c) for c in setup])
            err, reply = self._run(swap(argv) + ['LABELS', *(t for pair in LABELS1 for t in pair)])
            if err:
                failures.add(f'binary: {writer} rejected: {reply}')
                continue
            for check, actual, expected in self._binary_checks(K1):
                if actual != expected:
                    failures.add(f'binary: {writer} then {check} -> {actual!r}')
        self._reset([['TS.CREATE', K1], ['TS.CREATE', KD], ['TS.CREATERULE', K1, KD, 'AGGREGATION', 'avg', 10]])
        if [r[0] for r in self._info(K1)[b'rules']] != [KD]:
            failures.add(f'binary: TS.INFO rules -> {self._info(K1)[b"rules"]!r}')
        if self._info(KD)[b'sourceKey'] != K1:
            failures.add(f'binary: TS.INFO sourceKey -> {self._info(KD)[b"sourceKey"]!r}')
        self._check(failures, 'binary:')
