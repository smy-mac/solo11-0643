"""Command-line interface for local lexicon files and non-seekable input."""
import argparse
import json
import os
import re
import signal
import sys
import time

from .core import DEPTH, LexiconError, PackLoader
from .files import open_input, publish, summary
from .suffix import SuffixQuery


def _hex(text):
    if len(text) > DEPTH * 2 or len(text) % 2 or re.fullmatch('[0-9a-fA-F]*', text) is None:
        raise LexiconError('hex')
    return bytes.fromhex(text)


def _integer(text, category):
    if len(text) > 10 or re.fullmatch('[0-9]+', text) is None:
        raise LexiconError(category)
    return int(text)


def _row(pair):
    word, payload = pair
    return {'word': word.hex(), 'payload': payload}


def _test_barrier():
    print('test-barrier: staged, verified, synced', file=sys.stderr, flush=True)
    time.sleep(15)
    raise LexiconError('test-barrier-timeout')


def _deadline(_signal, _frame):
    raise LexiconError('deadline')


# Typed command names (including compatibility aliases) normalize to the
# canonical mode used by the dispatch and publication layer.
MODE_ALIASES = {
    'encode': 'encode',
    'decode': 'decode',
    'reverse': 'reverse',
    'reverse-pack': 'reverse',
    'reverse-encode': 'reverse',
    'reverse-keys': 'reverse',
    'suffix-pack': 'reverse',
    'make-suffix': 'reverse',
    'suffix-build': 'reverse',
    'verify': 'verify',
    'lookup': 'lookup',
    'prefix': 'prefix',
    'select': 'select',
    'suffix': 'suffix',
    'suffix-query': 'suffix',
    'query-suffix': 'suffix',
}

_PRODUCTION_MODES = ('encode', 'decode', 'reverse')


def build_parser():
    parser = argparse.ArgumentParser(prog='minimal_lexicon_dag')
    commands = parser.add_subparsers(dest='mode', required=True)
    aliases = {
        'reverse': ('reverse-pack', 'reverse-encode', 'reverse-keys',
                    'suffix-pack', 'make-suffix', 'suffix-build'),
        'suffix': ('suffix-query', 'query-suffix'),
    }
    for name in ('encode', 'decode', 'reverse', 'verify', 'lookup',
                 'prefix', 'select', 'suffix'):
        sub = commands.add_parser(name, aliases=aliases.get(name, ()))
        sub.add_argument('input')
        if name in _PRODUCTION_MODES:
            sub.add_argument('-o', '--output', required=True)
        if name in ('lookup', 'prefix'):
            sub.add_argument('hex')
        if name == 'prefix':
            sub.add_argument('--limit', required=True)
        if name == 'suffix':
            # Query form: `suffix ARTIFACT HEX [--limit N]`.  With `-o` the
            # same command is the production entry (`suffix SOURCE -o OUT`),
            # which is why HEX is optional and OUTPUT is accepted here too.
            sub.add_argument('hex', nargs='?', default='')
            sub.add_argument('--limit', default='1024')
            sub.add_argument('-o', '--output', default=None,
                             help='produce the reversed-key artifact instead of querying')
        if name == 'select':
            sub.add_argument('index')
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    mode = MODE_ALIASES.get(args.mode, args.mode)
    signal.signal(signal.SIGALRM, _deadline)
    signal.setitimer(signal.ITIMER_REAL, 90)
    try:
        with open_input(args.input, sys.stdin.buffer) as source:
            if mode in _PRODUCTION_MODES:
                hook = _test_barrier if os.environ.get('MLD_TEST_BARRIER') == '1' else None
                result = publish(mode, source, args.output, before_replace=hook)
            elif mode == 'suffix' and getattr(args, 'output', None):
                # Dual-use production form: `suffix SOURCE_MLD -o TARGET`.
                hook = _test_barrier if os.environ.get('MLD_TEST_BARRIER') == '1' else None
                result = publish('reverse', source, args.output, before_replace=hook)
            elif mode == 'suffix':
                query = SuffixQuery.open(source)
                limit = _integer(args.limit, 'limit')
                records, more = query.suffix(_hex(args.hex), limit)
                result = {'records': [_row(row) for row in records], 'more': more}
            else:
                graph = PackLoader().read(source)
                if mode == 'verify':
                    result = summary(graph)
                elif mode == 'lookup':
                    payload = graph.lookup(_hex(args.hex))
                    result = {'found': payload is not None}
                    if payload is not None:
                        result['payload'] = payload
                elif mode == 'prefix':
                    rows, more = graph.prefix(_hex(args.hex), _integer(args.limit, 'limit'))
                    result = {'records': [_row(row) for row in rows], 'more': more}
                else:
                    result = _row(graph.select(_integer(args.index, 'index')))
        print(json.dumps(result), flush=True)
        return 0
    except LexiconError as exc:
        print(json.dumps({'error': exc.category, 'offset': exc.offset}), file=sys.stderr)
        return 1
    except OSError as exc:
        print(json.dumps({'error': 'io', 'errno': exc.errno}), file=sys.stderr)
        return 1
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


if __name__ == '__main__':
    sys.exit(main())
