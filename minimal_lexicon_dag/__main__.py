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


def main():
    parser = argparse.ArgumentParser(prog='minimal_lexicon_dag')
    commands = parser.add_subparsers(dest='mode', required=True)
    for name in ('encode', 'decode', 'verify', 'lookup', 'prefix', 'select', 'handoff', 'receive'):
        sub = commands.add_parser(name)
        sub.add_argument('input')
        if name in ('encode', 'decode', 'handoff', 'receive'):
            sub.add_argument('-o', '--output', required=True)
        if name in ('lookup', 'prefix'):
            sub.add_argument('hex')
        if name == 'prefix':
            sub.add_argument('--limit', required=True)
        if name == 'select':
            sub.add_argument('index')
    args = parser.parse_args()
    signal.signal(signal.SIGALRM, _deadline)
    signal.setitimer(signal.ITIMER_REAL, 90)
    try:
        with open_input(args.input, sys.stdin.buffer) as source:
            if args.mode in ('encode', 'decode', 'handoff', 'receive'):
                hook = _test_barrier if os.environ.get('MLD_TEST_BARRIER') == '1' else None
                result = publish(args.mode, source, args.output, before_replace=hook)
            else:
                graph = PackLoader().read(source)
                if args.mode == 'verify':
                    result = summary(graph)
                elif args.mode == 'lookup':
                    payload = graph.lookup(_hex(args.hex))
                    result = {'found': payload is not None}
                    if payload is not None:
                        result['payload'] = payload
                elif args.mode == 'prefix':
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
