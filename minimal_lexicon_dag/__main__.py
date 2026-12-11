"""Command-line interface for local lexicon files and non-seekable input."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import sys
import time

from .core import DEPTH, LexiconError, PackLoader
from .files import open_input, publish, summary
from .release import (
    DirectoryShardOpener,
    FetchMeter,
    ReleaseView,
    load_catalog,
    produce_release,
    verify_release,
)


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


def _add_catalog_command(sub, name, with_query=False):
    command = sub.add_parser(name)
    command.add_argument('catalog')
    if with_query == 'hex':
        command.add_argument('hex')
    elif with_query == 'index':
        command.add_argument('index')
    return command


def _run_release_command(args):
    if args.mode == 'release-produce':
        with open_input(args.input, sys.stdin.buffer) as source:
            report = produce_release(source, args.output)
        print(json.dumps(report), flush=True)
        return 0

    catalog_path = Path(args.catalog)
    catalog = load_catalog(catalog_path.read_bytes())
    opener = DirectoryShardOpener(catalog_path.parent)

    if args.mode == 'release-info':
        print(json.dumps({
            'catalog': str(catalog_path),
            'catalog_sha256': hashlib.sha256(catalog_path.read_bytes()).hexdigest(),
            'catalog_trailer_sha256': catalog.digest,
            'total_words': catalog.total_words,
            'source_bytes': catalog.source_length,
            'source_sha256': catalog.source_sha256.hex(),
            'shards': [{
                'id': e.shard_id, 'name': e.name, 'bytes': e.length,
                'sha256': e.sha256.hex(), 'start': e.start, 'count': e.count,
                'first': e.first.hex(), 'last': e.last.hex(),
            } for e in catalog.entries],
        }), flush=True)
        return 0

    if args.mode == 'release-verify':
        result = verify_release(catalog, opener)
        print(json.dumps({
            'verified': True, 'catalog': str(catalog_path),
            'words': catalog.total_words, 'shards': len(catalog.entries),
            'source_sha256': catalog.source_sha256.hex(),
            'restored_bytes': len(result['mlr']),
        }), flush=True)
        return 0

    # Query commands bind a fresh meter only so the CLI can report the read
    # envelope; the library enforces the same limits regardless.
    meter = FetchMeter()
    view = ReleaseView(catalog, opener)
    if args.mode == 'release-lookup':
        outcome = view.lookup(_hex(args.hex), meter)
        payload = outcome.to_dict()
        payload['read_bytes'] = meter.bytes_read
        payload['max_read_request'] = meter.max_request
        print(json.dumps(payload), flush=True)
        return 4 if outcome.unavailable else 0

    if args.mode == 'release-select':
        outcome = view.select(_integer(args.index, 'index'), meter)
        payload = outcome.to_dict()
        payload['read_bytes'] = meter.bytes_read
        payload['max_read_request'] = meter.max_request
        print(json.dumps(payload), flush=True)
        return 4 if outcome.unavailable else 0

    raise LexiconError('mode')


def main():
    parser = argparse.ArgumentParser(prog='minimal_lexicon_dag')
    commands = parser.add_subparsers(dest='mode', required=True)
    for name in ('encode', 'decode', 'verify', 'lookup', 'prefix', 'select'):
        sub = commands.add_parser(name)
        sub.add_argument('input')
        if name in ('encode', 'decode'):
            sub.add_argument('-o', '--output', required=True)
        if name in ('lookup', 'prefix'):
            sub.add_argument('hex')
        if name == 'prefix':
            sub.add_argument('--limit', required=True)
        if name == 'select':
            sub.add_argument('index')

    produce = commands.add_parser('release-produce')
    produce.add_argument('input')
    produce.add_argument('-o', '--output', required=True)
    _add_catalog_command(commands, 'release-info')
    _add_catalog_command(commands, 'release-verify')
    _add_catalog_command(commands, 'release-lookup', 'hex')
    _add_catalog_command(commands, 'release-select', 'index')

    args = parser.parse_args()
    signal.signal(signal.SIGALRM, _deadline)
    signal.setitimer(signal.ITIMER_REAL, 90)
    try:
        if args.mode.startswith('release-'):
            return _run_release_command(args)
        with open_input(args.input, sys.stdin.buffer) as source:
            if args.mode in ('encode', 'decode'):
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
