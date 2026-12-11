"""Cooperative publication of validated files in a caller-controlled directory."""
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import os
import stat

from .core import BLOCK, LexiconError, PackLoader, RawBuilder
from .handoff import HandoffLoader, HandoffPacker

HANDOFF_MODES = ('handoff', 'receive')


@contextmanager
def open_input(path, stdin):
    if path == '-':
        yield stdin
        return
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise LexiconError('input-type')
        yield stream


def _identity(info):
    return info.st_dev, info.st_ino


def _stamp(info):
    return _identity(info), info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _stat(name, parent):
    try:
        return os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return None


def _private(info):
    return (stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and
            info.st_nlink == 1 and stat.S_IMODE(info.st_mode) == 0o600)


def _target(name, parent, source_info):
    info = _stat(name, parent)
    if info is not None:
        if not stat.S_ISREG(info.st_mode):
            raise LexiconError('target-type')
        if _identity(info) == _identity(source_info):
            raise LexiconError('same-file')


def publish(mode, source, output, chunk_size=BLOCK, before_replace=None):
    """Transcode a stable source stream into a validated, atomic local output."""
    if mode not in ('encode', 'decode') + HANDOFF_MODES:
        raise LexiconError('mode')
    directory, name = os.path.split(os.fspath(output))
    if name in ('', '.', '..') or name.startswith('.mld-'):
        raise LexiconError('target-name')
    tag = sha256(os.fsencode(name)).hexdigest()
    lock_name, temp_name = f'.mld-{tag}.lock', f'.mld-{tag}.stage'
    source_fd = source.fileno()
    source_info = os.fstat(source_fd)
    parent = os.open(directory or '.', os.O_RDONLY | os.O_DIRECTORY)
    try:
        lock = os.open(lock_name, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
                       0o600, dir_fd=parent)
        try:
            if not _private(os.fstat(lock)):
                raise LexiconError('lock-type')
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise LexiconError('busy') from exc
            _target(name, parent, source_info)
            stale = _stat(temp_name, parent)
            if stale is not None:
                if not _private(stale) or _identity(stale) == _identity(source_info):
                    raise LexiconError('stage-type')
                os.unlink(temp_name, dir_fd=parent)
            return _publish_locked(mode, source, source_info, parent, name, temp_name,
                                   chunk_size, before_replace)
        finally:
            os.close(lock)
    finally:
        os.close(parent)


class _DigestSink:
    def __init__(self):
        self.digest = sha256()
        self.length = 0

    def write(self, data):
        self.digest.update(data)
        self.length += len(data)
        return len(data)


def _publish_locked(mode, source, source_info, parent, name, temp_name, chunk_size, hook):
    fd = os.open(temp_name, os.O_RDWR | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                 0o600, dir_fd=parent)
    replaced = False
    try:
        with os.fdopen(fd, 'w+b') as stage:
            if mode == 'encode':
                builder = RawBuilder(stage.write)
                built = builder.read(source, chunk_size)
                stage.flush()
                stage.seek(0)
                restored = _DigestSink()
                graph = PackLoader(restored.write).read(stage, chunk_size)
                if (restored.digest.digest() != builder.input_hash.digest() or
                        restored.length != builder.offset or graph.count != built.count):
                    raise LexiconError('stage-verification')
                digest = graph.digest
            elif mode == 'decode':
                loader = PackLoader(stage.write)
                graph = loader.read(source, chunk_size)
                stage.flush()
                stage.seek(0)
                verifier = RawBuilder()
                rebuilt = verifier.read(stage, chunk_size)
                length, digest = loader.restoration
                if (verifier.offset, verifier.input_hash.hexdigest(), rebuilt.count) != (length, digest, graph.count):
                    raise LexiconError('stage-verification')
            elif mode == 'handoff':
                packer = HandoffPacker(stage.write)
                packed = packer.read(source, chunk_size)
                stage.flush()
                stage.seek(0)
                restored = _DigestSink()
                received = HandoffLoader(restored.write).read(stage, chunk_size)
                if (restored.digest.digest() != packer.input_hash.digest() or
                        restored.length != packer.offset or
                        received['words'] != packed['words'] or
                        restored.length != received['restored_bytes']):
                    raise LexiconError('stage-verification')
                graph = None
                digest = restored.digest.hexdigest()
            else:  # receive: MLH1 -> MLR1, independently re-checked by re-packing
                loader = HandoffLoader(stage.write)
                received = loader.read(source, chunk_size)
                stage.flush()
                stage.seek(0)
                verifier = HandoffPacker()
                repacked = verifier.read(stage, chunk_size)
                length, digest = loader.restoration
                if (verifier.offset, verifier.input_hash.hexdigest(), repacked['words']) != (
                        length, digest, received['words']):
                    raise LexiconError('stage-verification')
                graph = None
            stage.flush()
            os.fsync(stage.fileno())
        if hook is not None:
            hook()
        if stat.S_ISREG(source_info.st_mode) and _stamp(os.fstat(source.fileno())) != _stamp(source_info):
            raise LexiconError('source-changed')
        _target(name, parent, source_info)
        try:
            os.replace(temp_name, name, src_dir_fd=parent, dst_dir_fd=parent)
            replaced = True
            os.fsync(parent)
        except (OSError, LexiconError) as exc:
            # An interrupted replace can have completed before Python sees the signal.
            if replaced or _stat(temp_name, parent) is None:
                raise LexiconError('publication-unconfirmed') from exc
            raise
        if graph is not None:
            return summary(graph) | {'output_sha256': digest}
        return {'words': received['words'], 'output_sha256': digest}
    finally:
        if not replaced:
            try:
                os.unlink(temp_name, dir_fd=parent)
            except FileNotFoundError:
                pass


def summary(graph):
    return {'words': graph.count, 'states': len(graph.states), 'edges': graph.edge_count,
            'word_bytes': graph.word_bytes, 'pack_sha256': graph.digest}
