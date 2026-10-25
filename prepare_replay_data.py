"""Prepare an immutable replay generation and atomically publish current.json."""
import argparse
import json
from pathlib import Path
import re
import shutil
import sqlite3
import uuid

from prepare_replay_copy import prepare
from build_replay_checkpoints import build_checkpoints
from replay_data import CHECKPOINT_VERSION, _load_checkpoint


def prepare_bundle(source, output, interval=60):
    if interval <= 0:
        raise ValueError('interval must be positive')
    source, root = Path(source).resolve(), Path(output).resolve()
    if not re.fullmatch(r'[0-9a-f]{32}', source.stem):
        raise ValueError('source filename must be a 32-character archive ID')
    root.mkdir(parents=True, exist_ok=True)
    generation = root / ('generation-' + uuid.uuid4().hex)
    generation.mkdir()
    pointer_tmp = root / (generation.name + '.json.tmp')
    try:
        recordings, checkpoints = generation / 'recordings', generation / 'checkpoints'
        print('Preparing query copy...', flush=True)
        copy = prepare(source, recordings)
        print('Building checkpoints...', flush=True)
        build_checkpoints(copy, checkpoints, interval_ns=interval * 10**9)
        db = sqlite3.connect(copy.as_uri() + '?mode=ro', uri=True)
        try:
            metadata = {k: json.loads(v) for k, v in db.execute('SELECT key,value FROM metadata')}
            if metadata['hello']['session_id'] != source.stem:
                raise ValueError('archive identity mismatch')
            # Verify each generated sidecar through the same loader used by requests.
            for path in checkpoints.glob('*.json'):
                doc = json.loads(path.read_text(encoding='utf-8'))
                last = max(int(cp['last_received_ns']) for cp in doc['checkpoints'])
                if (doc['checkpoint_version'] != CHECKPOINT_VERSION or
                        _load_checkpoint(checkpoints, source.stem, metadata['copy_created_at'],
                                         path.stem, last + 1) is None):
                    raise ValueError('checkpoint validation failed: ' + path.name)
        finally:
            db.close()
        manifest = dict(generation=generation.name, copy_created_at=metadata['copy_created_at'],
                        archive_id=source.stem, interval_seconds=interval)
        (generation / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
        pointer_tmp.write_text(json.dumps(manifest), encoding='utf-8')
        pointer_tmp.replace(root / 'current.json')
        print('Published ' + generation.name, flush=True)
        return manifest
    except BaseException:
        pointer_tmp.unlink(missing_ok=True)
        shutil.rmtree(generation)
        raise


def resolve_bundle(output):
    root = Path(output).resolve()
    manifest = json.loads((root / 'current.json').read_text(encoding='utf-8'))
    name = manifest['generation']
    if not re.fullmatch(r'generation-[0-9a-f]{32}', name):
        raise ValueError('invalid generation')
    generation = root / name
    if not (generation / 'manifest.json').is_file():
        raise ValueError('incomplete generation')
    return generation / 'recordings', generation / 'checkpoints'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--interval', type=int, default=60)
    args = parser.parse_args()
    prepare_bundle(args.source, args.output, args.interval)


if __name__ == '__main__':
    main()
