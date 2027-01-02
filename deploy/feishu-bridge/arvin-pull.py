"""Pull the three Obsidian streams over SSH, leaving existing notes and annotations intact."""

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import tempfile

NOTE_NAME = re.compile(r'\d{4}-\d{2}-\d{2}-(cognition|papers|github)-[0-9a-f]{10}\.md')
REMOTE = """
import json, pathlib, re, sys
directory = pathlib.Path(sys.argv[1]).expanduser()
seen = set(json.loads(input()))
pattern = re.compile(sys.argv[2])
for path in sorted(directory.iterdir()):
    if path.name in seen or not pattern.fullmatch(path.name):
        continue
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 1000000:
        continue
    print(json.dumps([path.name, path.read_text(encoding='utf-8')]))
"""


def receive(host, remote, seen):
    command = ['ssh', '-oBatchMode=yes', '-oConnectTimeout=10', '-oForwardAgent=no',
               '-oClearAllForwardings=yes', '-oRequestTTY=no', '--', host,
               shlex.join(['python3', '-c', REMOTE, remote, NOTE_NAME.pattern])]
    result = subprocess.run(command, input=json.dumps(sorted(seen)) + '\n', text=True,
                            stdout=subprocess.PIPE, timeout=90, check=True)
    for line in result.stdout.splitlines():
        yield json.loads(line)


def put_note(directory, name, content):
    match = NOTE_NAME.fullmatch(name)
    if not match or not content.startswith('---\n') or '\n---\n' not in content[4:]:
        raise ValueError('Unexpected ArvinBrain note')
    header = content.split('\n---\n', 1)[0].splitlines()
    if 'stream: ' + json.dumps(match.group(1)) not in header or 'ai: true' not in header:
        raise ValueError('Stream does not match the note')
    target = directory / name
    with tempfile.NamedTemporaryFile(dir=directory, mode='w', encoding='utf-8',
                                     suffix='.tmp', delete=False) as tmp:
        tmp.write(content)
    try:
        # Publish atomically without replacing a note, even if the vault changed during transfer.
        os.link(tmp.name, target)
        return True
    except FileExistsError:
        return False
    finally:
        Path(tmp.name).unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', required=True)
    parser.add_argument('--remote', required=True, help='Remote ArvinBrain notes directory')
    parser.add_argument('--vault', type=Path, required=True)
    parser.add_argument('--state', type=Path, required=True)
    args = parser.parse_args()
    folder = args.vault / 'feeds'
    if not folder.is_dir() or folder.is_symlink() or not (args.vault / '.obsidian').is_dir():
        raise ValueError('Expected an existing vault with a local feeds directory')
    seen = set(args.state.read_text().splitlines()) if args.state.exists() else set()
    imported = 0
    for name, content in receive(args.host, args.remote, seen):
        if name in seen:
            continue
        imported += put_note(folder, name, content)
        with args.state.open('a', encoding='utf-8') as ledger:
            ledger.write(name + '\n')
        seen.add(name)
    if imported:
        print('ArvinBrain notes added:', imported)


if __name__ == '__main__':
    main()
