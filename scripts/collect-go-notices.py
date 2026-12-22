#!/usr/bin/env python3
"""Collect original Go module licenses and notices for binary distributions."""
import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
BUNDLE = Path('third_party/go/THIRD_PARTY_NOTICES.txt')
NOTICE_PREFIXES = ('LICENSE', 'LICENCE', 'COPYING', 'NOTICE', 'AUTHORS', 'PATENTS')
SIDECARS = ('./cmd/agentflow', './cmd/agentflow-runner', './cmd/agentflow-gate-mcp')
# The Docker helpers, native Make targets and Tauri sidecars share one bundle.
UNIX_COMMANDS = (*SIDECARS, './cmd/mantis-portal', './cmd/agentflow-mcp', './cmd/loopforge-account')
HUB_COMMANDS = ('./cmd/mantis-hub',)
# Native Unix Make targets also support Go's default cgo build.
RELEASE_TARGETS = (
    ('linux', 'amd64', '0'), ('linux', 'amd64', '1'),
    ('linux', 'arm64', '0'), ('linux', 'arm64', '1'),
    ('darwin', 'amd64', '0'), ('darwin', 'amd64', '1'),
    ('darwin', 'arm64', '0'), ('darwin', 'arm64', '1'),
    ('windows', 'amd64', '0'), ('windows', 'arm64', '0'),
)
JSON_SPACE = re.compile(r'\s*')


class ReviewRequired(Exception):
    pass


@dataclass(frozen=True, order=True)
class ModuleSource:
    path: str
    version: str
    source_path: str
    source_version: str

    def heading(self):
        identity = f'{self.path} {self.version}'
        if (self.path, self.version) != (self.source_path, self.source_version):
            return f'{identity} => {self.source_path} {self.source_version or "(checkout)"}'
        return identity


def list_release_packages(cwd, commands, *, goos, arch, cgo):
    env = {**os.environ, 'GOWORK': 'off', 'GOFLAGS': '', 'GOOS': goos,
           'GOARCH': arch, 'CGO_ENABLED': cgo}
    try:
        raw = subprocess.check_output(
            ['go', 'list', '-mod=readonly', '-deps', '-json=ImportPath,Module,DepOnly,Name', *commands],
            cwd=cwd, env=env, text=True, encoding='utf-8',
        )
    except subprocess.CalledProcessError as error:
        raise ReviewRequired(f'could not resolve {cwd.name} release commands for {goos}/{arch} CGO_ENABLED={cgo}') from error
    decoder = json.JSONDecoder()
    packages = []
    offset = 0
    while (offset := JSON_SPACE.match(raw, offset).end()) < len(raw):
        package, offset = decoder.raw_decode(raw, offset)
        packages.append(package)
    entry_points = {p['ImportPath'].rsplit('/', 1)[-1] for p in packages
                    if p.get('Name') == 'main' and not p.get('DepOnly')}
    if entry_points != {command.rsplit('/', 1)[-1] for command in commands}:
        raise ReviewRequired(f'incomplete {cwd.name} release command inventory for {goos}/{arch} CGO_ENABLED={cgo}')
    return packages


def release_modules(root):
    modules = {}
    for goos, arch, cgo in RELEASE_TARGETS:
        commands = SIDECARS if goos == 'windows' else UNIX_COMMANDS
        for cwd, entry_points in ((root, commands), (root / 'mantis', HUB_COMMANDS)):
            for package in list_release_packages(cwd, entry_points, goos=goos, arch=arch, cgo=cgo):
                module = package.get('Module')
                if not module or module.get('Main'):
                    continue
                source = module.get('Replace') or module
                if not source.get('Dir'):
                    raise ReviewRequired(f'no resolved source directory for {module["Path"]}')
                directory = Path(source['Dir']).resolve()
                source_version = source.get('Version', '')
                source_path = source['Path']
                if not source_version:
                    if source is module or not directory.is_relative_to(root):
                        raise ReviewRequired(f'no verifiable release source for {module["Path"]}')
                    source_path = './' + directory.relative_to(root).as_posix()
                identity = ModuleSource(module['Path'], module['Version'], source_path, source_version)
                modules.setdefault(identity, set()).add(directory)
    if not modules:
        raise ReviewRequired('no dependencies found in the release command inventory')
    return modules


def original_notices(identity, directory):
    files = sorted(p for p in directory.iterdir() if p.is_file() and p.name.upper().startswith(NOTICE_PREFIXES))
    if not files:
        raise ReviewRequired(f'no root license/notice in {identity.heading()}')
    return tuple((notice.name, notice.read_text(encoding='utf-8')) for notice in files)


def render_bundle(modules):
    parts = [
        'Mantis Go dependency license bundle\n'
        'Generated from the release command dependencies of the root and Mantis Hub modules.\n'
        'Retain with binary distributions.\n'
    ]
    for identity, directories in sorted(modules.items()):
        notice_sets = {original_notices(identity, directory) for directory in sorted(directories)}
        if len(notice_sets) != 1:
            raise ReviewRequired(f'conflicting original notices for {identity.heading()}')
        parts.append(f'\n{"=" * 78}\n{identity.heading()}\n')
        for name, contents in notice_sets.pop():
            parts.append(f'\n--- {name} ---\n{contents}')
            if not contents.endswith('\n'):
                parts.append('\n')
    return ''.join(parts)


def collect_notices(root, *, write=False):
    root = root.resolve()
    modules = release_modules(root)
    result = render_bundle(modules)
    target = root / BUNDLE
    if write:
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=target.parent) as staging:
            output = Path(staging) / target.name
            output.write_bytes(result.encode('utf-8'))
            output.replace(target)
    elif not target.exists() or target.read_text(encoding='utf-8') != result:
        raise ReviewRequired('Go dependency notices differ; review and run scripts/collect-go-notices.py --write')
    return len(modules)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write', action='store_true', help='refresh the reviewed notice bundle')
    args = parser.parse_args()
    try:
        count = collect_notices(ROOT, write=args.write)
    except (ReviewRequired, OSError, UnicodeError, ValueError) as error:
        parser.exit(1, f'Review required: {error}\n')
    print(f'Go license/notice bundle verified for {count} module source versions.')


if __name__ == '__main__':
    main()
