#!/usr/bin/env python3
"""Regression tests for the Go release notice collector."""
import json
from pathlib import Path
import runpy
import subprocess
import tempfile
import unittest
from unittest.mock import patch

collector = runpy.run_path(Path(__file__).with_name('collect-go-notices.py'))
collect_notices = collector['collect_notices']
ReviewRequired = collector['ReviewRequired']


class ReleaseNoticesTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()
        self.hub = self.root / 'mantis'
        self.hub.mkdir()
        self.bundle = self.root / collector['BUNDLE']
        self.shared_root = self.notice_source('root-dep', 'release license v1')
        self.shared_hub = self.notice_source('hub-dep', 'release license v2')
        self.replacement = self.notice_source('replacement', 'replacement copyright.\n\nFull notice here.\n')
        self.local_replacement = self.notice_source('local-source', 'checkout license')

    def notice_source(self, name, text):
        directory = self.root / name
        directory.mkdir()
        (directory / 'LICENSE').write_text(text, encoding='utf-8')
        return directory

    def metadata(self, args, *, cwd, env, **kwargs):
        self.assertEqual(args[:5], ['go', 'list', '-mod=readonly', '-deps', '-json=ImportPath,Module,DepOnly,Name'])
        self.assertEqual(env['GOWORK'], 'off')
        self.assertEqual(env['GOFLAGS'], '')
        main = {'Path': 'example.test/own', 'Main': True}
        records = [{'ImportPath': main['Path'] + command[1:], 'Name': 'main', 'Module': main} for command in args[5:]]
        directory = self.shared_hub if cwd == self.hub else self.shared_root
        records.append({'ImportPath': 'example.test/shared', 'Module': {
            'Path': 'example.test/shared', 'Version': 'v2.0.0' if cwd == self.hub else 'v1.0.0',
            'Dir': str(directory),
        }})
        records.append({'ImportPath': 'example.test/driver', 'Module': {
            'Path': 'example.test/driver', 'Version': 'v1.0.0', 'Replace': {
                'Path': 'example.test/source', 'Version': 'v2.0.0', 'Dir': str(self.replacement),
            },
        }})
        if cwd == self.hub:
            records.append({'ImportPath': 'example.test/local', 'Module': {
                'Path': 'example.test/local', 'Version': 'v0.0.0', 'Replace': {
                    'Path': '../local-source', 'Dir': str(self.local_replacement),
                },
            }})
        return '\n'.join(json.dumps(record) for record in reversed(records))

    def test_collects_release_closures_and_keeps_distinct_versions(self):
        with patch.object(subprocess, 'check_output', side_effect=self.metadata) as go:
            self.assertEqual(collect_notices(self.root, write=True), 4)
            observed = {(call.kwargs['cwd'], call.kwargs['env']['GOOS'], call.kwargs['env']['GOARCH'],
                         call.kwargs['env']['CGO_ENABLED']): call.args[0][5:] for call in go.call_args_list}
            self.assertEqual(len(observed), 20)
            self.assertIn('./cmd/mantis-portal', observed[(self.root, 'darwin', 'arm64', '1')])
            self.assertEqual(observed[(self.hub, 'linux', 'arm64', '0')], ['./cmd/mantis-hub'])
            self.assertEqual(observed[(self.root, 'windows', 'arm64', '0')], list(collector['SIDECARS']))
            self.assertEqual(collect_notices(self.root), 4)
        rendered = self.bundle.read_text(encoding='utf-8')
        self.assertIn('example.test/shared v1.0.0\n\n--- LICENSE ---\nrelease license v1\n', rendered)
        self.assertIn('example.test/shared v2.0.0\n\n--- LICENSE ---\nrelease license v2\n', rendered)
        self.assertIn('example.test/driver v1.0.0 => example.test/source v2.0.0', rendered)
        self.assertIn('replacement copyright.\n\nFull notice here.\n', rendered)
        self.assertIn('example.test/local v0.0.0 => ./local-source (checkout)', rendered)
        self.assertNotIn(str(self.root), rendered)

    def test_fails_on_drift_or_missing_replacement_notice_without_overwrite(self):
        self.bundle.parent.mkdir(parents=True)
        self.bundle.write_text('previously reviewed bundle\n', encoding='utf-8')
        with patch.object(subprocess, 'check_output', side_effect=self.metadata):
            with self.assertRaisesRegex(ReviewRequired, 'Go dependency notices differ'):
                collect_notices(self.root)
            (self.replacement / 'LICENSE').unlink()
            with self.assertRaisesRegex(ReviewRequired, 'no root license/notice in example.test/driver'):
                collect_notices(self.root, write=True)
        self.assertEqual(self.bundle.read_text(encoding='utf-8'), 'previously reviewed bundle\n')

    def test_rejects_conflicting_notices_for_same_resolved_source(self):
        separate_cache = self.notice_source('different-cache', 'different contents for same version')
        identity = collector['ModuleSource']('example.test/shared', 'v1.0.0', 'example.test/shared', 'v1.0.0')
        with self.assertRaisesRegex(ReviewRequired, 'conflicting original notices'):
            collector['render_bundle']({identity: {self.shared_root, separate_cache}})

    def test_rejects_incomplete_release_command_query(self):
        with patch.object(subprocess, 'check_output', return_value=''):
            with self.assertRaisesRegex(ReviewRequired, 'incomplete .* release command inventory'):
                collect_notices(self.root, write=True)
        self.assertFalse(self.bundle.exists())


if __name__ == '__main__':
    unittest.main()
