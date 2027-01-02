import gzip
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name('coverage-go.sh')
PLAN_CHECK = SCRIPT.with_name('check-scylladb-coverage-plans.py')
ARCH_CHECK = SCRIPT.with_name('admit-go-cross-arch.py')
SCYLLA_RF3_MANIFEST = SCRIPT.parent.parent / 'e2e/mantis/scylladb-coverage-rf3-tests.json'


class CoverageGateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def profile(self, name, blocks):
        profile = self.root / name
        profile.write_text('mode: set\n' + blocks)
        return profile

    def gate(self, *profiles, minimum='86.0', report=None, merged=None):
        args = ['bash', str(SCRIPT), '--min', minimum]
        for profile in profiles:
            args.extend(['--profile', str(profile)])
        if report is not None:
            args.extend(['--file-report', str(report)])
        if merged is not None:
            args.extend(['--merged-profile', str(merged)])
        return subprocess.run(args, capture_output=True, text=True, timeout=10)

    def test_combines_hits_across_profiles_without_counting_blocks_twice(self):
        core = self.profile('core.out', (
            'agentflow/internal/runtime/browser.go:1.1,2.2 6 1\n'
            'agentflow/internal/runtime/browser.go:3.1,4.2 3 0\n'
            'agentflow/internal/runtime/sandbox.go:5.1,6.2 1 0\n'
            'agentflow/cmd/main.go:1.1,2.2 100 0\n'
        ))
        browser = self.profile('browser.out', (
            'agentflow/internal/runtime/browser.go:1.1,2.2 6 0\n'
            'agentflow/internal/runtime/browser.go:3.1,4.2 3 1\n'
            'agentflow/internal/runtime/sandbox.go:5.1,6.2 1 0\n'
            'agentflow/deploy/main.go:1.1,2.2 100 0\n'
        ))
        self.assertEqual(self.gate(core).returncode, 1)
        report = self.root / 'reports' / 'by-file.tsv'
        merged = self.root / 'reports' / 'merged.cover.gz'
        first_archive = None
        for profiles in ((core, browser), (browser, core), (core, browser, core)):
            with self.subTest(profiles=profiles):
                result = self.gate(*profiles, report=report, merged=merged)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertRegex(result.stdout, r'total\s+10\s+9\s+1\s+90\.0000%')
                self.assertEqual(report.read_text(), (
                    'file\ttotal\tcovered\tmissed\n'
                    'agentflow/internal/runtime/browser.go\t9\t9\t0\n'
                    'agentflow/internal/runtime/sandbox.go\t1\t0\t1\n'
                ))
                archive = merged.read_bytes()
                self.assertEqual(gzip.decompress(archive).decode(), (
                    'mode: set\n'
                    'agentflow/internal/runtime/browser.go:1.1,2.2 6 1\n'
                    'agentflow/internal/runtime/browser.go:3.1,4.2 3 1\n'
                    'agentflow/internal/runtime/sandbox.go:5.1,6.2 1 0\n'
                ))
                if first_archive is None:
                    first_archive = archive
                self.assertEqual(archive, first_archive)

    def test_rejects_ci_measurement_below_threshold_despite_rounding(self):
        profile = self.profile('ci.out', (
            'agentflow/internal/engine/run.go:1.1,2.2 48051 1\n'
            'agentflow/internal/engine/run.go:3.1,4.2 7834 0\n'
        ))
        report = self.root / 'by-file.tsv'
        merged = self.root / 'merged.cover.gz'
        report.write_text('previous report\n')
        result = self.gate(profile, report=report, merged=merged)
        self.assertEqual(result.returncode, 1)
        self.assertIn('85.9819% (48051/55885 statements)', result.stderr)
        self.assertEqual(report.read_text(), (
            'file\ttotal\tcovered\tmissed\n'
            'agentflow/internal/engine/run.go\t55885\t48051\t7834\n'
        ))
        self.assertEqual(gzip.decompress(merged.read_bytes()), profile.read_bytes())

    def test_accepts_exact_threshold(self):
        profile = self.profile('exact.out', (
            'agentflow/internal/engine/run.go:1.1,2.2 86 1\n'
            'agentflow/internal/engine/run.go:3.1,4.2 14 0\n'
        ))
        result = self.gate(profile)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_requires_every_supplied_profile(self):
        profile = self.profile('complete.out', 'agentflow/internal/auth/auth.go:1.1,2.2 1 1\n')
        empty = self.root / 'empty.out'
        empty.write_text('')
        for extra in (self.root / 'missing.out', empty):
            with self.subTest(profile=extra):
                result = self.gate(profile, extra)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('empty coverage profile:', result.stderr)

    def test_rejects_profile_with_a_different_mode_or_no_blocks(self):
        core = self.profile('complete.out', 'agentflow/internal/auth/auth.go:1.1,2.2 1 1\n')
        bad_mode = self.root / 'count.out'
        bad_mode.write_text('mode: count\nagentflow/internal/auth/auth.go:1.1,2.2 1 1\n')
        empty_set = self.profile('empty-set.out', '')
        for extra, message in (
            (bad_mode, 'expected set mode in coverage profile:'),
            (empty_set, 'coverage profile has no blocks:'),
        ):
            with self.subTest(profile=extra):
                result = self.gate(core, extra)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)

    def test_rejects_disagreeing_profiles_in_either_order(self):
        location = 'agentflow/internal/runstore/scylladb/store.go:1.1,2.2'
        first = self.profile('base.out', f'{location} 6 1\n')
        second = self.profile('fixture.out', f'{location} 4 1\n')
        report = self.root / 'by-file.tsv'
        merged = self.root / 'merged.cover.gz'
        report.write_text('previous report\n')
        merged.write_bytes(b'previous merged profile\n')
        for profiles in ((first, second), (second, first)):
            with self.subTest(profiles=profiles):
                result = self.gate(*profiles, report=report, merged=merged)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f'profiles disagree on the statement count for {location}', result.stderr)
                self.assertNotIn('100.0000%', result.stdout)
                self.assertEqual(report.read_text(), 'previous report\n')
                self.assertEqual(merged.read_bytes(), b'previous merged profile\n')

    def test_rejects_merged_profile_aliases_and_keeps_the_filtered_input(self):
        core = self.profile('go.out', 'agentflow/internal/engine/run.go:1.1,2.2 1 1\n')
        report = self.root / 'report.tsv'
        hard_alias = self.root / 'hard.cover.gz'
        os.link(core, hard_alias)
        for merged, message in ((core, 'a coverage profile'), (hard_alias, 'a coverage profile'),
                                (report, 'the file report')):
            with self.subTest(merged=merged):
                result = self.gate(core, report=report, merged=merged)
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                self.assertIn(f'merged profile aliases {message}:', result.stderr)
                self.assertFalse(report.exists())
        merged = self.root / 'go.filtered.out'
        result = self.gate(core, report=report, merged=merged)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(gzip.decompress(merged.read_bytes()), core.read_bytes())
        self.assertEqual((self.root / 'go.filtered.filtered.out').read_bytes(), core.read_bytes())
        self.assertTrue(hard_alias.samefile(core))

    def test_rejects_file_report_aliases_to_any_input(self):
        core = self.profile('core.out', 'agentflow/internal/auth/auth.go:1.1,2.2 1 1\n')
        fixture = self.profile('fixture.out', 'agentflow/internal/runtime/run.go:1.1,2.2 1 1\n')
        symbolic = self.root / 'symbolic.tsv'
        symbolic.symlink_to(fixture)
        hard = self.root / 'hard.tsv'
        os.link(fixture, hard)
        inputs = {path: path.read_bytes() for path in (core, fixture)}
        for report in (core, self.root / '..' / self.root.name / fixture.name, symbolic, hard):
            with self.subTest(report=report):
                result = self.gate(core, fixture, report=report)
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                self.assertIn('file report aliases a coverage profile:', result.stderr)
                for path, before in inputs.items():
                    self.assertEqual(path.read_bytes(), before)
                self.assertTrue(symbolic.is_symlink())
                self.assertTrue(hard.samefile(fixture))

    def test_preserves_filtered_profile_when_its_default_path_is_requested_as_report(self):
        core = self.profile('core.out', 'agentflow/internal/auth/auth.go:1.1,2.2 1 1\n')
        report = self.root / 'core.filtered.out'
        result = self.gate(core, report=report)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(report.read_text().startswith('file\ttotal\tcovered\tmissed\n'))
        filtered = self.root / 'core.filtered.filtered.out'
        self.assertEqual(filtered.read_bytes(), core.read_bytes())

    def test_rejects_file_report_alias_to_profile_before_generating_it(self):
        profile = self.root / 'go.out'
        result = subprocess.run(
            ['bash', str(SCRIPT), '--out', str(profile), '--file-report', str(profile)],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn('file report aliases a coverage profile:', result.stderr)
        self.assertFalse(profile.exists())

    def test_counts_only_new_hits_from_identical_architecture_block_maps(self):
        shared = 'agentflow/internal/runtime/store.go'
        mismatch = 'agentflow/internal/runtime/os.go'
        amd = self.profile('amd.out', (
            f'{shared}:1.1,2.2 6 1\n'
            f'{shared}:3.1,4.2 3 0\n'
            f'{mismatch}:1.1,2.2 9 0\n'
            f'{mismatch}:7.1,8.2 1 0\n'
        ))
        arm = self.profile('arm.out', (
            f'{shared}:1.1,2.2 6 1\n'
            f'{shared}:3.1,4.2 3 1\n'
            f'{mismatch}:1.1,2.2 9 1\n'
            'agentflow/internal/runtime/arm.go:1.1,2.2 4 1\n'
            'agentflow/cmd/fixture/main.go:1.1,2.2 2 1\n'
        ))
        overlay = self.root / 'new-hits.out'
        result = subprocess.run([sys.executable, str(ARCH_CHECK),
                                 '--amd64-profile', str(amd), '--arm64-profile', str(arm),
                                 '--require-covered-file', shared, '--out', str(overlay)],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(overlay.read_text(), f'mode: set\n{shared}:3.1,4.2 3 1\n')
        report = json.loads(result.stdout)
        self.assertEqual(report['unique_arm64_hits'], {
            'added': {'blocks': 1, 'statements': 3},
            'already_covered': {'blocks': 1, 'statements': 6},
            'filtered_by_gate': {'blocks': 1, 'statements': 2},
            'arm_only': {'blocks': 1, 'statements': 4},
            'block_map_mismatch': {'blocks': 1, 'statements': 9},
        })
        self.assertEqual(report['added_by_file'], {shared: 3})
        totals = self.gate(amd, overlay, minimum='0')
        self.assertRegex(totals.stdout, r'total\s+19\s+9\s+10')

    def test_required_arm_fixture_cannot_be_missing_or_incompatible(self):
        target = 'agentflow/internal/runtime/store.go'
        amd = self.profile('amd.out', f'{target}:1.1,2.2 5 0\n')
        overlay = self.root / 'new-hits.out'
        overlay.write_text('previous profile\n')
        for block in ('agentflow/internal/runtime/other.go:1.1,2.2 5 1\n',
                      f'{target}:1.1,2.2 4 1\n', f'{target}:1.1,2.2 5 0\n'):
            with self.subTest(block=block):
                arm = self.profile('arm.out', block)
                result = subprocess.run([sys.executable, str(ARCH_CHECK),
                                         '--amd64-profile', str(amd), '--arm64-profile', str(arm),
                                         '--require-covered-file', target, '--out', str(overlay)],
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 2)
                self.assertIn('required ARM64 file has no compatible covered statements', result.stderr)
                self.assertEqual(overlay.read_text(), 'previous profile\n')

    def scylla_plan(self, shard, eligible, selected, topology='single'):
        directory = self.root / f'execution-storage-go-coverage-scylladb-{shard}'
        if topology == 'rf3':
            directory /= 'rf3'
        path = directory / 'test-plan.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({
            'shard': shard,
            'package': 'agentflow/internal/httpapi' if shard == 'http' else 'agentflow/internal/runstore/scylladb',
            'eligible_tests': eligible,
            'selected_tests': selected,
            'topology': topology,
        }))
        return path

    def check_scylla_plans(self):
        return subprocess.run([sys.executable, str(PLAN_CHECK), str(self.root)],
                              capture_output=True, text=True, timeout=10)

    def write_complete_scylla_plans(self):
        replica = json.loads(SCYLLA_RF3_MANIFEST.read_text(encoding='utf-8'))
        ordinary = ['TestCancelTask', 'TestDispatch', 'TestLeaseRecovery', 'TestRetry', 'TestWorkflowHistory', 'TestWorkspace']
        store = sorted(ordinary + [name for tests in replica.values() for name in tests])
        http = ['TestHTTPApproval', 'TestHTTPDispatch']
        self.scylla_plan('store-0', store, ['TestDispatch'])
        self.scylla_plan('store-1', store, ['TestRetry'])
        self.scylla_plan('store-2', store, ['TestWorkflowHistory'])
        self.scylla_plan('store-3', store, ['TestCancelTask'])
        self.scylla_plan('store-4', store, ['TestLeaseRecovery', 'TestWorkspace'])
        self.scylla_plan('http', http, http)
        for shard, selected in replica.items():
            self.scylla_plan(shard, store, sorted(selected), 'rf3')
        return store, http, replica

    def test_scylla_plans_cover_each_eligible_test_once(self):
        store, http, _ = self.write_complete_scylla_plans()
        result = self.check_scylla_plans()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(f'{len(store)} storage and {len(http)} HTTP tests', result.stdout)

    def test_scylla_plans_include_verified_replica_topology(self):
        store, _, replica = self.write_complete_scylla_plans()
        selected = sorted(replica['store-4'])
        plan = self.scylla_plan('store-4', store, selected, 'rf3')
        plan.unlink()
        self.assertIn('store-4/rf3/test-plan.json', self.check_scylla_plans().stderr)
        self.scylla_plan('store-4', store, ['TestWorkspace'], 'rf3')
        self.assertIn('RF3 selection differs from the acceptance manifest', self.check_scylla_plans().stderr)
        self.scylla_plan('store-4', store, selected, 'rf3')
        self.scylla_plan('store-4', store, sorted(['TestLeaseRecovery', 'TestWorkspace', selected[0]]))
        self.assertIn('topologies selected duplicate tests', self.check_scylla_plans().stderr)
        self.scylla_plan('store-4', store, ['TestLeaseRecovery', 'TestWorkspace'])
        self.scylla_plan('store-4', [name for name in store if name != 'TestCancelTask'], selected, 'rf3')
        self.assertIn('topologies disagree about eligible tests', self.check_scylla_plans().stderr)

    def test_scylla_plans_reject_duplicates_omissions_and_drift(self):
        store, http, _ = self.write_complete_scylla_plans()
        plan = self.scylla_plan('store-4', store, ['TestLeaseRecovery', 'TestWorkspace'])
        plan.unlink()
        self.assertIn('execution-storage-go-coverage-scylladb-store-4', self.check_scylla_plans().stderr)
        for eligible, selected in (
            (store, ['TestDispatch', 'TestLeaseRecovery', 'TestWorkspace']),
            (store, ['TestLeaseRecovery']),
            (store[:-1], ['TestLeaseRecovery']),
        ):
            self.scylla_plan('store-4', eligible, selected)
            with self.subTest(eligible=eligible, selected=selected):
                result = self.check_scylla_plans()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Invalid ScyllaDB coverage plan', result.stderr)
        self.scylla_plan('store-4', store, ['TestLeaseRecovery', 'TestWorkspace'])
        self.scylla_plan('http', http, ['TestHTTPApproval'])
        self.assertIn('HTTP shard must include every eligible test', self.check_scylla_plans().stderr)

    def test_preserves_input_profile_named_like_default_filtered_output(self):
        core = self.profile('core.out', (
            'agentflow/internal/runtime/browser.go:1.1,2.2 6 1\n'
            'agentflow/internal/runtime/browser.go:3.1,4.2 4 0\n'
        ))
        second = self.profile('core.filtered.out', (
            'agentflow/internal/runtime/browser.go:1.1,2.2 6 0\n'
            'agentflow/internal/runtime/browser.go:3.1,4.2 4 1\n'
        ))
        core_before = core.read_text()
        second_before = second.read_text()

        result = subprocess.run(
            ['bash', str(SCRIPT), '--profile', 'core.out', '--profile', 'core.filtered.out', '--min', '86'],
            cwd=self.root,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertRegex(result.stdout, r'total\s+10\s+10\s+0\s+100\.0000%')
        self.assertEqual(core.read_text(), core_before)
        self.assertEqual(second.read_text(), second_before)
        self.assertTrue((self.root / 'core.filtered.filtered.out').is_file())


if __name__ == '__main__':
    unittest.main()
