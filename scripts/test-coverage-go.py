import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).resolve().with_name('coverage-go.sh')
PLAN_CHECK = SCRIPT.with_name('check-scylladb-coverage-plans.py')


class CoverageGateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def profile(self, name, blocks):
        profile = self.root / name
        profile.write_text('mode: set\n' + blocks)
        return profile

    def gate(self, *profiles, minimum='86.0'):
        args = ['bash', str(SCRIPT), '--min', minimum]
        for profile in profiles:
            args.extend(['--profile', str(profile)])
        return subprocess.run(args, capture_output=True, text=True, timeout=10)

    def test_combines_hits_across_profiles_without_counting_blocks_twice(self):
        core = self.profile('core.out', (
            'agentflow/internal/runtime/browser.go:1.1,2.2 6 1\n'
            'agentflow/internal/runtime/browser.go:3.1,4.2 3 0\n'
            'agentflow/internal/runtime/browser.go:5.1,6.2 1 0\n'
            'agentflow/cmd/main.go:1.1,2.2 100 0\n'
        ))
        browser = self.profile('browser.out', (
            'agentflow/internal/runtime/browser.go:1.1,2.2 6 0\n'
            'agentflow/internal/runtime/browser.go:3.1,4.2 3 1\n'
            'agentflow/internal/runtime/browser.go:5.1,6.2 1 0\n'
            'agentflow/deploy/main.go:1.1,2.2 100 0\n'
        ))
        self.assertEqual(self.gate(core).returncode, 1)
        for profiles in ((core, browser), (browser, core), (core, browser, core)):
            with self.subTest(profiles=profiles):
                result = self.gate(*profiles)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertRegex(result.stdout, r'total\s+10\s+9\s+1\s+90\.0000%')

    def test_rejects_ci_measurement_below_threshold_despite_rounding(self):
        profile = self.profile('ci.out', (
            'agentflow/internal/engine/run.go:1.1,2.2 48051 1\n'
            'agentflow/internal/engine/run.go:3.1,4.2 7834 0\n'
        ))
        result = self.gate(profile)
        self.assertEqual(result.returncode, 1)
        self.assertIn('85.9819% (48051/55885 statements)', result.stderr)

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
        for profiles in ((first, second), (second, first)):
            with self.subTest(profiles=profiles):
                result = self.gate(*profiles)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f'profiles disagree on the statement count for {location}', result.stderr)
                self.assertNotIn('100.0000%', result.stdout)

    def scylla_plan(self, shard, eligible, selected):
        path = self.root / f'execution-storage-go-coverage-scylladb-{shard}' / 'test-plan.json'
        path.parent.mkdir(exist_ok=True)
        path.write_text(json.dumps({
            'shard': shard,
            'package': 'agentflow/internal/httpapi' if shard == 'http' else 'agentflow/internal/runstore/scylladb',
            'eligible_tests': eligible,
            'selected_tests': selected,
        }))

    def check_scylla_plans(self):
        return subprocess.run([sys.executable, str(PLAN_CHECK), str(self.root)],
                              capture_output=True, text=True, timeout=10)

    def test_scylla_plans_cover_each_eligible_test_once(self):
        store = ['TestDispatch', 'TestRetry', 'TestWorkspace']
        http = ['TestHTTPApproval', 'TestHTTPDispatch']
        self.scylla_plan('store-0', store, ['TestDispatch', 'TestWorkspace'])
        self.scylla_plan('store-1', store, ['TestRetry'])
        self.scylla_plan('http', http, http)
        result = self.check_scylla_plans()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('3 storage and 2 HTTP tests', result.stdout)

    def test_scylla_plans_reject_duplicates_omissions_and_drift(self):
        store = ['TestDispatch', 'TestRetry', 'TestWorkspace']
        http = ['TestHTTPApproval', 'TestHTTPDispatch']
        self.scylla_plan('store-0', store, ['TestDispatch'])
        self.scylla_plan('http', http, http)
        for eligible, selected in (
            (store, ['TestDispatch', 'TestRetry', 'TestWorkspace']),
            (store, ['TestRetry']),
            (['TestDispatch', 'TestRetry'], ['TestRetry']),
        ):
            self.scylla_plan('store-1', eligible, selected)
            with self.subTest(eligible=eligible, selected=selected):
                result = self.check_scylla_plans()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('Invalid ScyllaDB coverage plan', result.stderr)
        self.scylla_plan('store-1', store, ['TestRetry', 'TestWorkspace'])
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
