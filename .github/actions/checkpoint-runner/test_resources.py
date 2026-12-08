"""Keep host diagnostics useful without exposing process arguments."""
import importlib.util
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('resources', Path(__file__).with_name('macos-resources.py'))
resources = importlib.util.module_from_spec(spec)
spec.loader.exec_module(resources)


class ResourcesTests(unittest.TestCase):
    def test_unrelated_cpu_hog_is_retained_and_paths_removed(self):
        output = resources.process_summary('1 0 1.0 200 /private/bin/redis-server\n2 0 95.0 300 /private/bin/unrelated\n')
        self.assertLess(output.index('unrelated'), output.index('redis-server'))
        self.assertNotIn('/private', output)

    def test_output_is_limited_to_ten_processes(self):
        output = resources.process_summary('\n'.join(f'{n} 0 {n}.0 100 /bin/worker{n}' for n in range(20)))
        self.assertEqual(len(output.splitlines()), 11)
        self.assertIn('worker19', output)
        self.assertNotIn('worker0\n', output)

    def test_network_timeout_does_not_stop_snapshot(self):
        calls = []
        def run(command, **kwargs):
            calls.append((command, kwargs))
            if command[0] == '/usr/bin/curl':
                raise subprocess.TimeoutExpired(command, 5)
            return subprocess.CompletedProcess(command, 0, stdout='')
        with patch.object(resources.subprocess, 'run', side_effect=run), patch('builtins.print') as output:
            resources.snapshot()
        curl = next(command for command, _ in calls if command[0] == '/usr/bin/curl')
        self.assertEqual(curl[-1], 'https://github.com/')
        self.assertIn('--max-time', curl)
        self.assertTrue(any(command[0] == '/bin/ps' for command, _ in calls))
        self.assertTrue(any('TimeoutExpired' in str(call) for call in output.call_args_list))
        self.assertTrue(all(kwargs['timeout'] in (5, 10) for _, kwargs in calls))


if __name__ == '__main__':
    unittest.main()
