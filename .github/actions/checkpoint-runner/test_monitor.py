"""Offline regression checks for checkpoint subprocess selection and recovery."""
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('monitor', Path(__file__).with_name('monitor.py'))
monitor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(monitor)


class MonitorTests(unittest.TestCase):
    def test_baseline_uses_fixed_executables_and_preserves_path_argument(self):
        with tempfile.TemporaryDirectory(prefix='health ; $(false) ') as directory:
            with patch.object(monitor.subprocess, 'run') as run, patch.dict(monitor.os.environ, {'GITHUB_RUN_ATTEMPT': '1', 'PATH': '/untrusted'}):
                run.return_value = subprocess.CompletedProcess([], 0, stdout='sample\n')
                monitor.monitor(Path(directory), True)
                sample, upload = run.call_args_list
                self.assertTrue(Path(sample.args[0][0]).is_absolute())
                self.assertEqual(upload.args[0][0], '/usr/local/bin/node')
                self.assertEqual(upload.args[0][-1], Path(directory) / 'runner-health.log')
                self.assertNotIn('shell', upload.kwargs)
                self.assertEqual(upload.kwargs['timeout'], 45)
                self.assertFalse((Path(directory) / 'runner-health.log').exists())

    def test_failed_baseline_preserves_samples_and_fails_startup(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(monitor.subprocess, 'run', side_effect=[subprocess.CompletedProcess([], 0, stdout='sample\n'), subprocess.TimeoutExpired('node', 45)]), patch.dict(monitor.os.environ, {'GITHUB_RUN_ATTEMPT': '1'}):
                with self.assertRaises(subprocess.TimeoutExpired):
                    monitor.monitor(Path(directory), True)
                self.assertEqual((Path(directory) / 'runner-health.log').read_text(), 'sample\n')

    def test_background_upload_failure_retains_samples_for_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(monitor.subprocess, 'run', side_effect=[subprocess.CompletedProcess([], 0, stdout='::warning:: pressure\n'), OSError('offline')]), patch.dict(monitor.os.environ, {'GITHUB_RUN_ATTEMPT': '1'}), patch.object(monitor.time, 'sleep', side_effect=InterruptedError):
                with self.assertRaises(InterruptedError):
                    monitor.monitor(Path(directory), False)
                self.assertIn('pressure', (Path(directory) / 'runner-health.log').read_text())


if __name__ == '__main__':
    unittest.main()
