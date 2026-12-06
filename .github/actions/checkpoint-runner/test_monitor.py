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
                self.assertEqual(upload.args[0][-1], 'runner-health.log')
                self.assertEqual(upload.kwargs['cwd'], Path(directory))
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

    def test_vm_pause_is_recorded_between_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch.object(monitor.subprocess, 'run', return_value=subprocess.CompletedProcess([], 0, stdout='sample\n')), patch.object(monitor.time, 'time', side_effect=[100, 280]), patch.object(monitor.time, 'sleep', side_effect=[None, InterruptedError]):
                with self.assertRaises(InterruptedError):
                    monitor.monitor(Path(directory), False)
                self.assertIn('sample_gap_seconds=180.000', (Path(directory) / 'runner-health.log').read_text())

    def test_retry_uploads_retained_samples_and_clears_report(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / 'runner-health.log'
            report.write_text('retained sample\n')
            with patch.object(monitor.subprocess, 'run', side_effect=OSError('offline')), patch.dict(monitor.os.environ, {'GITHUB_RUN_ATTEMPT': '1'}):
                self.assertFalse(monitor.upload_report(Path(directory), False))
            self.assertEqual(report.read_text(), 'retained sample\n')
            with patch.object(monitor.subprocess, 'run') as run, patch.dict(monitor.os.environ, {'GITHUB_RUN_ATTEMPT': '1'}):
                self.assertTrue(monitor.upload_report(Path(directory), False))
                self.assertEqual(run.call_args.kwargs['cwd'], Path(directory))
            self.assertFalse(report.exists())


if __name__ == '__main__':
    unittest.main()
