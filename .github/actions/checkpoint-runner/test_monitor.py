"""Exercise hung sampling, failed uploads and independent checkpointing offline."""
import importlib.util
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('monitor', Path(__file__).with_name('monitor.py'))
monitor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(monitor)


class MonitorTests(unittest.TestCase):
    def test_hung_sampler_preserves_partial_output_and_recovers(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            script = directory / 'probe.py'
            script.write_text('import time; print("partial probe", flush=True); time.sleep(20)')
            with patch.object(monitor, 'SAMPLER', script), patch.object(monitor, 'SAMPLE_TIMEOUT', 0.5):
                monitor.sample(directory)
            self.assertIn('partial probe', (directory / monitor.REPORT_FILENAME).read_text())
            self.assertIn('sample_failed=TimeoutExpired', (directory / 'monitor-status.log').read_text())
            script.write_text('print("recovered", flush=True)')
            with patch.object(monitor, 'SAMPLER', script):
                monitor.sample(directory)
            self.assertIn('recovered', (directory / monitor.REPORT_FILENAME).read_text())

    def test_upload_failure_retains_data_and_next_upload_includes_failure(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(monitor.os.environ, {'GITHUB_RUN_ATTEMPT': '1'}):
            directory = Path(root)
            report = directory / monitor.REPORT_FILENAME
            report.write_text('sample data')
            with patch.object(monitor.subprocess, 'run', side_effect=OSError('SECRET')):
                self.assertFalse(monitor.upload_report(directory))
            def upload(command, **kwargs):
                snapshot = (Path(kwargs['cwd']) / monitor.REPORT_FILENAME).read_text()
                self.assertIn('sample data', snapshot)
                self.assertIn('upload_failed=OSError', snapshot)
                self.assertNotIn('SECRET', snapshot)
                self.assertEqual(command[0], '/usr/local/bin/node')
                self.assertEqual(kwargs['timeout'], 45)
                self.assertNotIn('shell', kwargs)
                report.write_text('new sample during upload')
            with patch.object(monitor.subprocess, 'run', side_effect=upload):
                self.assertTrue(monitor.upload_report(directory))
            self.assertEqual(report.read_text(), 'new sample during upload')
            self.assertIn('upload_success', (directory / 'monitor-status.log').read_text())

    def test_failed_baseline_stops_startup(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(monitor.os.environ, {'GITHUB_RUN_ATTEMPT': '1'}):
            with patch.object(monitor.subprocess, 'run', side_effect=subprocess.TimeoutExpired('node', 45)):
                with self.assertRaises(subprocess.TimeoutExpired):
                    monitor.upload_report(Path(root), True)

    def test_checkpoint_can_read_live_partial_sampler_output(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(monitor.os.environ, {'GITHUB_RUN_ATTEMPT': '1'}):
            directory = Path(root)
            sampling = threading.Event()
            release = threading.Event()
            uploaded = threading.Event()
            stop = threading.Event()
            def run(command, **kwargs):
                if command[0] == monitor.PYTHON:
                    kwargs['stdout'].write('incomplete sample\n')
                    kwargs['stdout'].flush()
                    sampling.set()
                    release.wait(3)
                    return subprocess.CompletedProcess(command, 0)
                snapshot = (Path(kwargs['cwd']) / monitor.REPORT_FILENAME).read_text()
                if 'incomplete sample' in snapshot and 'sample_begin' in snapshot:
                    uploaded.set()
            with patch.object(monitor.subprocess, 'run', side_effect=run), patch.object(monitor, 'INTERVAL', 0.02):
                sampler = threading.Thread(target=monitor.sample, args=(directory,))
                publisher = threading.Thread(target=monitor.publish_loop, args=(directory, stop))
                sampler.start()
                try:
                    self.assertTrue(sampling.wait(2))
                    publisher.start()
                    self.assertTrue(uploaded.wait(2))
                    self.assertTrue(sampler.is_alive())
                finally:
                    release.set()
                    stop.set()
                    sampler.join(3)
                    if publisher.ident is not None:
                        publisher.join(3)

    def test_snapshot_size_is_bounded(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / 'large.log'
            path.write_bytes(b'x' * (monitor.SNAPSHOT_BYTES * 2) + b'end')
            data = monitor.tail(path)
            self.assertEqual(len(data), monitor.SNAPSHOT_BYTES)
            self.assertTrue(data.endswith(b'end'))

    def test_sampler_stderr_is_not_published(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            script = directory / 'probe.py'
            script.write_text('import sys; print("SECRET", file=sys.stderr); sys.exit(1)')
            with patch.object(monitor, 'SAMPLER', script):
                monitor.sample(directory)
            self.assertNotIn('SECRET', (directory / monitor.REPORT_FILENAME).read_text())
            self.assertIn('sample_exit=1', (directory / 'monitor-status.log').read_text())


if __name__ == '__main__':
    unittest.main()
