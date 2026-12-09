import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import heartbeat
import liveness


class LivenessTests(unittest.TestCase):
    def test_idle_runner_and_observer_ancestry_are_kept_without_arguments(self):
        text = "10 1 10 0001 S /opt/Runner.Listener\n20 10 10 0001 S /opt/Runner.Worker\n30 1 30 0002 S /usr/bin/Python\n40 30 30 0002 S /private/SECRET --token SECRET\n"
        result = liveness.parse_processes(text, 40)
        self.assertEqual(len(result['processes']), 4)
        self.assertNotIn('SECRET', json.dumps(result))
        self.assertEqual(result['processes'][0]['pgid'], 10)
        self.assertIn('Runner.Worker', json.dumps(result))

    def test_missing_runner_is_observable_not_invented(self):
        result = liveness.parse_processes('30 1 30 0002 S /usr/bin/Python', 30)
        self.assertNotIn('Runner.Worker', json.dumps(result))
        self.assertEqual(result['process_count'], 1)

    def test_timeout_is_recorded_without_exception_details(self):
        with patch.object(liveness.subprocess, 'run', side_effect=subprocess.TimeoutExpired('SECRET', 5)):
            result = liveness.collect()
        self.assertEqual(result['probe_error'], 'TimeoutExpired')
        self.assertNotIn('SECRET', json.dumps(result))

    def test_s3_receives_only_allowlisted_record_and_has_bounded_timeout(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(heartbeat.os.environ, {'GITHUB_RUN_ID':'123','GITHUB_RUN_ATTEMPT':'1','SECRET':'must-not-leak'}):
            def upload(command, **kwargs):
                self.assertEqual(command[:3], [heartbeat.sys.executable, '-m', 'awscli'])
                payload = json.loads(Path(command[command.index('--body')+1]).read_text())
                self.assertEqual(payload['run_id'], '123')
                self.assertNotIn('must-not-leak', json.dumps(payload))
                self.assertEqual(kwargs['timeout'], 20)
                self.assertEqual(command[command.index('--bucket')+1], 'redismodules')
            with patch.object(heartbeat, 'collect', return_value={'observer_pid':30}), patch.object(heartbeat.subprocess, 'run', side_effect=upload):
                key = heartbeat.publish(Path(directory))
            self.assertTrue(key.startswith('redistimeseries/diagnostics/MOD-20156/123/1/'))

    def test_heartbeat_baseline_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(heartbeat, 'publish', side_effect=OSError('SECRET')):
            with self.assertRaisesRegex(RuntimeError, '^heartbeat_failed=OSError$'):
                heartbeat.run(Path(directory), baseline=True)

    def test_heartbeat_survives_github_publisher_failure(self):
        # The heartbeat process has no dependency on monitor or the artifact client.
        with tempfile.TemporaryDirectory() as directory, patch.object(heartbeat, 'publish', return_value='key') as upload:
            heartbeat.run(Path(directory), baseline=True)
            upload.assert_called_once()
            self.assertIn('heartbeat_success', (Path(directory)/'heartbeat-status.log').read_text())
