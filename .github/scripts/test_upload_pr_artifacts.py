import hashlib
import io
import stat
import tempfile
import unittest
import zipfile
from pathlib import Path

import upload_pr_artifacts as uploader


class SourceTests(unittest.TestCase):
    def setUp(self):
        repo = {'id': 123, 'full_name': 'RedisTimeSeries/RedisTimeSeries'}
        head = {'ref': 'fix', 'sha': 'c' * 40, 'repo': repo}
        self.pr = {'number': 42, 'state': 'open', 'head': head, 'base': {'repo': repo}}
        self.run = {'id': 77, 'run_attempt': 2, 'workflow_id': 10, 'path': '.github/workflows/event-ci.yml',
                    'event': 'pull_request', 'status': 'completed', 'conclusion': 'success',
                    'repository': repo, 'head_repository': repo, 'head_branch': 'fix', 'head_sha': head['sha'],
                    'pull_requests': [{'number': 42, 'head': head}]}
        self.event = dict(self.run)

    def test_prefix_bound_to_pr_run_and_attempt(self):
        self.assertEqual(uploader.verify_source(self.event, self.run, 10, self.pr), 'pr/redistimeseries/42/77/2')

    def test_rejects_unrelated_and_unsuccessful_runs(self):
        for key, value in [('id', 76), ('run_attempt', 1), ('workflow_id', 11), ('path', 'other.yml'),
                           ('event', 'push'), ('status', 'in_progress'), ('conclusion', 'failure'),
                           ('head_repository', {'full_name': 'fork/repo', 'id': 22}), ('head_sha', 'a' * 40),
                           ('pull_requests', []), ('pull_requests', self.run['pull_requests'] * 2)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                uploader.verify_source(self.event, {**self.run, key: value}, 10, self.pr)

    def test_rejects_pr_reassignment_since_event(self):
        event = {**self.event, 'pull_requests': [{'number': 41}]}
        with self.assertRaises(ValueError):
            uploader.verify_source(event, self.run, 10, self.pr)

    def test_rejects_closed_forked_or_updated_pr(self):
        head = self.pr['head']
        for change in [{'number': 43}, {'state': 'closed'}, {'head': {**head, 'sha': 'a' * 40}},
                       {'head': {**head, 'ref': 'other'}}, {'head': {**head, 'repo': {'id': 456}}}]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                uploader.verify_source(self.event, self.run, 10, {**self.pr, **change})


class PackageTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dest = Path(tmp.name)
        self.file = 'redistimeseries.Linux-ubuntu22.04-x86_64.99.99.99.zip'
        self.snapshot = 'snapshots/redistimeseries.Linux-ubuntu22.04-x86_64.fix.tgz'

    def archive(self, *names):
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, 'w') as z:
            for name in names:
                z.writestr(name, b'opaque package bytes')
        return buf.getvalue()

    def stage(self, *names):
        data = self.archive(*names)
        uploader.stage_packages(data, 'sha256:' + hashlib.sha256(data).hexdigest(), self.dest)

    def test_stages_opaque_files_under_private_paths(self):
        self.stage(self.file, self.snapshot)
        for path in ['staging/' + self.file, self.snapshot]:
            self.assertEqual((self.dest / path).read_bytes(), b'opaque package bytes')
        with self.assertRaises(FileExistsError):
            self.stage(self.file, self.snapshot)

    def test_rejects_unsafe_archive_members(self):
        link = zipfile.ZipInfo('redistimeseries.link.zip')
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        for bad in ['../' + self.file, 'snapshots/../' + self.file, '/' + self.file, 'other.zip',
                    'redistimeseries.x.sh', 'redistimeseries.a\nb.zip', 'snapshots/sub/' + self.file, link]:
            with self.subTest(name=bad), self.assertRaises(ValueError):
                self.stage(bad, self.file, self.snapshot)

    def test_rejects_unexpected_compression_and_excessive_members(self):
        member = zipfile.ZipInfo(self.file)
        member.compress_type = zipfile.ZIP_LZMA
        with self.assertRaises(ValueError):
            self.stage(member, self.snapshot)
        with self.assertRaises(ValueError):
            self.stage(self.snapshot, *(f'redistimeseries.{i}.zip' for i in range(32)))

    def test_rejects_bad_digest_and_incomplete_packages(self):
        with self.assertRaises(ValueError):
            uploader.stage_packages(self.archive(self.file, self.snapshot), 'sha256:bad', self.dest)
        with self.assertRaises(ValueError):
            self.stage(self.file)

    def test_rejects_unrelated_expired_or_oversized_artifact(self):
        run = {'id': 77, 'head_sha': 'c' * 40, 'repository': {'id': 123}, 'run_started_at': '2026-12-15T00:00:00Z'}
        origin = {'id': 77, 'head_sha': run['head_sha'], 'repository_id': 123, 'head_repository_id': 123}
        artifact = {'workflow_run': origin, 'expired': False, 'size_in_bytes': 100, 'created_at': '2026-12-15T01:00:00Z'}
        uploader.verify_artifact(artifact, run)
        for change in [{'expired': True}, {'size_in_bytes': 2**32}, {'created_at': '2026-12-14T00:00:00Z'},
                       {'workflow_run': {**origin, 'head_repository_id': 456}}, {'workflow_run': {**origin, 'id': 88}},
                       {'workflow_run': {**origin, 'head_sha': 'd' * 40}}]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                uploader.verify_artifact({**artifact, **change}, run)


if __name__ == '__main__':
    unittest.main()
