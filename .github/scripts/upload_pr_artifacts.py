import hashlib
import io
import json
import os
import re
import stat
import subprocess
import zipfile
from pathlib import Path


REPOSITORY = 'RedisTimeSeries/RedisTimeSeries'
MAX_PACKAGE_BYTES = 64 * 1024 * 1024


def verify_source(event, run, workflow_id, pr):
    if (run['repository']['full_name'] != REPOSITORY or run['head_repository']['full_name'] != REPOSITORY
            or run['workflow_id'] != workflow_id or run['path'] != '.github/workflows/event-ci.yml'
            or run['event'] != 'pull_request' or run['status'] != 'completed' or run['conclusion'] != 'success'
            or any(event[k] != run[k] for k in ('workflow_id', 'id', 'run_attempt', 'head_sha'))):
        raise ValueError('Not a successful Event CI run for this repository and attempt')

    linked, = run['pull_requests']
    trigger, = event['pull_requests']
    repo_id = run['repository']['id']
    if (pr['state'] != 'open' or not trigger['number'] == pr['number'] == linked['number']
            or pr['base']['repo']['id'] != repo_id
            or pr['head']['repo']['id'] != repo_id or linked['head']['repo']['id'] != repo_id
            or pr['head']['ref'] != run['head_branch'] or pr['head']['sha'] != run['head_sha']
            or linked['head']['sha'] != run['head_sha']):
        raise ValueError('Run does not match the current same-repository PR head')
    return f"pr/redistimeseries/{pr['number']}/{run['id']}/{run['run_attempt']}"


def verify_artifact(artifact, run):
    origin = artifact['workflow_run']
    if (origin['id'] != run['id'] or origin['head_sha'] != run['head_sha']
            or origin['repository_id'] != run['repository']['id'] or origin['head_repository_id'] != run['repository']['id']
            or artifact['expired'] or artifact['created_at'] < run['run_started_at']
            or not 0 < artifact['size_in_bytes'] <= MAX_PACKAGE_BYTES):
        raise ValueError('Invalid package artifact or wrong run attempt')


def stage_packages(data, digest, dest):
    if 'sha256:' + hashlib.sha256(data).hexdigest() != digest:
        raise ValueError('GitHub artifact digest mismatch')
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        members = archive.infolist()
        if len(members) > 32 or sum(item.file_size for item in members) > MAX_PACKAGE_BYTES:
            raise ValueError('Package archive too large')
        folders = set()
        for item in members:
            match = re.fullmatch(r'(snapshots/)?(redistimeseries\.[A-Za-z0-9._-]+\.(?:zip|tgz))', item.orig_filename)
            if (not match or not item.file_size or stat.S_IFMT(item.external_attr >> 16) not in (0, stat.S_IFREG)
                    or item.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)):
                raise ValueError('Unexpected package archive entry')
            folder = 'snapshots' if match[1] else 'staging'
            folders.add(folder)
            (dest / folder).mkdir(exist_ok=True)
            with (dest / folder / match[2]).open('xb') as output:
                output.write(archive.read(item))
        if folders != {'snapshots', 'staging'}:
            raise ValueError('Missing snapshot or staging package')


def api(path, *args):
    return subprocess.check_output(['gh', 'api', f'repos/{REPOSITORY}/{path}', *args])


def main():
    event = json.loads(Path(os.environ['GITHUB_EVENT_PATH']).read_text())['workflow_run']
    run_path = f"actions/runs/{event['id']}"
    run = json.loads(api(run_path))
    workflow = json.loads(api('actions/workflows/event-ci.yml'))
    linked, = run['pull_requests']
    pr = json.loads(api(f"pulls/{linked['number']}"))
    prefix = verify_source(event, run, workflow['id'], pr)

    pages = json.loads(api(f'{run_path}/artifacts?per_page=100', '--paginate', '--slurp'))
    packages = [a for page in pages for a in page['artifacts']
                if a['name'].startswith(f"pr-packages-{run['run_attempt']}-")]
    if not 1 <= len(packages) <= 40:
        raise ValueError('Missing or excessive package artifacts for this attempt')
    dest = Path(os.environ['RUNNER_TEMP']) / 'pr-packages'
    dest.mkdir()
    for artifact in packages:
        verify_artifact(artifact, run)
        data = api(f"actions/artifacts/{artifact['id']}/zip")
        stage_packages(data, artifact['digest'], dest)
    with open(os.environ['GITHUB_OUTPUT'], 'a') as output:
        print(f'prefix={prefix}', file=output)


if __name__ == '__main__':
    main()
