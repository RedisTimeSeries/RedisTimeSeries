"""Run the complete nightly comparison on one dedicated AWS server/client pair."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import time

from redis.client import parse_info
import yaml

from compare_local import prepare_datasets, standalone_specs, run_pairs, throughput


class RemoteResetError(RuntimeError):
    """Stop the suite if its dedicated remote environment cannot be reset."""


def provision(state, source, shard=0):
    from python_terraform import Terraform
    from redisbench_admin.utils.remote import fetch_remote_setup_from_config, setup_remote_environment

    config = yaml.safe_load((source / 'defaults.yml').read_text())
    directory, _, _ = fetch_remote_setup_from_config(config['remote'])
    # Persist before apply so the always() step can clean up a partial deployment.
    data = {'terraform_dir': directory}
    state.write_text(json.dumps(data))
    organization, repository = os.environ['GITHUB_REPOSITORY'].split('/')
    result = setup_remote_environment(
        Terraform(working_dir=directory), os.environ['GITHUB_SHA'],
        os.environ['GITHUB_ACTOR'],
        f"redistimeseries-nightly-{os.environ['GITHUB_RUN_ID']}-{os.environ['GITHUB_RUN_ATTEMPT']}-{shard}",
        organization, repository, 'github-actions.nightly-comparison', 21600,
    )
    code, user, server_private, server_public, port, _, client_public = result
    if code:
        raise RuntimeError(f'Terraform apply failed: {code}')
    assert server_public != client_public
    data.update(user=user, server_private_ip=server_private,
                server_public_ip=server_public, client_public_ip=client_public, port=port)
    state.write_text(json.dumps(data))


def destroy(state):
    if not state.exists():
        return
    from python_terraform import Terraform, IsNotFlagged

    data = json.loads(state.read_text())
    code, stdout, stderr = Terraform(working_dir=data['terraform_dir']).destroy(
        capture_output=True, no_color=IsNotFlagged, force=IsNotFlagged, auto_approve=True,
    )
    if code:
        raise RuntimeError(f'AWS teardown failed: {stdout}\n{stderr}')


def remote_commands(inventory, key, commands, host='server_public_ip'):
    from redisbench_admin.utils.remote import execute_remote_commands

    results = execute_remote_commands(
        inventory[host], inventory['user'], str(key), commands, 22, timeout=30,
    )
    for code, stdout, stderr in results:
        if code:
            raise RuntimeError(f'Remote command failed: {stderr}')
    return [''.join(stdout) for _, stdout, _ in results]


def configure_affinity(output, inventory, key):
    script = Path(__file__).with_name('configure_affinity.py').read_text()
    from redisbench_admin.utils.remote import execute_remote_commands
    install = """set -e
choose_perf() {
  for p in /usr/bin/perf /usr/lib/linux-tools/*/perf; do
    if [ -x "$p" ] && "$p" stat -e cpu-clock -- true >/dev/null 2>&1; then echo "$p"; return 0; fi
  done
  return 1
}
if ! choose_perf > /tmp/mrange-perf-path; then
  apt-get -qq update
  DEBIAN_FRONTEND=noninteractive apt-get -yq install linux-tools-aws
  choose_perf > /tmp/mrange-perf-path
fi
command -v ss
"""
    for role in ('server','client'):
        status, _, errors = execute_remote_commands(inventory[role+'_public_ip'], inventory['user'], str(key),
            ['sudo -n bash -c ' + shlex.quote(install)], 22, timeout=360)[0]
        if status:
            raise RuntimeError(f'Profiler setup failed: {errors}')
    settings = {}
    for host in ('server', 'client'):
        command = 'sudo -n python3 -c ' + shlex.quote(script) + ' ' + host
        if host == 'client':
            # Resolve in the SSH user's PATH before sudo changes it.
            command += ' "$(command -v redis-benchmark)" "$(command -v memtier_benchmark)"'
        if host == 'client':
            sampler = Path(__file__).with_name('mrange_client.py').read_text()
            remote_commands(inventory, key, ['printf %s ' + shlex.quote(sampler) + ' > /tmp/mrange_client.py'], 'client_public_ip')
        result, = remote_commands(inventory, key, [command], host + '_public_ip')
        settings[host] = json.loads(result)
        (output / 'affinity.json').write_text(json.dumps(settings, indent=2) + '\n')
        print(f"{host} benchmark CPUs: {settings[host]['cpulist']}", flush=True)
    inventory['server_cpulist'] = settings['server']['cpulist']
    inventory['client_cpulist'] = settings['client']['cpulist']
    probe = Path(__file__).with_name('mget_pmu.py').read_text()
    upload = 'printf %s ' + shlex.quote(probe) + ' > /tmp/mget_pmu.py'
    check = 'sudo -n env LC_ALL=C python3 /tmp/mget_pmu.py check ' + inventory['server_cpulist']
    _, evidence = remote_commands(inventory, key, [upload, check])
    print('Verified hardware counters:', evidence, flush=True)
    (output/'pmu-preflight.txt').write_text(evidence)



def run_one(spec, module, directory, datasets, inventory, key, remote_config):
    directory.mkdir(parents=True)
    (directory / 'datasets').symlink_to(datasets, target_is_directory=True)
    # redisbench-admin caches uploads by remote basename, not file contents.
    module_sha = hashlib.sha256(module.read_bytes()).hexdigest()
    module_alias = directory / f'redistimeseries-{module_sha}{module.suffix}'
    module_alias.symlink_to(module.resolve())
    remote_module = '/tmp/' + module_alias.name
    config = yaml.safe_load(spec.read_text())
    single_client = os.environ['CLIENT_MODE'] == 'single'
    client = config['clientconfig']
    if spec.name.startswith('scaling-ts_mget_'):
        assert '-c 32 -t 1' in client['arguments']
        if single_client:
            client['arguments'] = client['arguments'].replace('-c 32 -t 1', '-c 1 -t 1')
    else:
        params = next(e['parameters'] for e in client if 'parameters' in e)
        workers = next(e for e in params if 'workers' in e)
        assert workers['workers'] == 64
        if single_client:
            workers['workers'] = 1
    config.pop('kpis', None)  # Relative comparison, not the historical AWS floors.
    config['remote'] = remote_config
    config['setups'] = ['oss-standalone']
    dbconfig = config.setdefault('dbconfig', [])
    if isinstance(dbconfig, list):
        dbconfig.append({'configuration-parameters': [{'server-cpulist': inventory['server_cpulist']}]})
    else:
        dbconfig.setdefault('configuration-parameters', {})['server-cpulist'] = inventory['server_cpulist']
    (directory / 'test.yml').write_text(yaml.safe_dump(config, sort_keys=False))
    hosts = ','.join(f'{name}={inventory[name]}' for name in
                     ('server_private_ip', 'server_public_ip', 'client_public_ip'))
    command = [
        sys.executable, str(Path(__file__).resolve()), 'runner', 'run-remote', '--test', 'test.yml',
        '--module_path', str(module_alias), '--required-module', 'timeseries',
        '--inventory', hosts, '--user', inventory['user'], '--private_key', str(key),
        '--db_port', str(inventory['port']), '--keep_env_and_topo',
        '--allowed-envs', 'oss-standalone', '--allowed-setups', 'oss-standalone', '--github_org', 'RedisTimeSeries',
        '--github_repo', 'RedisTimeSeries', '--github_branch', directory.name,
    ]
    if (spec.parent / 'defaults.yml').is_file():
        command.extend(['--defaults_filename', str(spec.parent / 'defaults.yml')])
    env = dict(os.environ, BENCHMARK_REPETITIONS='1', BENCHMARK_RUNNER_GROUP_M_ID='1',
               BENCHMARK_RUNNER_GROUP_TOTAL='1', PUSH_RTS='0', PUSH_S3='',
               PROFILE='0', SKIP_DB_SETUP='0', SKIP_REDIS_SPIN='0',
               MRANGE_INVENTORY=json.dumps(inventory), MRANGE_KEY=str(key), PROFILE_OP='ts.mget' if spec.name.startswith('scaling-') else 'ts.mrange',
               BENCHMARK_CLIENT_CPUS=inventory['client_cpulist'])
    cli = f"redis-cli -p {int(inventory['port'])}"
    try:
        with (directory / 'runner.log').open('w') as log:
            try:
                completed = subprocess.run(command, cwd=directory, env=env, stdout=log,
                                           stderr=subprocess.STDOUT, timeout=3900)
            except subprocess.TimeoutExpired as error:
                raise RemoteResetError('Remote client timed out; stopping before another workload') from error
        if completed.returncode:
            raise RuntimeError(f'Benchmark exited {completed.returncode}; see {directory / "runner.log"}')
        server, loaded, checksum = remote_commands(inventory, key, [
            f'{cli} --raw INFO server', f'{cli} --json MODULE LIST',
            'sha256sum -- ' + shlex.quote(remote_module),
        ])
        loaded_modules = [entry if isinstance(entry, dict) else dict(zip(entry[::2], entry[1::2]))
                          for entry in json.loads(loaded)]
        if not any(entry.get('name') == 'timeseries' and entry.get('path') == remote_module
                   for entry in loaded_modules):
            raise ValueError(f'Redis did not load the expected module: {remote_module}')
        if not checksum.split() or checksum.split()[0] != module_sha:
            raise ValueError(f'Remote module SHA256 does not match local build: {remote_module}')
        measurements = {}
        raw = list(directory.glob('*.json'))
        if len(raw) != 1:
            raise ValueError(f'Expected one benchmark result, found {len(raw)}')
        measurements['ops_per_sec'] = throughput(json.loads(raw[0].read_text()))
        measurements['redis_version'] = parse_info(server)['redis_version']
        measurements['module_sha256'] = module_sha
        return measurements
    finally:
        # Dedicated topology owned by this job; reset failure must stop the run.
        try:
            remote_commands(inventory, key, [
                f'if {cli} ping >/dev/null 2>&1; then {cli} shutdown nosave; fi'
            ])
        except Exception as error:
            raise RemoteResetError(f'Cannot reset AWS Redis: {error}') from error
        finally:
            module_alias.unlink(missing_ok=True)


def measure_core_windows(directory, inventory, key, cli):
    # The same loaded Redis process serves every window. Only main-thread affinity changes.
    cpus = inventory['server_cpulist'].split(',')
    pid, = remote_commands(inventory, key, [cli + " --raw INFO server | sed -n 's/^process_id://p' | tr -d '[:space:]'"])
    pid = int(pid)
    command = shlex.join(['memtier_benchmark', '-s', inventory['server_private_ip'], '-p', str(inventory['port']),
                          '-t', '1', '-c', '1', '--test-time', '12', '--hide-histogram',
                          '--command', 'TS.MGET FILTER measurement=cpu fieldname=usage_nice'])
    def snapshot():
        info, = remote_commands(inventory, key, [cli + ' --raw INFO commandstats'])
        return parse_info(info)['cmdstat_ts.mget']
    order = cpus + cpus[::-1] if directory.name == 'baseline' else cpus[::-1] + cpus
    windows = []
    try:
        for cpu in order:
            before = snapshot()
            start = ('set -e; taskset -pc ' + cpu + ' ' + str(pid) + '; perf=$(cat /tmp/mrange-perf-path); '
                     'nohup "$perf" stat -x, -e task-clock,cycles,instructions,cache-references,cache-misses,'
                     'cpu-migrations,context-switches -p ' + str(pid) +
                     ' -o /tmp/mget-stat </dev/null >/tmp/mget-stat-log 2>&1 & echo $! > /tmp/mget-stat-pid')
            remote_commands(inventory, key, ['sudo -n bash -c ' + shlex.quote(start)])
            remote_commands(inventory, key, [command + ' >/tmp/mget-core-client.log 2>&1'], 'client_public_ip')
            after = snapshot()
            stop = ('kill -INT "$(cat /tmp/mget-stat-pid)" 2>/dev/null || true; sleep .3; '
                    'cat /tmp/mget-stat /tmp/mget-stat-log')
            counters, = remote_commands(inventory, key, ['sudo -n bash -c ' + shlex.quote(stop)])
            calls = after['calls'] - before['calls']
            assert calls > 0
            windows.append(dict(cpu=cpu, calls=calls, us=(after['usec']-before['usec'])/calls, counters=counters))
            (directory/'core-windows.txt').write_text(json.dumps(windows, indent=2))
    finally:
        remote_commands(inventory, key, ['sudo -n taskset -pc ' + inventory['server_cpulist'] + ' ' + str(pid)])


def compare(args):
    source = args.master_dir.resolve() / 'tests/benchmarks'
    modules = {label: root.resolve() / 'bin/linux-x64-release/redistimeseries.so'
               for label, root in [('baseline', args.baseline_dir), ('master', args.master_dir)]}
    plan = json.loads(args.plan.read_text()) if args.plan else None
    specs = standalone_specs(source)
    if plan:
        if not 0 <= args.shard < len(plan['shards']):
            raise ValueError('Invalid shard index')
        names = plan['shards'][args.shard]
        if not names or any(Path(name).name != name or not (source / name).is_file() for name in names):
            raise ValueError('Invalid or empty shard')
        specs = [source / name for name in names]
    inventory = json.loads(args.state.read_text())
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    datasets = prepare_datasets(source, output)
    remote_config = yaml.safe_load((source / 'defaults.yml').read_text())['remote']
    results = {
        'modules': {label: hashlib.sha256(module.read_bytes()).hexdigest() for label, module in modules.items()},
        'revisions': plan['revisions'] if plan else {label: subprocess.check_output(
            ['git', '-C', str(root), 'rev-parse', 'HEAD'], text=True).strip()
            for label, root in [('baseline', args.baseline_dir), ('master', args.master_dir)]},
        'benchmarks': {},
    }
    if plan and results['modules'] != plan['modules']:
        raise ValueError('Binaries differ from the shared build')
    configure_affinity(output, inventory, args.private_key.resolve())
    def run(spec, module, directory):
        value = run_one(spec, module, directory, datasets,
                        inventory, args.private_key.resolve(), remote_config)
        if results.setdefault('redis', value['redis_version']) != value['redis_version']:
            raise ValueError('Redis version changed during comparison')
        return value

    return run_pairs(specs, modules, output, run, results,
                     max_retries=args.max_retries, abort_on=(RemoteResetError,), fixed_pairs=args.pairs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('provision', 'run', 'destroy'))
    parser.add_argument('--state', type=Path, required=True)
    parser.add_argument('--benchmarks-dir', type=Path)
    parser.add_argument('--private-key', type=Path)
    parser.add_argument('--baseline-dir', type=Path)
    parser.add_argument('--master-dir', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--plan', type=Path)
    parser.add_argument('--pairs', type=int, choices=range(1, 11),
                        help='Fixed number of measurement pairs; overrides conditional retries')
    parser.add_argument('--max-retries', type=int, choices=range(4), default=3)
    parser.add_argument('--shard', type=int, default=0)
    args = parser.parse_args()
    required = {'provision': ['benchmarks_dir'], 'run': ['private_key', 'baseline_dir', 'master_dir', 'output'],
                'destroy': []}[args.command]
    if any(getattr(args, name) is None for name in required):
        parser.error(f'{args.command} requires: {", ".join(required)}')
    if args.command == 'provision':
        provision(args.state, args.benchmarks_dir, args.shard)
    elif args.command == 'destroy':
        destroy(args.state)
    else:
        return compare(args)
    return 0


def run_remote_runner():
    # TSBS downloads replace /tmp binaries each run, so add affinity at command construction.
    from redisbench_admin.run import common
    from redisbench_admin.cli import main as runner_main

    from concurrent.futures import ThreadPoolExecutor
    from redisbench_admin.run_remote import remote_client
    original_run = remote_client.run_remote_benchmark
    def instrument(ip, user, keyfile, remote_results, local_results, commands, *args, **kwargs):
        if not any('TS.MGET' in command or 'tsbs_run_queries_redistimeseries' in command for command in commands):
            return original_run(ip, user, keyfile, remote_results, local_results, commands, *args, **kwargs)
        inv = json.loads(os.environ['MRANGE_INVENTORY'])
        script = Path(__file__).with_name('mrange_snapshot.py').read_text()
        def shell(role, cmd):
            output, = remote_commands(inv, keyfile, ['sudo -n bash -c ' + shlex.quote(cmd)], role+'_public_ip')
            return output
        def start(role):
            cpus = inv[role+'_cpulist']
            selector = '-a -C ' + shlex.quote(cpus)
            if role == 'server':
                selector = '-p "$(redis-cli -p ' + str(inv['port']) + ' --raw INFO server | sed -n \'s/^process_id://p\' | tr -d \'[:space:]\')"'
            shell(role, 'set -e; perf=$(cat /tmp/mrange-perf-path); nohup "$perf" record -k mono -e cpu-clock -F 199 '
                  + selector + ' -o /tmp/comparison.data </dev/null >/tmp/comparison-perf.log 2>&1 & echo $! >/tmp/comparison.pid')
        def snapshot(role):
            return json.loads(shell(role, 'python3 -c ' + shlex.quote(script) + ' ' + shlex.join(
                [role, str(inv['port']), inv[role+'_cpulist'], os.environ['PROFILE_OP']])))
        def stop(role):
            report = shell(role, 'set -e; pid=$(cat /tmp/comparison.pid); kill -INT "$pid"; '
                           'for i in {1..100}; do test -e /proc/$pid && sleep .05 || break; done; '
                           '"$(cat /tmp/mrange-perf-path)" report --stdio --percent-limit 0.5 '
                           '--sort comm,dso,symbol -i /tmp/comparison.data')
            Path('perf-'+role+'.txt').write_text(report)
            if role == 'server':
                pid = shell(role, 'redis-cli -p ' + str(inv['port']) + ' --raw INFO server').split('process_id:')[1].splitlines()[0].strip()
                script = Path(__file__).with_name('mget_owner.py').read_text()
                # Preserve samples and command boundaries for offline validation.
                data = shell(role, 'python3 -c ' + shlex.quote(script) + ' ' + str(int(pid)) + ' "$(cat /tmp/mrange-perf-path)" 2>&1 || true')
                Path('mget-owner.txt').write_text(data)
        sampler = Path(__file__).with_name('mget_cpu_sample.py').read_text()
        sample_command = 'python3 -c ' + shlex.quote(sampler) + ' ' + shlex.quote(inv['server_cpulist'])
        shell('server', 'sysctl -qw kernel.sched_schedstats=1')
        started = time.monotonic()
        deadline = started + 1800
        gate = dict(samples=[], waits=0, passed=False)
        while True:
            load = float(shell('server', sample_command))
            now = time.monotonic()
            gate['samples'].append(load)
            gate['elapsed_seconds'] = now - started
            gate['passed'] = now <= deadline and load < 80
            Path('cpu-gate.txt').write_text(json.dumps(gate))
            if gate['passed']:
                break
            if deadline - now < 36:
                raise TimeoutError('No qualifying CPU sample within the 30-minute gate')
            gate['waits'] += 1
            time.sleep(30)
        roles = ('server','client')
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(start, roles))
            before = dict(zip(roles, pool.map(snapshot, roles)))
            pid = shell('server', 'redis-cli -p ' + str(inv['port']) + ' --raw INFO server').split('process_id:')[1].splitlines()[0].strip()
            shell('server', 'LC_ALL=C python3 /tmp/mget_pmu.py start ' + str(int(pid)))
            try:
                result = original_run(ip, user, keyfile, remote_results, local_results, commands, *args, **kwargs)
            finally:
                pmu = shell('server', 'LC_ALL=C python3 /tmp/mget_pmu.py stop ' + str(int(pid)))
                Path('mget-pmu.txt').write_text(pmu)
                after = dict(zip(roles, pool.map(snapshot, roles)))
                Path('probe.txt').write_text(json.dumps(dict(before=before, after=after)))
                list(pool.map(stop, roles))
        return result
    remote_client.run_remote_benchmark = instrument
    original = common.prepare_tsbs_benchmark_command
    def pinned_command(*args, **kwargs):
        command, _ = original(*args, **kwargs)
        command = ['taskset', '-c', os.environ['BENCHMARK_CLIENT_CPUS'], *command]
        return command, shlex.join(command)
    common.prepare_tsbs_benchmark_command = pinned_command
    sys.argv = [sys.argv[0], *sys.argv[2:]]
    return runner_main()


if __name__ == '__main__':
    raise SystemExit(run_remote_runner() if sys.argv[1:2] == ['runner'] else main())
