const { spawn, spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');

const directory = fs.mkdtempSync(path.join(process.env.RUNNER_TEMP, 'runner-health-'));
const script = path.join(__dirname, 'monitor.py');
const args = [script, directory];
// Verify that the artifact service has a baseline before starting the workload.
const baseline = spawnSync('/usr/bin/python3', [...args, '--baseline'], { stdio: 'inherit' });
if (baseline.error || baseline.status !== 0) {
  throw new Error('Could not publish the initial runner health checkpoint');
}
const log = fs.openSync(path.join(directory, 'monitor.log'), 'a');
const child = spawn('/usr/bin/python3', args, { detached: true, stdio: ['ignore', log, log] });
child.unref();
fs.closeSync(log);
fs.appendFileSync(process.env.GITHUB_STATE, 'monitorPid=' + child.pid + os.EOL);

// Independent of the GitHub artifact client and its credentials.
const heartbeatPython = path.join(process.env.RUNNER_TEMP, 'diagnostic-aws', 'bin', 'python');
const heartbeat = path.join(__dirname, 'heartbeat.py');
const heartbeatArgs = [heartbeat, directory];
const heartbeatBaseline = spawnSync(heartbeatPython, [...heartbeatArgs, '--baseline'], { stdio: 'inherit' });
if (heartbeatBaseline.error || heartbeatBaseline.status !== 0) {
  process.kill(child.pid, 'SIGTERM');
  throw new Error('Independent S3 heartbeat baseline failed');
}
const heartbeatLog = fs.openSync(path.join(directory, 'heartbeat.log'), 'a');
const heartbeatChild = spawn(heartbeatPython, heartbeatArgs,
  { detached: true, stdio: ['ignore', heartbeatLog, heartbeatLog] });
heartbeatChild.unref();
fs.closeSync(heartbeatLog);
fs.appendFileSync(process.env.GITHUB_STATE, 'heartbeatPid=' + heartbeatChild.pid + os.EOL);
