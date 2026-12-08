for (const value of [process.env.STATE_monitorPid, process.env.STATE_heartbeatPid]) {
  const pid = Number(value);
  if (Number.isInteger(pid) && pid > 0) {
    try {
      process.kill(pid, 'SIGTERM');
    } catch (error) {
      if (error.code !== 'ESRCH') throw error;
    }
  }
}
