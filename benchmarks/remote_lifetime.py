"""Scope remote driver lifetime and cancellation to a unique benchmark process group."""
import re
import shlex

from benchmarks.ingestion_common import finite_timeout


def checked_remote(remote):
    if not re.fullmatch(r"/tmp/clickflow-probe-[a-f0-9]{32}", remote):
        raise ValueError("Remote guard requires a unique benchmark directory")
    return remote


def remote_lifetime_command(remote, seconds, command):
    checked_remote(remote)
    finite_timeout(seconds)
    # GNU timeout creates its own process group; its PID is retained across exec.
    guarded = ["/usr/bin/timeout", "--signal=TERM", "--kill-after=10s", f"{seconds}s", *command]
    return ["sh", "-c", f"echo $$ > {shlex.quote(remote + '/guard.pid')}; exec " + shlex.join(guarded)]


def signal_guard(compose, remote, *, force=False):
    from benchmarks.spark_probe_host import compose_run

    checked_remote(remote)
    number = 9 if force else 15
    script = f"""
import os, signal
from pathlib import Path
remote = {remote!r}
pid_file = Path(remote + "/guard.pid")
if not pid_file.exists():
    print("not-started")
    raise SystemExit(0)
pid = int(pid_file.read_text())
if pid <= 1:
    raise RuntimeError("Invalid benchmark guard PID")
try:
    command = Path(f"/proc/{{pid}}/cmdline").read_bytes().replace(b"\\0", b" ").decode()
except FileNotFoundError:
    print("already-exited")
    raise SystemExit(0)
if not command.split()[0].endswith("/timeout") or remote not in command or os.getpgid(pid) != pid:
    raise RuntimeError("Refusing to signal a process outside this benchmark guard")
os.killpg(pid, {int(number)})
print("signalled-benchmark-group", pid)
"""
    return compose_run(compose, "exec", "-T", "spark-master", "python3", "-c", script, timeout=15)
