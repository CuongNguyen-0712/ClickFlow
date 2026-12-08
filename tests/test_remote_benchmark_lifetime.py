import pytest
from benchmarks.remote_lifetime import remote_lifetime_command, checked_remote


def test_remote_guard_has_a_unique_pid_file_hard_deadline_and_kill_grace():
    remote = "/tmp/clickflow-probe-" + "a" * 32
    command = remote_lifetime_command(remote, 2, ["python3", "-c", "print('safe')", remote])
    assert command[:2] == ["sh", "-c"]
    assert remote + "/guard.pid" in command[2]
    assert "/usr/bin/timeout --signal=TERM --kill-after=10s 2s" in command[2]
    with pytest.raises(ValueError):
        checked_remote("/tmp/anything")
    with pytest.raises(ValueError):
        remote_lifetime_command(remote, float("nan"), ["python3"])


def test_force_cleanup_uses_remote_linux_signal_numbers_on_windows_hosts(monkeypatch):
    from types import SimpleNamespace
    from benchmarks import spark_probe_host
    from benchmarks.remote_lifetime import signal_guard
    calls = []
    def fake(compose, *args, **kwargs):
        calls.append(args[-1])
        return SimpleNamespace(stdout="signalled")
    monkeypatch.setattr(spark_probe_host, "compose_run", fake)
    signal_guard([], "/tmp/clickflow-probe-" + "a" * 32, force=True)
    assert "os.killpg(pid, 9)" in calls[0]
