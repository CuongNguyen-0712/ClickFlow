from types import SimpleNamespace
import pytest
from benchmarks.e4a_broker import BrokerOutage, validate_load_window


def test_outage_stops_one_broker_once_and_restores_original_running_state():
    actions = []
    clock = [0]
    def run(compose, *args, **kwargs):
        actions.append(args)
        return SimpleNamespace(stdout="running-id")
    outage = BrokerOutage(["docker", "compose"], "kafka-2", 2, 5,
                          run=run, clock=lambda: clock[0])
    outage.require_running()
    assert outage.advance(0) == "before"
    assert outage.advance(2) == "outage"
    clock[0] = 6
    assert outage.advance(3) == "after"
    outage.restore()
    assert sum(action[0] == "stop" for action in actions) == 1
    assert sum(action[0] == "start" for action in actions) == 1
    assert all("kafka-1" not in action and "kafka-3" not in action for action in actions)


def test_cleanup_restarts_even_if_stop_command_failed_after_stopping_container():
    actions = []
    def run(compose, *args, **kwargs):
        actions.append(args)
        if args[0] == "stop":
            raise RuntimeError("stop connection timed out")
        return SimpleNamespace(stdout="running-id")
    outage = BrokerOutage([], "kafka-2", 1, 5, run=run)
    with pytest.raises(RuntimeError):
        outage.advance(1)
    outage.restore()
    assert actions[-1] == ("start", "kafka-2")


def test_load_must_continue_past_fault_and_recovery_window():
    validate_load_window(30000, 1000, 200, 120)
    for values in [(10, 9, 1, 5), (100, 1, 0, 5), (100, 1, 1, -1)]:
        with pytest.raises(ValueError):
            validate_load_window(*values)


@pytest.mark.parametrize("rate, duration", [(float("nan"), 120), (float("inf"), 120),
                                           (200, float("nan")), (200, float("inf"))])
def test_outage_window_rejects_nonfinite_timing_inputs(rate, duration):
    with pytest.raises(ValueError):
        validate_load_window(30000, 1000, rate, duration)
