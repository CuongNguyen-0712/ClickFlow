from types import SimpleNamespace
import pytest
from benchmarks.e2_partitions import WorkerLayout, summarize


def test_worker_layout_restores_original_worker_two_state():
    actions = []
    state = {"running": True}
    def run(compose, *args, **kwargs):
        actions.append(args)
        if args[0] == "stop":
            state["running"] = False
        elif args[0] == "start":
            state["running"] = True
        return SimpleNamespace(stdout="id" if state["running"] else "")
    layout = WorkerLayout([], "http://localhost:8090/json/", run=run,
                          fetch=lambda: {"aliveworkers": 2 if state["running"] else 1})
    layout.set_workers(1)
    assert not state["running"]
    layout.restore()
    assert state["running"]
    assert all("spark-worker-1" not in action for action in actions)


def test_summary_requires_three_real_trials_in_every_matrix_cell():
    trials = [{"partitions": p, "workers": w, "repetition": r, "status": "passed",
               "bronze_records_per_second": float(r), "final_offset_lag": 0}
              for p in (1, 3, 6, 12) for w in (1, 2) for r in (1, 2, 3)]
    result = summarize(trials, 3)
    assert len(result) == 8
    assert all(row["mean_bronze_records_per_second"] == 2 for row in result)
    assert all(row["stdev_bronze_records_per_second"] == 1 for row in result)
    with pytest.raises(ValueError):
        summarize(trials[:-1], 3)
    trials[0]["final_offset_lag"] = 1
    with pytest.raises(ValueError):
        summarize(trials, 3)


@pytest.mark.parametrize("initial, desired", [(True, 1), (False, 2)])
def test_cleanup_restores_actual_worker_state_after_transport_error(initial, desired):
    state = {"running": initial, "fail_once": True}
    actions = []
    def run(compose, *args, **kwargs):
        actions.append(args)
        if args[0] in ("start", "stop"):
            state["running"] = args[0] == "start"
            if state["fail_once"]:
                state["fail_once"] = False
                raise RuntimeError("state changed but transport timed out")
        return SimpleNamespace(stdout="id" if state["running"] else "")
    def snapshot():
        assert state["running"] is initial, "worker was not restored"
        return {"aliveworkers": 2 if state["running"] else 1}
    layout = WorkerLayout([], "http://localhost:8090/json/", run=run, fetch=snapshot)
    with pytest.raises(RuntimeError):
        layout.set_workers(desired)
    layout.restore()
    assert state["running"] is initial
    assert actions[-1][0] == ("start" if initial else "stop")
