import subprocess
import threading
import time
from pathlib import Path

import pytest

from orkestrate.config import canonical_repo_name
from orkestrate.queue import GlobalQueue, OrchestratorError, Queue, detect_host_budget
from orkestrate.store import LOG_SECTION, Campaign

CAMPAIGN_MD = """# Test campaign

## Categories

- **ARCH**: architecture and representation.
- **DATA**: datasets and synthetic controls.

## Theses

## T1 Sparse routing matches dense quality at lower compute

## T2 Gains survive controlled ablations
"""

TEST_CFG = {
    "budget": {"gpu": 1, "cpu": 44, "mem_gb": 210, "io": 2},
    "safety": {"min_free_mem_gb": 16, "check_nvidia_smi": False},
    "reservation_wait_min": 15,
    "campaigns": {},
}


def sh(root: Path, *args: str) -> None:
    subprocess.run(list(args), cwd=root, check=True, capture_output=True)


def make_repo_campaign(base: Path, name: str = "demo", md: str = CAMPAIGN_MD) -> Campaign:
    base.mkdir(parents=True, exist_ok=True)
    if not (base / ".git").exists():
        sh(base, "git", "init", "-q")
        sh(base, "git", "config", "user.email", "test@example.com")
        sh(base, "git", "config", "user.name", "Test User")
    root = base / "docs" / "experiments" / name
    root.mkdir(parents=True, exist_ok=True)
    (root / "campaign.md").write_text(md, encoding="utf-8")
    return Campaign.load(root)


def commit(c: Campaign) -> None:
    repo = c.root.parents[2]
    sh(repo, "git", "add", "-A")
    sh(repo, "git", "commit", "-qm", "test commit")


def make_gq(root: Path, *, gpus: int = 1, cpu: int = 44, mem_gb: int = 210, io: int = 2) -> GlobalQueue:
    cfg = {
        "budget": {"gpu": gpus, "cpu": cpu, "mem_gb": mem_gb, "io": io},
        "safety": {"min_free_mem_gb": 16, "check_nvidia_smi": False},
        "reservation_wait_min": 15,
        "campaigns": {},
    }
    return GlobalQueue(root, default_config=cfg)


def fake_handoff_lease(gq: GlobalQueue, seconds: float = 60.0) -> None:
    gq.write_lease(
        {
            "state": "handoff",
            "pid": 999999,
            "session_id": "test",
            "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "heartbeat_at": time.time(),
            "handoff_until": time.time() + seconds,
            "poll_seconds": 1.0,
        }
    )


def run_until(
    gq: GlobalQueue,
    keys: list[str],
    timeout: float = 20.0,
    available_gpus=None,
    **step_kw,
) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout:
        gq.step(
            available_gpus=available_gpus or (lambda: [0]),
            free_mem_gb=lambda: 200.0,
            **step_kw,
        )
        if all(gq.get(k).state in ("done", "failed") for k in keys):
            return
        time.sleep(0.15)
    raise TimeoutError(keys)


@pytest.fixture
def camp(tmp_path: Path) -> Campaign:
    return make_repo_campaign(tmp_path / "repo_demo", "demo")


def test_detect_host_budget_returns_valid_structure() -> None:
    cfg = detect_host_budget()
    assert cfg["budget"]["cpu"] >= 1
    assert cfg["budget"]["mem_gb"] >= 2
    assert cfg["budget"]["gpu"] >= 0
    assert cfg["budget"]["io"] == 2
    assert cfg["safety"]["min_free_mem_gb"] >= 1


def test_queue_fails_fast_when_orchestrator_not_running(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("DATA", "X", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)
    q = Queue(camp, tmp_path / "q", default_config=TEST_CFG)
    with pytest.raises(OrchestratorError) as exc:
        q.add(e.id, "j1", "cpu", "true")
    assert exc.value.code == "ORCHESTRATOR_NOT_RUNNING"
    assert q.load() == {}


def test_queue_runs_jobs_in_order_and_isolates_cuda(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("DATA", "X", "o", "c", thesis=["T1"])
    commit(camp)
    q = Queue(camp, tmp_path / "q", default_config=TEST_CFG)
    fake_handoff_lease(q.g)
    with pytest.raises(AssertionError):
        q.add(e.id, "early", "cpu", "true")
    camp.move(camp.get(e.id), "active")
    camp.append_ledger(e.id, "approved", "human")

    j_train = q.add(e.id, "train", "gpu", 'echo "GPU=$CUDA_VISIBLE_DEVICES"; echo \'{"loss": 0.42}\'')
    j_train2 = q.add(e.id, "train2", "gpu", "true")
    j_eval = q.add(
        e.id,
        "eval",
        "cpu",
        'echo "CUDA=[$CUDA_VISIBLE_DEVICES] CPUS=$ORKESTRATE_CPUS"; echo \'{"acc": 0.91}\'',
        after=["train"],
    )
    j_bad = q.add(e.id, "bad", "cpu", "exit 3")

    run_until(q.g, [j_train.key, j_train2.key, j_eval.key, j_bad.key])
    assert q.get("train").state == "done" and q.get("eval").state == "done"
    assert q.get("bad").state == "failed" and q.get("bad").exit == 3
    assert q.get("eval").started >= q.get("train").finished
    assert "GPU=0" in q.g.log_path(q.get("train")).read_text(encoding="utf-8")
    assert "CUDA=[] CPUS=8" in q.g.log_path(q.get("eval")).read_text(encoding="utf-8")

    log = camp.get(e.id).sections[LOG_SECTION]
    assert '{"loss": 0.42}' in log and "`bad` failed (exit 3" in log
    evs, _ = q.g.read_events(0)
    kinds = [ev["kind"] for ev in evs]
    assert "failed" in kinds and "experiment_idle" in kinds


def test_multi_gpu_slot_assignment_and_multi_gpu_job(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("ARCH", "MultiGPU", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)

    gq = make_gq(tmp_path / "q", gpus=2, cpu=32, mem_gb=128, io=2)
    fake_handoff_lease(gq)

    # Two 1-GPU jobs should run concurrently on GPU 0 and GPU 1
    j0 = gq.add(camp, e.id, "g0", 'echo "DEV=$CUDA_VISIBLE_DEVICES"; sleep 1', profile="gpu")
    j1 = gq.add(camp, e.id, "g1", 'echo "DEV=$CUDA_VISIBLE_DEVICES"; sleep 1', profile="gpu")
    j2 = gq.add(camp, e.id, "g2", 'echo "DEV=$CUDA_VISIBLE_DEVICES"', profile="gpu")

    launched = gq.step(available_gpus=lambda: [0, 1], free_mem_gb=lambda: 120.0)
    assert {j.job for j in launched} == {"g0", "g1"}
    assert sorted(gq.get(j0.key).gpu_ids + gq.get(j1.key).gpu_ids) == [0, 1]
    assert gq.get(j2.key).state == "queued"

    run_until(gq, [j0.key, j1.key, j2.key], available_gpus=lambda: [0, 1])
    assert "DEV=0" in gq.log_path(gq.get(j0.key)).read_text(encoding="utf-8")
    assert "DEV=1" in gq.log_path(gq.get(j1.key)).read_text(encoding="utf-8")

    # A 2-GPU job should receive both GPUs ("0,1")
    j_ddp = gq.add(camp, e.id, "ddp", 'echo "DEV=$CUDA_VISIBLE_DEVICES"', profile="gpu", gpu=2, cpu=16, mem_gb=64)
    run_until(gq, [j_ddp.key], available_gpus=lambda: [0, 1])
    assert gq.get(j_ddp.key).gpu_ids == [0, 1]
    assert "DEV=0,1" in gq.log_path(gq.get(j_ddp.key)).read_text(encoding="utf-8")


def test_multi_repo_same_campaign_name_no_collision(tmp_path: Path) -> None:
    c_alpha = make_repo_campaign(tmp_path / "repo_alpha", "baselines")
    c_beta = make_repo_campaign(tmp_path / "repo_beta", "baselines")

    ea = c_alpha.new("DATA", "Alpha", "o", "c", priority="P2", thesis=["T1"])
    eb = c_beta.new("DATA", "Beta", "o", "c", priority="P1", thesis=["T1"])
    for c, e in ((c_alpha, ea), (c_beta, eb)):
        c.move(e, "active")
        c.append_ledger(e.id, "approved", "human")
    commit(c_alpha)
    commit(c_beta)

    gq = make_gq(tmp_path / "q", gpus=1)
    fake_handoff_lease(gq)
    # Elevate repo_alpha/baselines above repo_beta/baselines despite P2 vs P1
    gq.set_campaign_policy("repo_alpha/baselines", tier="high")
    gq.set_campaign_policy("repo_beta/baselines", tier="low")

    ja = gq.add(c_alpha, ea.id, "train", "pwd > alpha.txt", profile="gpu")
    jb = gq.add(c_beta, eb.id, "train", "pwd > beta.txt", profile="gpu")

    assert ja.key == "repo_alpha__baselines__train"
    assert jb.key == "repo_beta__baselines__train"
    assert set(gq.load_repos()) == {"repo_alpha", "repo_beta"}

    # High-tier repo_alpha/baselines beats low-tier repo_beta/baselines
    assert [j.key for j in gq.ordered()] == [ja.key, jb.key]

    # Pause only repo_beta/baselines
    gq.set_campaign_policy("repo_beta/baselines", paused=True)
    run_until(gq, [ja.key])
    assert (tmp_path / "repo_alpha" / "alpha.txt").read_text(encoding="utf-8").strip() == str(
        (tmp_path / "repo_alpha").resolve()
    )
    assert gq.get(jb.key).state == "queued"

    gq.set_campaign_policy("repo_beta/baselines", paused=False)
    run_until(gq, [jb.key])
    assert (tmp_path / "repo_beta" / "beta.txt").read_text(encoding="utf-8").strip() == str(
        (tmp_path / "repo_beta").resolve()
    )
    assert "`train` done" in c_alpha.get(ea.id).sections[LOG_SECTION]
    assert "`train` done" in c_beta.get(eb.id).sections[LOG_SECTION]


def test_git_worktree_shares_canonical_repo_name(tmp_path: Path) -> None:
    main_repo = tmp_path / "my-ml-repo"
    c = make_repo_campaign(main_repo, "camp_a")
    commit(c)
    wt = tmp_path / "wt-feature"
    sh(main_repo, "git", "worktree", "add", "-q", "-b", "feat", str(wt))
    assert canonical_repo_name(main_repo) == "my_ml_repo"
    assert canonical_repo_name(wt) == "my_ml_repo"


def test_pathspec_dirty_check_and_toml_excludes(camp: Campaign, tmp_path: Path) -> None:
    repo = camp.root.parents[2]
    e = camp.new("DATA", "DirtyCheck", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)

    gq = make_gq(tmp_path / "q")
    fake_handoff_lease(gq)

    # Uncommitted edits inside docs/experiments/ are ALLOWED
    (camp.root / "notes.txt").write_text("scratch note\n", encoding="utf-8")
    j_ok = gq.add(camp, e.id, "ok1", "true", profile="cpu-light")
    assert j_ok.state == "queued"

    # Uncommitted code in ANY directory (e.g. models/, crates/, configs/) is REFUSED
    (repo / "models").mkdir()
    (repo / "models" / "net.py").write_text("x = 1\n", encoding="utf-8")
    with pytest.raises(AssertionError, match="uncommitted changes"):
        gq.add(camp, e.id, "bad_dirty", "true", profile="cpu-light")
    (repo / "models" / "net.py").unlink()

    # Custom dirty_exclude in .orkestrate.toml lets notebooks/ stay dirty
    (repo / ".orkestrate.toml").write_text('dirty_exclude = ["notebooks"]\n', encoding="utf-8")
    commit(camp)
    (repo / "notebooks").mkdir()
    (repo / "notebooks" / "explore.ipynb").write_text("{}\n", encoding="utf-8")
    j_nb = gq.add(camp, e.id, "ok_nb", "true", profile="cpu-light")
    assert j_nb.state == "queued"


def test_resource_bin_packing_and_parallel_download_with_heavy_cpu(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("DATA", "Pack", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)

    gq = make_gq(tmp_path / "q", gpus=1, cpu=44, mem_gb=210, io=2)
    fake_handoff_lease(gq)
    j_gpu = gq.add(camp, e.id, "g1", "sleep 2", profile="gpu")
    j_heavy1 = gq.add(camp, e.id, "h1", "sleep 2", profile="cpu-heavy")
    j_heavy2 = gq.add(camp, e.id, "h2", "sleep 2", profile="cpu-heavy")
    j_dl1 = gq.add(camp, e.id, "dl1", "sleep 2", profile="download")
    j_dl2 = gq.add(camp, e.id, "dl2", "sleep 2", profile="download")
    j_dl3 = gq.add(camp, e.id, "dl3", "sleep 2", profile="download")

    launched = gq.step(available_gpus=lambda: [0], free_mem_gb=lambda: 200.0)
    assert {j.job for j in launched} == {"g1", "h1", "dl1", "dl2"}
    assert gq.get(j_heavy2.key).state == "queued"
    assert gq.get(j_dl3.key).state == "queued"

    for k in (j_gpu.key, j_heavy1.key, j_dl1.key, j_dl2.key):
        gq.cancel(k)


def test_exceeds_host_budget_is_reported_as_blocked(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("DATA", "SmallHost", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)

    gq = make_gq(tmp_path / "q", gpus=0, cpu=8, mem_gb=16, io=2)
    fake_handoff_lease(gq)
    j = gq.add(camp, e.id, "too_big", "true", profile="cpu-heavy")
    reason = gq.blocked(j, gq.load())
    assert "exceeds host budget" in reason
    assert gq.step(free_mem_gb=lambda: 16.0) == []


def test_live_ram_guard_skips_launch(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("DATA", "Ram", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)
    gq = make_gq(tmp_path / "q")
    fake_handoff_lease(gq)
    j = gq.add(camp, e.id, "bigmem", "true", profile="cpu-heavy")
    launched = gq.step(available_gpus=lambda: [0], free_mem_gb=lambda: 50.0)
    assert launched == []
    assert gq.get(j.key).state == "queued"
    evs, _ = gq.read_events(0)
    assert any(ev["kind"] == "mem_pressure" for ev in evs)


def test_watch_loop_lease_and_event_wakeup(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("DATA", "Watch", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)

    gq = make_gq(tmp_path / "q")
    result_box: list = []

    def _run_watch() -> None:
        res = gq.watch(
            poll=0.1,
            max_wait=10.0,
            handoff_seconds=30.0,
            available_gpus=lambda: [0],
            free_mem_gb=lambda: 200.0,
        )
        result_box.append(res)

    t = threading.Thread(target=_run_watch, daemon=True)
    t.start()

    for _ in range(50):
        alive, reason, _ = gq.orchestrator_status()
        if alive and reason == "running":
            break
        time.sleep(0.05)
    assert gq.orchestrator_status()[0]

    j = gq.add(camp, e.id, "quick", 'echo \'{"ok": 1}\'', profile="cpu-light")
    t.join(timeout=10.0)
    assert not t.is_alive()
    assert result_box and "experiment_idle" in result_box[0].reason
    assert gq.get(j.key).state == "done"

    alive, reason, _ = gq.orchestrator_status()
    assert alive and reason.startswith("handoff")

    gq.stop_orchestrator()
    assert not gq.orchestrator_status()[0]


def test_standalone_exec_and_mutual_exclusion(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("DATA", "Solo", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)

    gq = make_gq(tmp_path / "q")
    j = gq.exec_standalone(
        camp,
        e.id,
        "solo1",
        'echo \'{"solo": 42}\'',
        profile="cpu-light",
        poll=0.1,
        available_gpus=lambda: [0],
        free_mem_gb=lambda: 200.0,
    )
    assert j.state == "done" and j.mode == "standalone"
    assert '{"solo": 42}' in camp.get(e.id).sections[LOG_SECTION]

    j1 = gq.add(camp, e.id, "s1", 'echo \'{"step": 1}\'', profile="cpu-light", standalone=True)
    j2 = gq.add(camp, e.id, "s2", 'echo \'{"step": 2}\'', profile="cpu-light", after=[j1.job], standalone=True)
    done = gq.run_experiment(camp, e.id, poll=0.1, available_gpus=lambda: [0], free_mem_gb=lambda: 200.0)
    assert {x.job: x.state for x in done if x.job in ("s1", "s2")} == {"s1": "done", "s2": "done"}
    assert gq.get(j2.key).started >= gq.get(j1.key).finished

    fake_handoff_lease(gq)
    with pytest.raises(OrchestratorError) as exc:
        gq.exec_standalone(camp, e.id, "solo_blocked", "true", profile="cpu-light")
    assert exc.value.code == "ORCHESTRATOR_IS_RUNNING"


def test_anti_starvation_reservation_allows_orthogonal_backfill(camp: Campaign, tmp_path: Path) -> None:
    e_hi = camp.new("DATA", "Hi", "o", "c", priority="P1", thesis=["T1"])
    e_lo = camp.new("DATA", "Lo", "o", "c", priority="P3", thesis=["T1"])
    for e in (e_hi, e_lo):
        camp.move(e, "active")
        camp.append_ledger(e.id, "approved", "human")
    commit(camp)

    gq = make_gq(tmp_path / "q", gpus=1, cpu=32, mem_gb=200, io=2)
    gq.set_budget(reservation_wait_min=0)
    fake_handoff_lease(gq)

    j_run = gq.add(camp, e_hi.id, "running16", "sleep 2", profile="cpu", cpu=16)
    gq.step(available_gpus=lambda: [0], free_mem_gb=lambda: 200.0)
    assert gq.get(j_run.key).state == "running"

    j_big = gq.add(camp, e_hi.id, "wait24", "sleep 2", profile="cpu-heavy", cpu=24)
    j_small_cpu = gq.add(camp, e_lo.id, "small8", "sleep 2", profile="cpu", cpu=8)
    j_dl = gq.add(camp, e_lo.id, "dl_backfill", "sleep 2", profile="download")
    j_gpu = gq.add(camp, e_lo.id, "gpu_backfill", "sleep 2", profile="gpu")

    launched = gq.step(available_gpus=lambda: [0], free_mem_gb=lambda: 200.0)
    assert {j.job for j in launched} == {"dl_backfill", "gpu_backfill"}
    assert gq.get(j_big.key).state == "queued"
    assert gq.get(j_small_cpu.key).state == "queued"

    for k in (j_run.key, j_dl.key, j_gpu.key):
        gq.cancel(k)


def test_orchestrator_accounts_for_inflight_standalone_gpu(camp: Campaign, tmp_path: Path) -> None:
    e = camp.new("DATA", "Mix", "o", "c", thesis=["T1"])
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "human")
    commit(camp)

    gq = make_gq(tmp_path / "q", gpus=2, cpu=32, mem_gb=200, io=2)
    j_solo = gq.add(camp, e.id, "solo_gpu", "sleep 2", profile="gpu", standalone=True)
    gq.step(
        available_gpus=lambda: [0, 1],
        free_mem_gb=lambda: 200.0,
        scope_experiment=e.id,
        scope_campaign=camp.name,
        scope_repo="repo_demo",
    )
    assert gq.get(j_solo.key).state == "running"
    assert gq.get(j_solo.key).gpu_ids == [0]

    # Orchestrator starts mid-run on 2-GPU host -> assigns GPU 1 (not GPU 0!)
    fake_handoff_lease(gq)
    j_orch_gpu = gq.add(camp, e.id, "orch_gpu", "sleep 2", profile="gpu")
    j_orch_gpu2 = gq.add(camp, e.id, "orch_gpu2", "sleep 2", profile="gpu")
    launched = gq.step(available_gpus=lambda: [0, 1], free_mem_gb=lambda: 200.0)
    assert [j.job for j in launched] == ["orch_gpu"]
    assert gq.get(j_orch_gpu.key).gpu_ids == [1]
    assert gq.get(j_orch_gpu2.key).state == "queued"

    for k in (j_solo.key, j_orch_gpu.key):
        gq.cancel(k)


def test_heartbeat_flags_orchestrator_and_due_work(camp: Campaign, tmp_path: Path) -> None:
    a = camp.new("DATA", "A", "o", "c", thesis=["T1"])
    b = camp.new("DATA", "B", "o", "c", thesis=["T1"], priority="P3")
    camp.move(a, "active")
    camp.append_ledger(a.id, "approved", "human")
    commit(camp)
    q = Queue(camp, tmp_path / "q", default_config=TEST_CFG)

    acts = q.heartbeat(depth=1, runner_check=True)
    assert any("ORCHESTRATOR NOT RUNNING" in s for s in acts)
    assert any(s.startswith(f"{a.id} active with no jobs") for s in acts)

    fake_handoff_lease(q.g)
    q.add(a.id, "g", "gpu", "true")
    assert q.heartbeat(depth=1, runner_check=True) == []
    acts2 = q.heartbeat(depth=2, runner_check=True)
    assert any("want >= 2" in s for s in acts2)
    assert any(b.id in s for s in acts2)
