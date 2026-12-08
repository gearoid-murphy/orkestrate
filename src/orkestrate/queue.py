"""
Host-wide multi-repo, multi-GPU resource-aware job queue, Orchestrator watch loop, and standalone
single-experiment execution (docs/experiment_protocol.md section 6, docs/orchestrator_protocol.md).

All campaigns across repositories on a host share a single queue at `$ORKESTRATE_QUEUE_DIR`
(defaulting to `$XDG_STATE_HOME/orkestrate` or `~/.local/state/orkestrate`) backed by plain JSON/JSONL files:
no external infrastructure, no systemd service, and no detached background daemon.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import signal
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass, field
from pathlib import Path

from orkestrate.config import canonical_repo_name, default_queue_dir, load_repo_config, normalize_name
from orkestrate.store import (
    AGENT_APPROVABLE,
    PRIORITIES,
    Campaign,
    git,
    normalize_campaign_name,
    now,
    repo_root,
    short_id,
)

STATES: tuple[str, ...] = ("queued", "running", "done", "failed", "held", "cancelled")
TRACKS: tuple[str, ...] = ("gpu", "cpu", "io")
MODES: tuple[str, ...] = ("orchestrated", "standalone")
CAMPAIGN_TIERS: tuple[str, ...] = ("high", "normal", "low")
RESOURCE_KEYS: tuple[str, ...] = ("gpu", "cpu", "mem_gb", "io")
SUMMARY_CHARS = 1500

PROFILES: dict[str, dict[str, int]] = {
    "gpu": {"gpu": 1, "cpu": 8, "mem_gb": 32, "io": 0},
    "cpu-heavy": {"gpu": 0, "cpu": 24, "mem_gb": 64, "io": 0},
    "cpu": {"gpu": 0, "cpu": 8, "mem_gb": 24, "io": 0},
    "cpu-light": {"gpu": 0, "cpu": 2, "mem_gb": 8, "io": 0},
    "download": {"gpu": 0, "cpu": 2, "mem_gb": 4, "io": 1},
    "io": {"gpu": 0, "cpu": 2, "mem_gb": 4, "io": 1},
}

WAKE_EVENT_KINDS: tuple[str, ...] = ("failed", "experiment_idle", "blocked", "mem_pressure")


class OrchestratorError(RuntimeError):
    """Raised when an operation violates Orchestrator liveness / mutual-exclusion rules."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def global_queue_dir() -> Path:
    return default_queue_dir()


def make_job_key(campaign: str, job: str, repo: str = "") -> str:
    if "__" in job:
        return job
    norm_camp = normalize_campaign_name(campaign) if campaign else ""
    norm_repo = normalize_name(repo) if repo else ""
    if norm_repo and norm_camp:
        return f"{norm_repo}__{norm_camp}__{job}"
    if norm_camp:
        return f"{norm_camp}__{job}"
    return job


def derive_track(resources: dict[str, int]) -> str:
    if resources.get("gpu", 0) > 0:
        return "gpu"
    if resources.get("io", 0) > 0:
        return "io"
    return "cpu"


def resolve_resources(
    profile: str | None = None,
    track: str | None = None,
    *,
    gpu: int | None = None,
    cpu: int | None = None,
    mem_gb: int | None = None,
    io: int | None = None,
) -> tuple[str, str, dict[str, int]]:
    """Resolve `(profile_name, derived_track, resource_dict)` from profile/track plus optional overrides."""
    prof = profile or track or "cpu"
    assert prof in PROFILES, f"unknown profile {prof!r}; choose from {list(PROFILES)}"
    res = dict(PROFILES[prof])
    if gpu is not None:
        res["gpu"] = int(gpu)
    if cpu is not None:
        res["cpu"] = int(cpu)
    if mem_gb is not None:
        res["mem_gb"] = int(mem_gb)
    if io is not None:
        res["io"] = int(io)
    for k in RESOURCE_KEYS:
        assert res[k] >= 0, f"resource {k} must be >= 0 (got {res[k]})"
    return prof, derive_track(res), res


def detect_gpus() -> list[tuple[int, str]]:
    """Return `[(index, uuid), ...]` for all NVIDIA GPUs detected via `nvidia-smi`, or `[]`."""
    try:
        r = subprocess.run(
            ["nvidia-smi", "--query-gpu=index,uuid", "--format=csv,noheader"],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return []
    if r.returncode != 0:
        return []
    gpus: list[tuple[int, str]] = []
    for line in r.stdout.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) >= 2 and parts[0].isdigit():
            gpus.append((int(parts[0]), parts[1]))
    return gpus


def busy_gpu_uuids() -> set[str]:
    """Return GPU UUIDs that currently have active compute processes according to `nvidia-smi`."""
    try:
        r = subprocess.run(
            ["nvidia-smi", "--query-compute-apps=gpu_uuid,pid", "--format=csv,noheader"],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except (FileNotFoundError, subprocess.TimeoutExpired):
        return set()
    if r.returncode != 0:
        return set()
    busy: set[str] = set()
    for line in r.stdout.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if parts and parts[0]:
            busy.add(parts[0])
    return busy


def detect_host_budget() -> dict:
    """Auto-detect conservative initial host resource budget and safety config for a new queue."""
    cores = os.cpu_count() or 4
    if cores >= 16:
        cpu_budget = cores - 2
    elif cores >= 8:
        cpu_budget = cores - 1
    else:
        cpu_budget = cores

    try:
        import psutil

        total_gb = psutil.virtual_memory().total / (1024**3)
    except Exception:  # noqa: BLE001
        total_gb = 16.0

    mem_budget = max(2, int(total_gb * 0.85))
    min_free_mem = min(16, max(1, int(total_gb * 0.08)))
    n_gpus = len(detect_gpus())

    return {
        "budget": {"gpu": n_gpus, "cpu": cpu_budget, "mem_gb": mem_budget, "io": 2},
        "safety": {"min_free_mem_gb": min_free_mem, "check_nvidia_smi": n_gpus > 0},
        "reservation_wait_min": 15,
        "campaigns": {},
    }


def _parse_ts(s: str) -> float:
    if not s:
        return 0.0
    try:
        return time.mktime(time.strptime(s, "%Y-%m-%d %H:%M:%S"))
    except ValueError:
        return 0.0


def _atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)
            fh.write("\n")
        os.replace(tmp_name, path)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


@dataclass
class Job:
    id: str
    job: str
    track: str = "cpu"
    cmd: str = ""
    after: list[str] = field(default_factory=list)
    rank: int = 100
    state: str = "queued"
    queued: str = ""
    started: str = ""
    finished: str = ""
    exit: int | None = None
    pid: int | None = None
    commit: str = ""
    note: str = ""
    repo: str = ""
    campaign: str = ""
    workdir: str = ""
    campaign_root: str = ""
    branch: str = ""
    profile: str = "cpu"
    resources: dict[str, int] = field(default_factory=lambda: dict(PROFILES["cpu"]))
    gpu_ids: list[int] = field(default_factory=list)
    mode: str = "orchestrated"

    @property
    def key(self) -> str:
        return make_job_key(self.campaign, self.job, self.repo)

    @property
    def label(self) -> str:
        return f"{self.repo}/{self.campaign}" if self.repo else self.campaign

    @property
    def t_queued(self) -> float:
        return _parse_ts(self.queued)

    @property
    def t_finished(self) -> float:
        return _parse_ts(self.finished)

    @classmethod
    def from_dict(cls, raw: dict) -> Job:
        data = dict(raw)
        if "profile" not in data:
            data["profile"] = data.get("track", "cpu")
        if "resources" not in data or not isinstance(data["resources"], dict):
            prof = data["profile"] if data["profile"] in PROFILES else "cpu"
            data["resources"] = dict(PROFILES[prof])
        for k in RESOURCE_KEYS:
            data["resources"].setdefault(k, 0)
        if "mode" not in data:
            data["mode"] = "orchestrated"
        if "gpu_ids" not in data or not isinstance(data["gpu_ids"], list):
            data["gpu_ids"] = []
        valid = set(cls.__dataclass_fields__)
        return cls(**{k: v for k, v in data.items() if k in valid})


@dataclass
class WatchResult:
    reason: str
    events: list[dict]
    elapsed_s: float


class GlobalQueue:
    """Single host-wide resource-aware queue shared across repositories, campaigns, and git worktrees."""

    def __init__(self, root: Path | None = None, *, default_config: dict | None = None):
        self.root = root or global_queue_dir()
        self._default_cfg_template = default_config
        self._procs: dict[str, subprocess.Popen] = {}
        for d in ("jobs", "logs", "locks"):
            (self.root / d).mkdir(parents=True, exist_ok=True)
        if not self.config_path.exists():
            self.save_config(self._initial_config())

    @property
    def config_path(self) -> Path:
        return self.root / "config.json"

    @property
    def repos_path(self) -> Path:
        return self.root / "repos.json"

    @property
    def events_path(self) -> Path:
        return self.root / "events.jsonl"

    @property
    def orch_lock_path(self) -> Path:
        return self.root / "orchestrator.lock"

    @property
    def orch_lease_path(self) -> Path:
        return self.root / "orchestrator.json"

    @property
    def orch_state_path(self) -> Path:
        return self.root / "orchestrator_state.json"

    @property
    def sched_lock_path(self) -> Path:
        return self.root / "locks" / "scheduler.lock"

    # --------------------------------------------------------------------------------------------------- config & state

    def _initial_config(self) -> dict:
        if self._default_cfg_template is not None:
            return json.loads(json.dumps(self._default_cfg_template))
        return detect_host_budget()

    def load_config(self) -> dict:
        if self.config_path.exists():
            raw = json.loads(self.config_path.read_text(encoding="utf-8"))
        else:
            raw = self._initial_config()
        cfg = {
            "budget": {k: int(raw.get("budget", {}).get(k, 0)) for k in RESOURCE_KEYS},
            "safety": {
                "min_free_mem_gb": int(raw.get("safety", {}).get("min_free_mem_gb", 4)),
                "check_nvidia_smi": bool(raw.get("safety", {}).get("check_nvidia_smi", True)),
            },
            "reservation_wait_min": float(raw.get("reservation_wait_min", 15)),
            "campaigns": dict(raw.get("campaigns", {})),
        }
        return cfg

    def save_config(self, cfg: dict) -> None:
        _atomic_write_json(self.config_path, cfg)

    def load_repos(self) -> dict[str, dict]:
        if not self.repos_path.exists():
            return {}
        try:
            return json.loads(self.repos_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return {}

    def register_repo(self, repo_name: str, repo_dir: Path, docs_dir: Path) -> dict:
        norm = normalize_name(repo_name)
        repos = self.load_repos()
        entry = {
            "repo_root": str(repo_dir.resolve()),
            "docs_dir": str(docs_dir.resolve()),
            "last_seen": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        repos[norm] = entry
        _atomic_write_json(self.repos_path, repos)
        return entry

    def _normalize_policy_key(self, target: str) -> str:
        if "/" in target:
            r, c = target.split("/", 1)
            return f"{normalize_name(r)}/{normalize_campaign_name(c)}"
        return normalize_campaign_name(target)

    def campaign_policy(self, campaign: str, cfg: dict | None = None, *, repo: str = "") -> dict:
        cfg = cfg or self.load_config()
        campaigns = cfg.get("campaigns", {})
        norm_camp = normalize_campaign_name(campaign)
        norm_repo = normalize_name(repo) if repo else ""
        raw: dict = {}
        if norm_repo and f"{norm_repo}/{norm_camp}" in campaigns:
            raw = campaigns[f"{norm_repo}/{norm_camp}"]
        elif norm_camp in campaigns:
            raw = campaigns[norm_camp]
        pol = dict(raw)
        pol.setdefault("tier", "normal")
        pol.setdefault("paused", False)
        pol.setdefault("paused_profiles", [])
        return pol

    def set_campaign_policy(
        self,
        campaign: str,
        *,
        tier: str | None = None,
        paused: bool | None = None,
        pause_profiles: list[str] | None = None,
        resume_profiles: list[str] | None = None,
    ) -> dict:
        cfg = self.load_config()
        key = self._normalize_policy_key(campaign)
        pol = dict(cfg.get("campaigns", {}).get(key, {}))
        pol.setdefault("tier", "normal")
        pol.setdefault("paused", False)
        pol.setdefault("paused_profiles", [])
        if tier is not None:
            assert tier in CAMPAIGN_TIERS, f"tier must be one of {CAMPAIGN_TIERS}"
            pol["tier"] = tier
        if paused is not None:
            pol["paused"] = bool(paused)
        if pause_profiles:
            for p in pause_profiles:
                assert p in PROFILES, f"unknown profile {p!r}"
                if p not in pol["paused_profiles"]:
                    pol["paused_profiles"].append(p)
        if resume_profiles:
            pol["paused_profiles"] = [p for p in pol["paused_profiles"] if p not in resume_profiles]
        cfg.setdefault("campaigns", {})[key] = pol
        self.save_config(cfg)
        self.event("policy", f"campaign {key}: {pol}", campaign=key)
        return pol

    def set_budget(self, **kwargs: int | float | bool | None) -> dict:
        cfg = self.load_config()
        for k, v in kwargs.items():
            if v is None:
                continue
            if k in RESOURCE_KEYS:
                assert v >= 0, f"{k} must be >= 0"
                cfg["budget"][k] = int(v)
            elif k == "min_free_mem_gb":
                assert v >= 0, "min_free_mem_gb must be >= 0"
                cfg["safety"]["min_free_mem_gb"] = int(v)
            elif k == "check_nvidia_smi":
                cfg["safety"]["check_nvidia_smi"] = bool(v)
            elif k == "reservation_wait_min":
                assert v >= 0, "reservation_wait_min must be >= 0"
                cfg["reservation_wait_min"] = float(v)
        self.save_config(cfg)
        self.event("policy", f"budget updated: {cfg['budget']}")
        return cfg

    def load_orch_state(self) -> dict:
        if self.orch_state_path.exists():
            return json.loads(self.orch_state_path.read_text(encoding="utf-8"))
        return {"events_offset": 0, "notes": []}

    def save_orch_state(self, state: dict) -> None:
        _atomic_write_json(self.orch_state_path, state)

    @contextlib.contextmanager
    def _scheduler_lock(self) -> Iterator[None]:
        self.sched_lock_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.sched_lock_path, "a+") as fh:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    # ---------------------------------------------------------------------------------------------------- orchestrator

    def read_lease(self) -> dict | None:
        if not self.orch_lease_path.exists():
            return None
        try:
            return json.loads(self.orch_lease_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None

    def write_lease(self, data: dict) -> None:
        _atomic_write_json(self.orch_lease_path, data)

    def orchestrator_status(self, stale_seconds: float = 60.0) -> tuple[bool, str, dict | None]:
        """Return `(is_alive, status_reason, lease_dict)`."""
        lease = self.read_lease()
        self.orch_lock_path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.orch_lock_path, "a+") as fh:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                if lease and lease.get("heartbeat_at"):
                    age = time.time() - float(lease["heartbeat_at"])
                    if age > stale_seconds:
                        return False, f"orchestrator heartbeat stale ({age:.0f}s > {stale_seconds:.0f}s)", lease
                return True, "running", lease
            else:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

        if not lease:
            return False, "no orchestrator lease found", None
        st = lease.get("state", "unknown")
        if st == "handoff":
            rem = float(lease.get("handoff_until", 0.0)) - time.time()
            if rem > 0:
                return True, f"handoff ({rem:.0f}s remaining)", lease
            return False, "orchestrator handoff window expired without re-arming watch", lease
        if st == "stopped":
            return False, "orchestrator stopped", lease
        return False, f"orchestrator not running (last state={st}, pid={lease.get('pid')})", lease

    def require_orchestrator(self) -> None:
        alive, reason, _ = self.orchestrator_status()
        if not alive:
            raise OrchestratorError(
                "ORCHESTRATOR_NOT_RUNNING",
                f"ERROR [ORCHESTRATOR_NOT_RUNNING]: The host orchestrator is not running ({reason}).\n"
                "Do not start the orchestrator from a campaign session.\n"
                "Report this error to the human immediately so they can start the Orchestrator session "
                "(`orkestrate queue watch`) or authorize a standalone single-experiment run.",
            )

    def require_no_orchestrator(self) -> None:
        alive, reason, lease = self.orchestrator_status()
        if alive:
            pid = lease.get("pid") if lease else None
            raise OrchestratorError(
                "ORCHESTRATOR_IS_RUNNING",
                f"ERROR [ORCHESTRATOR_IS_RUNNING]: Host orchestrator is active ({reason}, pid={pid}).\n"
                "Submit normally with `orkestrate campaign queue` instead of standalone mode so the orchestrator "
                "can coordinate host resources (pass --force only in emergencies).",
            )

    def stop_orchestrator(self) -> str:
        """Mark the orchestrator stopped and send SIGTERM to an active watch process if present."""
        lease = self.read_lease() or {}
        pid = lease.get("pid")
        alive, reason, _ = self.orchestrator_status()
        if pid and pid != os.getpid() and pid_alive(pid):
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGTERM)
        lease.update({"state": "stopped", "stopped_at": time.strftime("%Y-%m-%d %H:%M:%S"), "handoff_until": 0.0})
        self.write_lease(lease)
        self.event("orchestrator_stopped", f"stopped (was {reason}, pid={pid})")
        return f"stopped (was {reason})" if alive else f"marked stopped (was {reason})"

    # ------------------------------------------------------------------------------------------------------- store

    def path(self, key: str) -> Path:
        return self.root / "jobs" / f"{key}.json"

    def log_path(self, j: Job) -> Path:
        repo_part = j.repo or "_default"
        camp_part = j.campaign or "_default"
        d = self.root / "logs" / repo_part / camp_part
        d.mkdir(parents=True, exist_ok=True)
        return d / f"{j.job}.log"

    def exit_path(self, j: Job) -> Path:
        repo_part = j.repo or "_default"
        camp_part = j.campaign or "_default"
        d = self.root / "logs" / repo_part / camp_part
        d.mkdir(parents=True, exist_ok=True)
        return d / f"{j.job}.exit"

    def load(self, campaign: str | None = None, repo: str | None = None) -> dict[str, Job]:
        out: dict[str, Job] = {}
        norm_camp = normalize_campaign_name(campaign) if campaign else None
        norm_repo = normalize_name(repo) if repo else None
        for p in sorted((self.root / "jobs").glob("*.json")):
            j = Job.from_dict(json.loads(p.read_text(encoding="utf-8")))
            if norm_repo is not None and j.repo != norm_repo:
                continue
            if norm_camp is not None and j.campaign != norm_camp:
                continue
            out[p.stem] = j
        return out

    def resolve_key(self, name: str, campaign: str | None = None, repo: str | None = None) -> str:
        """Resolve a job key from full `<repo>__<camp>__<job>`, `<repo>/<camp>:<job>`, `<camp>:<job>`, or `<job>`."""
        if self.path(name).exists():
            return name
        if "/" in name and ":" in name:
            rpart, rest = name.split("/", 1)
            cpart, jpart = rest.split(":", 1)
            k = make_job_key(cpart, jpart, rpart)
            if self.path(k).exists():
                return k
        if ":" in name and "__" not in name:
            cpart, jpart = name.split(":", 1)
            if repo:
                k = make_job_key(cpart, jpart, repo)
                if self.path(k).exists():
                    return k
            k2 = make_job_key(cpart, jpart)
            if self.path(k2).exists():
                return k2
            matches = [
                k for k, j in self.load().items() if j.campaign == normalize_campaign_name(cpart) and j.job == jpart
            ]
            if len(matches) == 1:
                return matches[0]
            if len(matches) > 1:
                raise KeyError(f"ambiguous job {name!r}; specify one of {matches}")
        if campaign and repo:
            k = make_job_key(campaign, name, repo)
            if self.path(k).exists():
                return k
        if campaign:
            k = make_job_key(campaign, name)
            if self.path(k).exists():
                return k
            matches = [
                k
                for k, j in self.load(campaign=campaign, repo=repo).items()
                if j.job == name or k == name
            ]
            if len(matches) == 1:
                return matches[0]
            if len(matches) > 1:
                raise KeyError(f"ambiguous job {name!r}; specify one of {matches}")

        all_jobs = self.load()
        matches = [
            k
            for k, j in all_jobs.items()
            if k == name or j.job == name or f"{j.campaign}__{j.job}" == name
        ]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            raise KeyError(f"ambiguous job {name!r}; specify one of {matches}")
        raise KeyError(f"unknown job {name!r}")

    def get(self, name: str, campaign: str | None = None, repo: str | None = None) -> Job:
        key = self.resolve_key(name, campaign, repo)
        return Job.from_dict(json.loads(self.path(key).read_text(encoding="utf-8")))

    def save(self, j: Job) -> None:
        _atomic_write_json(self.path(j.key), asdict(j))

    def event(
        self,
        kind: str,
        detail: str,
        *,
        repo: str = "",
        campaign: str = "",
        job: str = "",
        exp_id: str = "",
    ) -> dict:
        rec = {
            "ts": time.strftime("%Y-%m-%d %H:%M:%S"),
            "kind": kind,
            "repo": repo,
            "campaign": campaign,
            "job": job,
            "exp_id": exp_id,
            "detail": detail,
        }
        with open(self.events_path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")
        return rec

    def read_events(self, offset: int = 0) -> tuple[list[dict], int]:
        if not self.events_path.exists():
            return [], 0
        with open(self.events_path, "rb") as fh:
            fh.seek(offset)
            raw = fh.read()
            new_offset = fh.tell()
        events = []
        for line in raw.decode("utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line:
                continue
            with contextlib.suppress(json.JSONDecodeError):
                events.append(json.loads(line))
        return events, new_offset

    # -------------------------------------------------------------------------------------------------- commands

    def _dirty_excludes(self, repo_dir: Path, c: Campaign) -> list[str]:
        repo_cfg = load_repo_config(repo_dir)
        excludes: list[str] = []
        try:
            rel_docs = str(c.root.parent.resolve().relative_to(repo_dir.resolve()))
            excludes.append(rel_docs)
        except ValueError:
            if repo_cfg.docs_dir:
                excludes.append(repo_cfg.docs_dir)
        for ex in repo_cfg.dirty_exclude:
            if ex and ex not in excludes:
                excludes.append(ex)
        return excludes

    def add(
        self,
        c: Campaign,
        eid: str,
        name: str,
        cmd: str,
        *,
        profile: str | None = None,
        track: str | None = None,
        after: list[str] | None = None,
        rank: int = 100,
        allow_dirty: bool = False,
        gpu: int | None = None,
        cpu: int | None = None,
        mem_gb: int | None = None,
        io: int | None = None,
        standalone: bool = False,
        force: bool = False,
        check_orchestrator: bool = True,
    ) -> Job:
        if check_orchestrator:
            if standalone:
                if not force:
                    self.require_no_orchestrator()
            else:
                self.require_orchestrator()

        assert not c.is_suspended, f"campaign {c.name!r} is suspended; lift suspension before queueing jobs"
        assert not c.is_draft, f"campaign {c.name!r} is a draft; agree theses before queueing jobs"

        prof, derived_track, res = resolve_resources(profile, track, gpu=gpu, cpu=cpu, mem_gb=mem_gb, io=io)

        repo_dir = repo_root(c.root)
        repo_cfg = load_repo_config(repo_dir)
        rname = canonical_repo_name(repo_dir, repo_cfg)
        self.register_repo(rname, repo_dir, c.root.parent)

        key = make_job_key(c.name, name, rname)
        assert not self.path(key).exists(), f"job {key} already exists"

        e = c.get(eid)
        assert e.status == "active", f"{e.id} is {e.status}, not active"

        resolved_after: list[str] = []
        for a in after or []:
            ak = self.resolve_key(a, c.name, rname)
            resolved_after.append(ak)

        excludes = self._dirty_excludes(repo_dir, c)
        pathspecs = [".", *(f":(exclude){p}" for p in excludes if p)]
        dirty = git(repo_dir, "status", "--porcelain", "--", *pathspecs).stdout.strip()
        assert allow_dirty or not dirty, f"uncommitted changes outside {excludes}:\n{dirty}"
        commit = git(repo_dir, "rev-parse", "--short", "HEAD").stdout.strip()
        branch = git(repo_dir, "rev-parse", "--abbrev-ref", "HEAD", check=False).stdout.strip()

        j = Job(
            id=e.id,
            job=name,
            repo=rname,
            campaign=c.name,
            workdir=str(repo_dir.resolve()),
            campaign_root=str(c.root.resolve()),
            branch=branch,
            profile=prof,
            track=derived_track,
            resources=res,
            cmd=cmd,
            after=resolved_after,
            rank=rank,
            state="queued",
            mode="standalone" if standalone else "orchestrated",
            queued=time.strftime("%Y-%m-%d %H:%M:%S"),
            commit=commit,
        )
        self.save(j)
        mode_tag = ", standalone" if standalone else ""
        res_desc = f"{prof} gpu={res['gpu']} cpu={res['cpu']} mem={res['mem_gb']}G io={res['io']}"
        e.append_log(
            f"queued `{name}` ({res_desc}{mode_tag})",
            f"```\n{cmd}\n```\ncommit `{commit}`" + (f", after {', '.join(after)}" if after else ""),
        )
        self.event(
            "queued",
            f"{j.key} [{j.id}] ({res_desc}{mode_tag})",
            repo=j.repo,
            campaign=j.campaign,
            job=j.key,
            exp_id=j.id,
        )
        return j

    def set_state(
        self,
        name: str,
        state: str,
        from_states: tuple[str, ...],
        campaign: str | None = None,
        repo: str | None = None,
    ) -> Job:
        j = self.get(name, campaign, repo)
        assert j.state in from_states, f"{j.key} is {j.state}"
        j.state = state
        self.save(j)
        self.event("state", f"{j.key} -> {state}", repo=j.repo, campaign=j.campaign, job=j.key, exp_id=j.id)
        return j

    def cancel(self, name: str, campaign: str | None = None, repo: str | None = None) -> Job:
        j = self.get(name, campaign, repo)
        if j.state == "running" and j.pid:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(j.pid, signal.SIGTERM)
            j.note = "cancelled while running (SIGTERM)"
        assert j.state in ("queued", "held", "running"), f"{j.key} is {j.state}"
        j.state = "cancelled"
        self.save(j)
        self.event(
            "cancelled",
            f"{j.key} [{j.id}] {j.note}".strip(),
            repo=j.repo,
            campaign=j.campaign,
            job=j.key,
            exp_id=j.id,
        )
        return j

    def retry(self, name: str, campaign: str | None = None, repo: str | None = None) -> Job:
        j = self.get(name, campaign, repo)
        assert j.state in ("failed", "cancelled"), f"{j.key} is {j.state}"
        self.exit_path(j).unlink(missing_ok=True)
        j.state, j.exit, j.pid, j.started, j.finished, j.note, j.gpu_ids = "queued", None, None, "", "", "", []
        self.save(j)
        self.event("retried", f"{j.key} [{j.id}]", repo=j.repo, campaign=j.campaign, job=j.key, exp_id=j.id)
        return j

    # ----------------------------------------------------------------------------------------------------- order

    def _load_campaign_cached(self, campaign_root: str, cache: dict[str, Campaign | None]) -> Campaign | None:
        if campaign_root not in cache:
            p = Path(campaign_root)
            try:
                cache[campaign_root] = Campaign.load(p) if (p / "campaign.md").exists() else None
            except Exception:  # noqa: BLE001
                cache[campaign_root] = None
        return cache[campaign_root]

    def _exp_meta(self, j: Job, camp_cache: dict[str, Campaign | None], exp_cache: dict[str, dict]) -> tuple[str, str]:
        """Return `(status, priority)` for job's experiment, safely cached per pass."""
        c = self._load_campaign_cached(j.campaign_root, camp_cache)
        if c is None:
            return "missing", "P9"
        if j.campaign_root not in exp_cache:
            exp_cache[j.campaign_root] = c.experiments()
        exps = exp_cache[j.campaign_root]
        e = exps.get(j.id)
        if e is None:
            sid = short_id(j.id)
            e = next((x for x in exps.values() if x.short_id == sid), None)
        if e is None:
            return "missing", "P9"
        return e.status, str(e.meta.get("priority", "P9"))

    def ordered(
        self,
        jobs: dict[str, Job] | None = None,
        track: str | None = None,
        campaign: str | None = None,
        repo: str | None = None,
        cfg: dict | None = None,
    ) -> list[Job]:
        jobs = self.load(campaign=campaign, repo=repo) if jobs is None else jobs
        cfg = cfg or self.load_config()
        camp_cache: dict[str, Campaign | None] = {}
        exp_cache: dict[str, dict] = {}
        norm_camp = normalize_campaign_name(campaign) if campaign else None
        norm_repo = normalize_name(repo) if repo else None

        def key(j: Job) -> tuple:
            _, pr = self._exp_meta(j, camp_cache, exp_cache)
            p_idx = PRIORITIES.index(pr) if pr in PRIORITIES else 99
            is_p0 = 0 if pr == "P0" else 1
            pol = self.campaign_policy(j.campaign, cfg, repo=j.repo)
            tier = pol.get("tier", "normal")
            tier_idx = CAMPAIGN_TIERS.index(tier) if tier in CAMPAIGN_TIERS else 1
            return (is_p0, tier_idx, p_idx, j.rank, j.t_queued)

        live = [
            j
            for j in jobs.values()
            if j.state in ("running", "queued", "held")
            and (track is None or j.track == track)
            and (norm_camp is None or j.campaign == norm_camp)
            and (norm_repo is None or j.repo == norm_repo)
        ]
        return sorted(live, key=lambda j: (j.state != "running", key(j)))

    def blocked(
        self,
        j: Job,
        jobs: dict[str, Job],
        cfg: dict | None = None,
        camp_cache: dict[str, Campaign | None] | None = None,
        exp_cache: dict[str, dict] | None = None,
    ) -> str:
        """Why a queued job cannot start yet (`''` when it can)."""
        if j.state != "queued":
            return j.state
        cfg = cfg or self.load_config()
        camp_cache = camp_cache if camp_cache is not None else {}
        exp_cache = exp_cache if exp_cache is not None else {}

        c = self._load_campaign_cached(j.campaign_root, camp_cache)
        if c is None:
            return f"campaign root missing ({j.campaign_root})"
        if c.is_suspended:
            return f"campaign {c.name} suspended"
        if c.is_draft:
            return f"campaign {c.name} draft"

        pol = self.campaign_policy(j.campaign, cfg, repo=j.repo)
        if j.mode == "orchestrated":
            if pol.get("paused"):
                return f"campaign {j.label} paused"
            if j.profile in (pol.get("paused_profiles") or []):
                return f"profile {j.profile} paused for {j.label}"

        status, _ = self._exp_meta(j, camp_cache, exp_cache)
        if status != "active":
            return f"{j.id} not active ({status})"

        bud = cfg.get("budget", {})
        over = [
            f"{k} {int(j.resources.get(k, 0))}>{int(bud.get(k, 0))}"
            for k in RESOURCE_KEYS
            if int(j.resources.get(k, 0)) > int(bud.get(k, 0))
        ]
        if over:
            return f"exceeds host budget ({', '.join(over)})"

        for a in j.after:
            dep = jobs.get(a) or jobs.get(make_job_key(j.campaign, a, j.repo)) or jobs.get(make_job_key(j.campaign, a))
            s = dep.state if dep else "missing"
            if s != "done":
                return f"after {a} ({s})"
        return ""

    def ready_at(self, j: Job, jobs: dict[str, Job]) -> float:
        times = [j.t_queued]
        for a in j.after:
            dep = jobs.get(a) or jobs.get(make_job_key(j.campaign, a, j.repo)) or jobs.get(make_job_key(j.campaign, a))
            if dep and dep.t_finished:
                times.append(dep.t_finished)
        return max(times)

    def used_resources(self, jobs: dict[str, Job] | None = None) -> dict[str, int]:
        jobs = self.load() if jobs is None else jobs
        used = {k: 0 for k in RESOURCE_KEYS}
        for j in jobs.values():
            if j.state == "running":
                for k in RESOURCE_KEYS:
                    used[k] += int(j.resources.get(k, 0))
        return used

    def free_gpu_ids(
        self,
        jobs: dict[str, Job],
        budget_gpu: int,
        *,
        check_nvidia_smi: bool = True,
        available_gpus: Callable[[], list[int]] | None = None,
    ) -> list[int]:
        """Return sorted list of GPU indices currently idle and unallocated by running jobs."""
        if budget_gpu <= 0:
            return []
        if available_gpus is not None:
            candidates = list(available_gpus())
        elif check_nvidia_smi:
            gpus = detect_gpus()
            if gpus:
                busy = busy_gpu_uuids()
                candidates = [idx for idx, uuid in gpus if uuid not in busy]
            else:
                candidates = list(range(budget_gpu))
        else:
            candidates = list(range(budget_gpu))

        allocated = {gid for j in jobs.values() if j.state == "running" for gid in j.gpu_ids}
        return sorted(gid for gid in candidates if gid not in allocated)

    # ---------------------------------------------------------------------------------------------------- execution

    def finish(self, j: Job, code: int | None, note: str = "") -> None:
        j.exit, j.finished = code, time.strftime("%Y-%m-%d %H:%M:%S")
        j.state = "done" if code == 0 else "failed"
        j.note = note
        self.save(j)
        last = ""
        log = self.log_path(j)
        if log.exists():
            for line in reversed(log.read_text(encoding="utf-8", errors="replace").splitlines()):
                if line.strip().startswith("{"):
                    last = line.strip()
                    break
        if len(last) > SUMMARY_CHARS:
            last = last[:SUMMARY_CHARS] + " …"
        wall = ""
        if j.started:
            s = _parse_ts(j.finished) - _parse_ts(j.started)
            wall = f", {int(s // 3600)}h {int(s % 3600 // 60):02d}m"
        try:
            c = Campaign.load(Path(j.campaign_root))
            e = c.get(j.id)
            body = f"log `{log}`" + (f"\n\n```json\n{last}\n```" if last else "") + (f"\n\n{note}" if note else "")
            e.append_log(f"`{j.job}` {j.state} (exit {code}{wall})", body)
        except Exception:  # noqa: BLE001
            pass

        self.event(
            "failed" if j.state == "failed" else "done",
            f"{j.key} [{j.id}] exit={code} {note}".strip(),
            repo=j.repo,
            campaign=j.campaign,
            job=j.key,
            exp_id=j.id,
        )
        jobs = self.load()
        if not any(
            x.id == j.id
            and x.campaign == j.campaign
            and x.repo == j.repo
            and x.state in ("queued", "running", "held")
            for x in jobs.values()
        ):
            self.event(
                "experiment_idle",
                f"{j.id}: no jobs left (Outcome due?)",
                repo=j.repo,
                campaign=j.campaign,
                job=j.key,
                exp_id=j.id,
            )
        for x in jobs.values():
            if x.state == "queued" and (j.key in x.after or j.job in x.after) and j.state == "failed":
                self.event(
                    "blocked",
                    f"{x.key} waits on failed {j.key}",
                    repo=x.repo,
                    campaign=x.campaign,
                    job=x.key,
                    exp_id=x.id,
                )

    def launch(self, j: Job, *, gpu_ids: list[int] | None = None) -> None:
        wd = Path(j.workdir)
        if not wd.is_dir():
            self.finish(j, None, f"workdir missing: {j.workdir}")
            return
        log = self.log_path(j)
        ex = self.exit_path(j)
        ex.unlink(missing_ok=True)
        header = ""
        cur_head = git(wd, "rev-parse", "--short", "HEAD", check=False).stdout.strip()
        if j.commit and cur_head and cur_head != j.commit:
            header = f"[orkestrate] note: workdir HEAD is {cur_head} (queued at {j.commit})\n"
        log.write_text(header, encoding="utf-8")

        assigned = list(gpu_ids or [])
        env = os.environ.copy()
        env["ORKESTRATE_CPUS"] = str(max(1, int(j.resources.get("cpu", 1))))
        if int(j.resources.get("gpu", 0)) == 0:
            env["CUDA_VISIBLE_DEVICES"] = ""
            assigned = []
        elif assigned:
            env["CUDA_VISIBLE_DEVICES"] = ",".join(str(g) for g in assigned)

        sh = f"( {j.cmd} ) >> {log} 2>&1; echo $? > {ex}"
        p = subprocess.Popen(
            ["bash", "-c", sh],
            cwd=wd,
            env=env,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self._procs[j.key] = p
        j.state, j.pid, j.started, j.gpu_ids = "running", p.pid, time.strftime("%Y-%m-%d %H:%M:%S"), assigned
        self.save(j)
        gpu_note = f" gpus={assigned}" if assigned else ""
        self.event(
            "started",
            f"{j.key} [{j.id}] ({j.profile}{gpu_note})",
            repo=j.repo,
            campaign=j.campaign,
            job=j.key,
            exp_id=j.id,
        )

    def reconcile(self, jobs: dict[str, Job]) -> None:
        for j in jobs.values():
            if j.state != "running":
                continue
            if j.key in self._procs:
                self._procs[j.key].poll()
            ex = self.exit_path(j)
            if ex.exists() and ex.read_text(encoding="utf-8").strip():
                self.finish(j, int(ex.read_text(encoding="utf-8").strip()))
            elif not pid_alive(j.pid):
                self.finish(j, None, "interrupted: the process died without an exit code")

    def step(
        self,
        *,
        available_gpus: Callable[[], list[int]] | None = None,
        free_mem_gb: Callable[[], float | None] | None = None,
        scope_experiment: str | None = None,
        scope_campaign: str | None = None,
        scope_repo: str | None = None,
    ) -> list[Job]:
        """One scheduling pass: reconcile running jobs, then pack & launch eligible jobs within resource budgets."""
        launched: list[Job] = []
        with self._scheduler_lock():
            jobs = self.load()
            self.reconcile(jobs)
            jobs = self.load()
            cfg = self.load_config()
            budget = {k: int(cfg["budget"].get(k, 0)) for k in RESOURCE_KEYS}
            min_free_mem = float(cfg["safety"].get("min_free_mem_gb", 4))
            check_nv = bool(cfg["safety"].get("check_nvidia_smi", True))
            res_wait_s = float(cfg.get("reservation_wait_min", 15)) * 60.0

            used = self.used_resources(jobs)
            free_gpus = self.free_gpu_ids(
                jobs,
                budget["gpu"],
                check_nvidia_smi=check_nv,
                available_gpus=available_gpus,
            )
            camp_cache: dict[str, Campaign | None] = {}
            exp_cache: dict[str, dict] = {}
            order = self.ordered(jobs, cfg=cfg)

            reserved_cpu = 0
            reserved_mem = 0
            now_ts = time.time()
            avail_mem = (free_mem_gb or available_mem_gb)()

            for j in order:
                if j.state != "queued":
                    continue
                if scope_experiment is not None:
                    if j.mode != "standalone" or j.id != scope_experiment:
                        continue
                    if scope_campaign is not None and j.campaign != normalize_campaign_name(scope_campaign):
                        continue
                    if scope_repo is not None and j.repo != normalize_name(scope_repo):
                        continue
                else:
                    if j.mode != "orchestrated":
                        continue

                if self.blocked(j, jobs, cfg, camp_cache, exp_cache):
                    continue

                req = {k: int(j.resources.get(k, 0)) for k in RESOURCE_KEYS}
                fits = all(used[k] + req[k] <= budget[k] for k in RESOURCE_KEYS)

                if not fits:
                    if req["gpu"] == 0 and (
                        used["cpu"] + req["cpu"] > budget["cpu"] or used["mem_gb"] + req["mem_gb"] > budget["mem_gb"]
                    ):
                        waited = now_ts - self.ready_at(j, jobs)
                        if waited >= res_wait_s:
                            reserved_cpu = max(reserved_cpu, req["cpu"])
                            reserved_mem = max(reserved_mem, req["mem_gb"])
                    continue

                orthogonal = (req["gpu"] > 0) or (req["io"] > 0 and req["cpu"] <= 2)
                if not orthogonal and (reserved_cpu > 0 or reserved_mem > 0):
                    rem_cpu = budget["cpu"] - used["cpu"] - req["cpu"]
                    rem_mem = budget["mem_gb"] - used["mem_gb"] - req["mem_gb"]
                    if (reserved_cpu > 0 and rem_cpu < reserved_cpu) or (reserved_mem > 0 and rem_mem < reserved_mem):
                        continue

                assigned_gpus: list[int] = []
                if req["gpu"] > 0:
                    if len(free_gpus) < req["gpu"]:
                        continue
                    assigned_gpus = free_gpus[: req["gpu"]]

                if avail_mem is not None and avail_mem < (req["mem_gb"] + min_free_mem):
                    msg = (
                        f"skipped {j.key}: free RAM {avail_mem:.1f}G "
                        f"< need {req['mem_gb']}G + floor {min_free_mem:.0f}G"
                    )
                    self.event(
                        "mem_pressure",
                        msg,
                        repo=j.repo,
                        campaign=j.campaign,
                        job=j.key,
                        exp_id=j.id,
                    )
                    continue

                self.launch(j, gpu_ids=assigned_gpus)
                launched.append(j)
                if assigned_gpus:
                    free_gpus = [g for g in free_gpus if g not in assigned_gpus]
                for k in RESOURCE_KEYS:
                    used[k] += req[k]
                if avail_mem is not None:
                    avail_mem -= req["mem_gb"]

            if scope_experiment is None:
                jobs_after = self.load()
                for track in TRACKS:
                    t_jobs = [j for j in jobs_after.values() if j.track == track and j.mode == "orchestrated"]
                    running = [j for j in t_jobs if j.state == "running"]
                    ready = [
                        j
                        for j in t_jobs
                        if j.state == "queued" and not self.blocked(j, jobs_after, cfg, camp_cache, exp_cache)
                    ]
                    idle = not running and not ready
                    flag = self.root / f".idle_{track}"
                    if idle and not flag.exists():
                        flag.touch()
                        self.event("lane_idle", f"{track}: nothing eligible to run")
                    elif not idle and flag.exists():
                        flag.unlink()

        return launched

    # --------------------------------------------------------------------------------------------- orchestrator watch

    def watch(
        self,
        *,
        poll: float = 5.0,
        max_wait: float = 1800.0,
        handoff_seconds: float = 90.0,
        session_id: str = "",
        wake_on_idle: bool = False,
        available_gpus: Callable[[], list[int]] | None = None,
        free_mem_gb: Callable[[], float | None] | None = None,
    ) -> WatchResult:
        """
        Orchestrator-owned event loop (no detached daemon, no systemd).

        Acquires `orchestrator.lock`, schedules jobs every `poll` seconds, and exits cleanly with a short `handoff`
        lease whenever an actionable event occurs (or `max_wait` elapses).
        """
        self.orch_lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_fh = open(self.orch_lock_path, "a+")
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock_fh.close()
            lease = self.read_lease()
            raise OrchestratorError(
                "ORCHESTRATOR_ALREADY_RUNNING",
                f"Another orchestrator watch is already running (pid={lease.get('pid') if lease else '?'})",
            )

        terminated = False

        def _on_sig(signum, _frame):
            nonlocal terminated
            terminated = True

        is_main = threading.current_thread() is threading.main_thread()
        prev_term = signal.signal(signal.SIGTERM, _on_sig) if is_main else None
        prev_int = signal.signal(signal.SIGINT, _on_sig) if is_main else None

        t0 = time.time()
        started_str = time.strftime("%Y-%m-%d %H:%M:%S")
        state = self.load_orch_state()
        offset = self.events_path.stat().st_size if self.events_path.exists() else 0
        if state.get("events_offset", 0) <= offset:
            offset = int(state.get("events_offset", offset))
        wake_kinds = set(WAKE_EVENT_KINDS) | ({"lane_idle"} if wake_on_idle else set())

        lease = {
            "state": "running",
            "pid": os.getpid(),
            "session_id": session_id,
            "started_at": started_str,
            "heartbeat_at": time.time(),
            "handoff_until": 0.0,
            "poll_seconds": poll,
        }
        self.write_lease(lease)
        self.event("orchestrator_started", f"pid={os.getpid()} session={session_id or '-'}")
        _, offset = self.read_events(offset)

        collected: list[dict] = []
        reason = "max_wait"
        try:
            while not terminated:
                lease["heartbeat_at"] = time.time()
                self.write_lease(lease)
                self.step(available_gpus=available_gpus, free_mem_gb=free_mem_gb)

                new_ev, offset = self.read_events(offset)
                collected.extend(new_ev)
                alerts = [ev for ev in new_ev if ev.get("kind") in wake_kinds]
                if alerts:
                    reason = ",".join(sorted({ev["kind"] for ev in alerts}))
                    break
                if max_wait >= 0 and (time.time() - t0) >= max_wait:
                    reason = "quiet_timeout"
                    break
                time.sleep(poll)

            state["events_offset"] = offset
            self.save_orch_state(state)

            if terminated:
                lease["state"] = "stopped"
                lease["handoff_until"] = 0.0
                lease["heartbeat_at"] = time.time()
                self.write_lease(lease)
                reason = "signal_stopped"
            else:
                lease["state"] = "handoff"
                lease["heartbeat_at"] = time.time()
                lease["handoff_until"] = time.time() + handoff_seconds
                self.write_lease(lease)
        finally:
            if is_main:
                signal.signal(signal.SIGTERM, prev_term)
                signal.signal(signal.SIGINT, prev_int)
            with contextlib.suppress(OSError):
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
            lock_fh.close()

        return WatchResult(reason=reason, events=collected, elapsed_s=time.time() - t0)

    # --------------------------------------------------------------------------------------------- standalone execution

    def exec_standalone(
        self,
        c: Campaign,
        eid: str,
        name: str,
        cmd: str,
        *,
        profile: str | None = None,
        track: str | None = None,
        allow_dirty: bool = False,
        gpu: int | None = None,
        cpu: int | None = None,
        mem_gb: int | None = None,
        io: int | None = None,
        force: bool = False,
        poll: float = 1.0,
        available_gpus: Callable[[], list[int]] | None = None,
        free_mem_gb: Callable[[], float | None] | None = None,
    ) -> Job:
        """Run a single job for one active experiment synchronously in the foreground without the Orchestrator."""
        j = self.add(
            c,
            eid,
            name,
            cmd,
            profile=profile,
            track=track,
            allow_dirty=allow_dirty,
            gpu=gpu,
            cpu=cpu,
            mem_gb=mem_gb,
            io=io,
            standalone=True,
            force=force,
            check_orchestrator=True,
        )
        self.run_experiment(
            c,
            j.id,
            poll=poll,
            force=True,
            available_gpus=available_gpus,
            free_mem_gb=free_mem_gb,
        )
        return self.get(j.key)

    def run_experiment(
        self,
        c: Campaign,
        eid: str,
        *,
        poll: float = 2.0,
        force: bool = False,
        available_gpus: Callable[[], list[int]] | None = None,
        free_mem_gb: Callable[[], float | None] | None = None,
    ) -> list[Job]:
        """Drain all standalone queued jobs for a single experiment synchronously in the foreground and exit."""
        if not force:
            self.require_no_orchestrator()
        e = c.get(eid)
        target_id = e.id
        rname = canonical_repo_name(repo_root(c.root), load_repo_config(repo_root(c.root)))
        while True:
            self.step(
                available_gpus=available_gpus,
                free_mem_gb=free_mem_gb,
                scope_experiment=target_id,
                scope_campaign=c.name,
                scope_repo=rname,
            )
            jobs = self.load(campaign=c.name, repo=rname)
            mine = [j for j in jobs.values() if j.id == target_id and j.mode == "standalone"]
            running = [j for j in mine if j.state == "running"]
            ready = [j for j in mine if j.state == "queued" and not self.blocked(j, jobs)]
            if not running and not ready:
                return mine
            time.sleep(poll)

    # --------------------------------------------------------------------------------------------------- heartbeats

    def campaign_heartbeat(self, c: Campaign, depth: int = 1, check_orchestrator: bool = True) -> list[str]:
        """Local campaign health check: orchestrator status, failed jobs, active experiments needing work/Outcome."""
        rname = canonical_repo_name(repo_root(c.root), load_repo_config(repo_root(c.root)))
        jobs = self.load(campaign=c.name, repo=rname)
        exps = c.experiments()
        out: list[str] = []
        if check_orchestrator:
            alive, reason, _ = self.orchestrator_status()
            if not alive:
                out.append(f"ORCHESTRATOR NOT RUNNING ({reason}): ask the human to start `orkestrate queue watch`")

        for j in jobs.values():
            if j.state == "failed":
                out.append(f"job {j.job} [{j.id}] failed (exit {j.exit}): retry, fix or cancel")

        live_ids = {short_id(j.id) for j in jobs.values() if j.state in ("queued", "running", "held")}
        for eid, e in sorted(exps.items()):
            if e.status == "active" and e.short_id not in live_ids:
                ran = any(short_id(j.id) == e.short_id for j in jobs.values())
                out.append(
                    f"{eid} active with no jobs: "
                    + ("write its Outcome or queue more" if ran else "write and queue its jobs")
                )

        def pending(j: Job) -> bool:
            if j.state == "running":
                return True
            if j.state != "queued":
                return False
            b = self.blocked(j, jobs)
            return not b or (b.startswith("after ") and b.endswith(("(running)", "(queued)")))

        pol = self.campaign_policy(c.name, repo=rname)
        if not pol.get("paused") and not c.is_inactive:
            n_pending = sum(1 for j in jobs.values() if pending(j))
            if n_pending < depth:
                out.append(f"campaign {c.name} has {n_pending} pending jobs (want >= {depth}): queue or approve work")
                approvable = sorted(
                    (e.meta["priority"], eid)
                    for eid, e in exps.items()
                    if e.status == "backlog" and e.meta.get("priority") in AGENT_APPROVABLE
                )
                if approvable:
                    out.append("approvable backlog: " + " ".join(f"{eid} ({p})" for p, eid in approvable[:8]))
        return out


class Queue:
    """Campaign-scoped view over `GlobalQueue`."""

    def __init__(self, c: Campaign, root: Path | None = None, *, default_config: dict | None = None):
        self.c = c
        self.g = GlobalQueue(root=root, default_config=default_config)
        self.root = self.g.root
        rdir = repo_root(c.root)
        self.repo = canonical_repo_name(rdir, load_repo_config(rdir))

    def load(self) -> dict[str, Job]:
        return self.g.load(campaign=self.c.name, repo=self.repo)

    def get(self, name: str) -> Job:
        return self.g.get(name, self.c.name, self.repo)

    def save(self, j: Job) -> None:
        self.g.save(j)

    def add(
        self,
        eid: str,
        name: str,
        track: str = "cpu",
        cmd: str = "",
        after: list[str] | None = None,
        rank: int = 100,
        allow_dirty: bool = False,
        *,
        profile: str | None = None,
        gpu: int | None = None,
        cpu: int | None = None,
        mem_gb: int | None = None,
        io: int | None = None,
        standalone: bool = False,
        force: bool = False,
        check_orchestrator: bool = True,
    ) -> Job:
        return self.g.add(
            self.c,
            eid,
            name,
            cmd,
            profile=profile,
            track=track,
            after=after,
            rank=rank,
            allow_dirty=allow_dirty,
            gpu=gpu,
            cpu=cpu,
            mem_gb=mem_gb,
            io=io,
            standalone=standalone,
            force=force,
            check_orchestrator=check_orchestrator,
        )

    def set_state(self, name: str, state: str, from_states: tuple[str, ...]) -> Job:
        return self.g.set_state(name, state, from_states, self.c.name, self.repo)

    def cancel(self, name: str) -> Job:
        return self.g.cancel(name, self.c.name, self.repo)

    def retry(self, name: str) -> Job:
        return self.g.retry(name, self.c.name, self.repo)

    def ordered(self, jobs: dict[str, Job] | None = None, track: str | None = None) -> list[Job]:
        return self.g.ordered(jobs=jobs, track=track, campaign=self.c.name, repo=self.repo)

    def blocked(self, j: Job, jobs: dict[str, Job]) -> str:
        return self.g.blocked(j, jobs)

    def step(
        self,
        available_gpus: Callable[[], list[int]] | None = None,
        free_mem_gb: Callable[[], float | None] | None = None,
    ) -> list[Job]:
        return self.g.step(available_gpus=available_gpus, free_mem_gb=free_mem_gb)

    def heartbeat(self, depth: int = 1, runner_check: bool = True) -> list[str]:
        return self.g.campaign_heartbeat(self.c, depth=depth, check_orchestrator=runner_check)

    def exec_standalone(self, eid: str, name: str, cmd: str, **kwargs) -> Job:
        return self.g.exec_standalone(self.c, eid, name, cmd, **kwargs)

    def run_experiment(self, eid: str, **kwargs) -> list[Job]:
        return self.g.run_experiment(self.c, eid, **kwargs)


def pid_alive(pid: int | None) -> bool:
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def available_mem_gb() -> float | None:
    try:
        import psutil

        return psutil.virtual_memory().available / (1024**3)
    except Exception:  # noqa: BLE001
        return None


def usage() -> dict[str, str]:
    out = {}
    try:
        import psutil

        vm = psutil.virtual_memory()
        out["cpu"] = (
            f"{psutil.cpu_percent(interval=0.2):.0f}% of {psutil.cpu_count()} cores, "
            f"mem {vm.percent:.0f}% ({vm.available / (1024**3):.0f}G free)"
        )
    except Exception:  # noqa: BLE001
        out["cpu"] = f"{os.cpu_count() or '?'} cores"
    try:
        r = subprocess.run(
            ["nvidia-smi", "--query-gpu=index,utilization.gpu,memory.used,memory.total", "--format=csv,noheader"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        lines = [ln.strip() for ln in r.stdout.splitlines() if ln.strip()]
        out["gpu"] = " | ".join(f"gpu{ln}" for ln in lines) if (r.returncode == 0 and lines) else "n/a"
    except (FileNotFoundError, subprocess.TimeoutExpired):
        out["gpu"] = "n/a"
    out["time"] = now()
    return out
