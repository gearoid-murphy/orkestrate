import os
import subprocess
import sys
from pathlib import Path


def run_cli(*args: str, cwd: Path, env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    full_env = os.environ.copy()
    if env:
        full_env.update(env)
    return subprocess.run(
        [sys.executable, "-m", "orkestrate.cli", *args],
        cwd=cwd,
        env=full_env,
        capture_output=True,
        text=True,
    )


def git_init(repo: Path) -> None:
    repo.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo, check=True)


def test_skill_flags_emit_clean_docs_and_context(tmp_path: Path) -> None:
    repo = tmp_path / "my_proj"
    qdir = tmp_path / "queue"
    git_init(repo)
    env = {"ORKESTRATE_QUEUE_DIR": str(qdir)}

    r1 = run_cli("campaign", "--skill", cwd=repo, env=env)
    assert r1.returncode == 0
    assert "# Experimental Philosophy" in r1.stdout
    assert "# Experiment Protocol" in r1.stdout

    r2 = run_cli("queue", "--skill", cwd=repo, env=env)
    assert r2.returncode == 0
    assert "# Campaign Orchestrator Protocol" in r2.stdout
    assert "Live Queue Snapshot" in r2.stdout

    r_init = run_cli("campaign", "init", "sparse_attn", "--title", "Sparse Attention", cwd=repo, env=env)
    assert r_init.returncode == 0
    r_ctx = run_cli("campaign", "--campaign", "sparse_attn", "--skill", cwd=repo, env=env)
    assert r_ctx.returncode == 0
    assert "Active Campaign Context (`sparse_attn`)" in r_ctx.stdout
    assert "CAMPAIGN sparse_attn" in r_ctx.stdout


def test_end_to_end_cli_lifecycle_and_multi_repo_review(tmp_path: Path) -> None:
    qdir = tmp_path / "queue"
    env = {"ORKESTRATE_QUEUE_DIR": str(qdir)}

    repo_a = tmp_path / "proj_a"
    repo_b = tmp_path / "proj_b"
    git_init(repo_a)
    git_init(repo_b)

    for repo in (repo_a, repo_b):
        assert run_cli("campaign", "init", "exp_one", cwd=repo, env=env).returncode == 0
        camp_md = repo / "docs" / "experiments" / "exp_one" / "campaign.md"
        camp_md.write_text(camp_md.read_text(encoding="utf-8").replace("**draft**", "**active**"), encoding="utf-8")
        assert (
            run_cli(
                "campaign",
                "--campaign",
                "exp_one",
                "new",
                "ARCH",
                "First probe",
                "--thesis",
                "T1",
                "--objective",
                "Check baseline",
                "--context",
                "Quick smoke",
                cwd=repo,
                env=env,
            ).returncode
            == 0
        )
        assert run_cli("campaign", "approve", "exp_one:ARCH.001", "--by", "agent", cwd=repo, env=env).returncode == 0
        assert (
            run_cli(
                "campaign",
                "reprio",
                "exp_one:ARCH.001",
                "P1",
                "--by",
                "agent",
                "--note",
                "high value probe",
                cwd=repo,
                env=env,
            ).returncode
            == 0
        )
        assert run_cli("campaign", "--campaign", "exp_one", "commit", "init exp_one", cwd=repo, env=env).returncode == 0
        r_exec = run_cli(
            "campaign",
            "exec",
            "exp_one:ARCH.001",
            "--job",
            "smoke",
            "--profile",
            "cpu-light",
            "--cpus",
            "1",
            "--mem",
            "1",
            "--cmd",
            'echo \'{"ok": true}\'',
            cwd=repo,
            env=env,
        )
        assert r_exec.returncode == 0, r_exec.stderr

    r_repos = run_cli("queue", "repos", cwd=tmp_path, env=env)
    assert r_repos.returncode == 0
    assert "proj_a" in r_repos.stdout and "proj_b" in r_repos.stdout

    r_rev = run_cli("queue", "review", cwd=tmp_path, env=env)
    assert r_rev.returncode == 0
    assert "proj_a/exp_one (1):" in r_rev.stdout
    assert "proj_b/exp_one (1):" in r_rev.stdout
