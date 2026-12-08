"""Configuration, path resolution, and bundled documentation loading for orkestrate."""

from __future__ import annotations

import importlib.resources
import os
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

if sys.version_info >= (3, 11):
    import tomllib
else:  # pragma: no cover
    import tomli as tomllib


@dataclass
class RepoConfig:
    """Optional per-repository configuration loaded from `.orkestrate.toml` or `[tool.orkestrate]`."""

    docs_dir: str = "docs/experiments"
    dirty_exclude: list[str] = field(default_factory=list)
    repo_name: str | None = None


def default_queue_dir() -> Path:
    """Resolve the host-wide queue directory (`ORKESTRATE_QUEUE_DIR` -> XDG state -> `~/.local/state/orkestrate`)."""
    if env := os.environ.get("ORKESTRATE_QUEUE_DIR"):
        return Path(env).expanduser()
    if xdg := os.environ.get("XDG_STATE_HOME"):
        return Path(xdg).expanduser() / "orkestrate"
    return Path.home() / ".local" / "state" / "orkestrate"


def normalize_name(name: str) -> str:
    """Normalize kebab-case or whitespace to canonical snake_case identifiers."""
    return name.strip().replace("-", "_")


def load_repo_config(repo_root: Path) -> RepoConfig:
    """Load optional repo config from `.orkestrate.toml` or `[tool.orkestrate]` in `pyproject.toml`."""
    raw: dict = {}
    dotfile = repo_root / ".orkestrate.toml"
    pyproject = repo_root / "pyproject.toml"
    if dotfile.is_file():
        raw = tomllib.loads(dotfile.read_text(encoding="utf-8"))
    elif pyproject.is_file():
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
        raw = dict(data.get("tool", {}).get("orkestrate", {}))

    docs_dir = os.environ.get("ORKESTRATE_DOCS_DIR") or str(raw.get("docs_dir", "docs/experiments"))
    dirty_exclude = [str(p) for p in raw.get("dirty_exclude", [])]
    repo_name = str(raw["repo_name"]) if raw.get("repo_name") else None
    return RepoConfig(docs_dir=docs_dir, dirty_exclude=dirty_exclude, repo_name=repo_name)


def canonical_repo_name(repo_root: Path, cfg: RepoConfig | None = None) -> str:
    """
    Derive a stable repository identifier shared across all git worktrees of the same repo.

    Uses `git rev-parse --git-common-dir` so worktrees resolve to the same canonical repo name as
    the main checkout, unless overridden by `repo_name` in `.orkestrate.toml` / `pyproject.toml`.
    """
    if cfg and cfg.repo_name:
        return normalize_name(cfg.repo_name)
    try:
        r = subprocess.run(
            ["git", "rev-parse", "--git-common-dir"],
            cwd=repo_root,
            capture_output=True,
            text=True,
            check=True,
        )
        common_raw = r.stdout.strip()
        if common_raw:
            common = Path(common_raw)
            if not common.is_absolute():
                common = (repo_root / common).resolve()
            else:
                common = common.resolve()
            if common.name == ".git":
                return normalize_name(common.parent.name)
            return normalize_name(common.stem)
    except (OSError, subprocess.CalledProcessError):
        pass
    return normalize_name(repo_root.resolve().name)


def read_bundled_doc(filename: str) -> str:
    """Read a bundled markdown doc from installed package resources or a source checkout."""
    res = importlib.resources.files("orkestrate").joinpath("_docs", filename)
    if res.is_file():
        return res.read_text(encoding="utf-8")
    checkout_doc = Path(__file__).resolve().parents[2] / "docs" / filename
    if checkout_doc.is_file():
        return checkout_doc.read_text(encoding="utf-8")
    raise FileNotFoundError(f"bundled documentation file not found: {filename}")
