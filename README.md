# orkestrate

**Agent-agnostic research campaign protocol and host-wide resource-aware job orchestrator for advanced software engineering and ML research.**

`orkestrate` separates *scientific/engineering work* (campaign sessions working inside git repos or worktrees) from *machine scheduling* (an interactive Orchestrator session driving a single host-wide resource-aware queue across all your repositories—with no `systemd` daemon required).

## Key Features

- **Structured, git-backed research campaigns (`orkestrate campaign`)**:
  - Campaign-qualified experiment IDs (`<campaign>:<CAT>.<NNN>`), append-only `ledger.md` and Execution Logs, strict protocol validation (`check`), human-steered decision boundaries, and scoped `campaign(human):` / `campaign(agent):` commits.
  - Built-in `--skill` briefing flag that outputs the full [Experimental Philosophy](docs/experimental_philosophy.md) and [Experiment Protocol](docs/experiment_protocol.md) directly into any agent session (plus active campaign context when `--campaign` is passed).
- **Host-wide multi-repo, multi-GPU orchestrator (`orkestrate queue`)**:
  - Single resource-aware queue (`gpu`, `cpu`, `mem_gb`, `io`) shared across repositories and git worktrees on a workstation, with collision-safe `<repo>__<campaign>__<job>` keys.
  - Auto-detects initial host CPU, RAM, and NVIDIA GPU budgets on first run; pins specific idle GPU indices via `CUDA_VISIBLE_DEVICES` for single- or multi-GPU jobs (`--gpu N`) and hides GPUs (`CUDA_VISIBLE_DEVICES=""`) from CPU/IO jobs.
  - Orthogonal bin-packing (e.g., GPU training + heavy CPU preprocessing + background downloads concurrently) with anti-starvation reservation and live RAM/`nvidia-smi` safety guards.
  - Interactive reactive `watch` loop owned by an Orchestrator agent session (no detached background daemon); fails fast with `ORCHESTRATOR_NOT_RUNNING` (exit code 2) if a campaign tries to submit while orchestration is off.
- **Standalone single-experiment mode**:
  - Run a single experiment directly in the foreground (`orkestrate campaign exec` or `queue --standalone` + `run --experiment`) when no Orchestrator is running, while keeping live resource visibility in the shared queue.
- **Language- & layout-agnostic clean-code guard**:
  - Enforces a clean git working tree outside your campaign docs directory (`git status --porcelain -- . ':(exclude)<docs_dir>'`) before queueing jobs, so every logged result maps to an exact commit hash—with optional `.orkestrate.toml` / `[tool.orkestrate]` overrides.

## Installation

Install globally as a CLI tool with [`uv`](https://docs.astral.sh/uv/):

```bash
uv tool install git+https://github.com/gearoid-murphy/orkestrate.git
```

Or add it as a development dependency in a project:

```bash
uv add --dev git+https://github.com/gearoid-murphy/orkestrate.git
```

This installs three entry points:
- `orkestrate` (`orkestrate campaign ...`, `orkestrate queue ...`)
- `ork-campaign` (shorthand for `orkestrate campaign`)
- `ork-queue` (shorthand for `orkestrate queue`)

## Quickstart

### 1. Start a campaign in any git repository

```bash
cd /path/to/your-research-repo
orkestrate campaign init sparse_attn
# Edit docs/experiments/sparse_attn/campaign.md to define your theses & categories
orkestrate campaign --campaign sparse_attn new ARCH "Block-sparse routing" \
  --thesis T1 \
  --objective "Test whether dynamic block routing matches dense perplexity at <= 0.6x FLOPs." \
  --context "Compare against dense baseline at 8k and 32k context across 3 seeds."
orkestrate campaign approve sparse_attn:ARCH.001
```

### 2. Start an Orchestrator session (for multi-campaign / background execution)

In a dedicated Orchestrator agent session (or terminal):

```bash
orkestrate queue --skill
orkestrate queue watch --poll 5 --max-wait 1800 --handoff 90
```

Submit jobs from any campaign worktree on the same host:

```bash
orkestrate campaign queue sparse_attn:ARCH.001 \
  --job train_32k --profile gpu \
  --cmd "uv run python experiments/sparse_attn/train.py --ctx 32768"
```

### 3. Or run a single experiment standalone (without the Orchestrator)

```bash
orkestrate campaign exec sparse_attn:ARCH.001 \
  --job smoke_test --profile cpu-light \
  --cmd "uv run python experiments/sparse_attn/train.py --smoke"
```

## Wiring Into Your Repo's `AGENTS.md`

Add a short snippet like this to any repository using `orkestrate`:

```markdown
### Research Campaigns & Orchestration
- **Campaign session bootstrap:** run `orkestrate campaign --skill --campaign <name>` and read `docs/experiments/<name>/ledger.md` before proposing, running, or reporting experiments.
- **Orchestrator session bootstrap:** run `orkestrate queue --skill` to load the orchestration protocol and inspect live host state.
- **Guardrails:** never close a research direction without human approval; never start `orkestrate queue watch` from a campaign session; if `orkestrate campaign queue` exits with `ORCHESTRATOR_NOT_RUNNING`, stop and report it immediately to the human instead of falling back to standalone mode.
```

## Configuration

Zero configuration is required by default. Optional settings:

- **Environment variables:**
  - `ORKESTRATE_QUEUE_DIR`: override global queue directory (default: `$XDG_STATE_HOME/orkestrate` or `~/.local/state/orkestrate`).
  - `ORKESTRATE_DOCS_DIR`: override campaign docs directory relative to repo root (default: `docs/experiments`).
  - `ORKESTRATE_CPUS`: automatically exported into every launched job's environment with its allocated CPU count.
- **Per-repo config** (`.orkestrate.toml` or `[tool.orkestrate]` in `pyproject.toml`):
  ```toml
  docs_dir = "docs/experiments"
  dirty_exclude = ["notebooks"]   # extra repo-relative paths excluded from the pre-queue dirty check
  # repo_name = "my_repo"         # optional repo namespace override in the host queue
  ```

## Documentation

- [Experimental Philosophy](docs/experimental_philosophy.md) — epistemic stance for advanced SWE & ML research
- [Experiment Protocol](docs/experiment_protocol.md) — campaign layout, ledger, lifecycle, job submission, and validation
- [Orchestrator Protocol](docs/orchestrator_protocol.md) — interactive multi-repo, multi-GPU scheduling control plane

## Development

```bash
git clone git@github.com:gearoid-murphy/orkestrate.git
cd orkestrate
uv run pytest -v
uv run ruff check src tests
```

## License

MIT — see [LICENSE](LICENSE).
