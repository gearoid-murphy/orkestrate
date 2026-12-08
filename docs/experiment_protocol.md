# Experiment Protocol

How experiments are proposed, approved, run, recorded, and closed. [`experimental_philosophy.md`](experimental_philosophy.md) says *how to look*; this document says *how the work is organised*; [`orchestrator_protocol.md`](orchestrator_protocol.md) describes how an interactive Orchestrator agent session coordinates concurrent campaigns across one or more repositories over a single host-wide resource-aware queue.

`orkestrate campaign` (alias `ork-campaign`) handles everything mechanical for a campaign (scaffolding, file moves, validation, job submission, standalone single-experiment runs, commits); `orkestrate queue` (alias `ork-queue`) drives the host-wide global queue; the agent's part is judgement, code, and scientific prose.

---

## 1. Layout

Each line of research lives in its own directory under `docs/experiments/` (configurable via `.orkestrate.toml`, `[tool.orkestrate]` in `pyproject.toml`, or `ORKESTRATE_DOCS_DIR`):

```
docs/experiments/<campaign>/
  campaign.md      theses, categories, and adoption rules
  ledger.md        append-only event log
  backlog/         proposed, not yet approved
  active/          approved and in progress
  completed/       work carried out
```

**Recommended code organisation (language/stack agnostic):**
- Keep campaign-specific code, configs, and runner scripts isolated under a matching subdirectory (e.g., `experiments/<campaign>/`, `scripts/<campaign>/`, or `notebooks/<campaign>/`) rather than polluting top-level shared directories.
- Graduate genuinely reusable modules (data loaders, kernels, evaluation harnesses, codecs, model blocks) into your repository's core library once a second campaign needs them or when a campaign concludes.

`orkestrate campaign` treats a directory as a campaign when its `campaign.md` has a `## Categories` section, and ignores other directories. Older notes in a campaign directory remain untouched as a frozen archive.

Optional repository configuration in `.orkestrate.toml` (or `[tool.orkestrate]` in `pyproject.toml`):

```toml
docs_dir = "docs/experiments"
dirty_exclude = ["notebooks"]   # docs_dir is always excluded from the pre-queue dirty check
# repo_name = "my_project"      # optional override for the repo namespace in the global queue
```

---

## 2. campaign.md

- **Status (optional):** a `Status: **active**` (or `**draft**`, `**suspended**`, `**stubbed**`, `**closed**`, `**concluded**`) line near the top. Campaigns in `draft`, `suspended`, `stubbed`, `closed`, or `concluded` state block autonomous approvals and job queueing.
- **Categories:** a `## Categories` section listing the campaign's fixed category codes, one item each with an explanation:

  ```markdown
  ## Categories

  - **ARCH**: model architecture, inductive biases, and representations.
  - **DATA**: datasets, preprocessing, synthetic controls, and splits.
  - **EVAL**: evaluation harnesses, ablations, nulls, slices, and the holdout.
  - **PERF**: profiling, systems bottlenecks, memory layout, and throughput.
  ```

  No YAML front matter `categories`: the codes live alongside their explanations so readers see what each one means.
- **Theses:** high-level theses labeled `T1`, `T2`, … (`## T1 ...` or `### T1 ...`) with a clear statement, context, and evidence. Theses change only with the human's agreement.
- **Adoption rules:** criteria agreed with the human in advance under which a result becomes the new reference (default) method/system. For example: all seeds improve the primary metric with intervals clear of zero, no key slice regresses beyond a stated margin, and latency/memory stay within budget. When a result satisfies the rule, the agent may adopt it and flag the decision for human review (section 5).

---

## 3. Experiment files

**Experiment ID:** `<campaign>:<CATEGORY>.<NNN>`, e.g. `sparse_attn:ARCH.003` or `kv_codec:PERF.001`. Using the canonical campaign directory name (`docs/experiments/<campaign>/`) as the namespace makes every ID unambiguous across campaigns, ledgers, notebooks, and cross-campaign references. Numbers are per category, sequential, and never reused.

**Filename:** `<CATEGORY>.<NNN>.md`, e.g. `completed/ARCH.003.md` inside `docs/experiments/<campaign>/<status>/`. The ID never changes; the directory the file sits in is its status. CLI commands accept `<campaign>:<CATEGORY>.<NNN>` directly (automatically inferring `--campaign` and normalizing kebab-case `-` to `_`), or bare `<CATEGORY>.<NNN>` when `--campaign` is specified.

**Front matter:**

```yaml
---
id: sparse_attn:ARCH.003
title: Block-sparse attention with dynamic routing on long contexts
priority: P2      # P0 pinned (human only) · P1 high · P2 normal (default) · P3 low · P9 icebox
thesis: [T1]      # one or more thesis labels from campaign.md
depends: [sparse_attn:DATA.001]
cost: {gpu: 4 h, cpu: 1 h}
created: 2026-12-07
---
```

Cross-campaign dependencies and prose references use the target campaign's full ID (e.g., `depends: [retrieval_v2:DATA.001]` or citing `kv_codec:PERF.001` in prose).

**Sections, in order:**

1. **Objective:** the question, and what result would change a decision.
2. **Context:** why now, what it builds on (linking IDs), and the experimental design: runs, data/workloads, metrics, slices, controls, nulls, and ablations.
3. **Human Steering:** the human's words only, dated and verbatim, written by the human or quoted via `steer`. The agent never paraphrases into it or edits it. It may be empty.
4. **Agent Execution Log (Append-Only):** dated entries: jobs queued and finished (written automatically by `orkestrate`), code commits that produce results, analyses with tables/intervals/profiles, and paths to saved artifacts. Mistakes are corrected by a new entry, never by editing an old one.
5. **Outcome:** written once, at completion: headline result with intervals/variance, what it means for the thesis, and follow-ups proposed as new backlog IDs.

**Shared evaluations** (one benchmark scoring models/variants from multiple experiments) live in their own `EVAL` experiment holding the full comparison table; each covered experiment logs its own row and links to it.

---

## 4. Ledger

`ledger.md` is append-only, one line per event:

```
- 2026-12-07 | sparse_attn:ARCH.003 | approved | agent (gpu, P2)
- 2026-12-07 | sparse_attn:ARCH.003 | completed | 32k ctx perplexity -1.4 [-1.7, -1.1] vs dense at 0.55x FLOPs; 3 seeds
```

- **Events:** `proposed`, `approved` (by `human` or `agent`), `completed`, `reprioritised`, `iceboxed`, `reopened`, `decision` for rulings spanning experiments (adopting a new reference, closing a direction), and `reviewed` when the human has read the agent's rulings.
- **Agent rulings** (an agent `reprioritised`, `iceboxed`, or `decision` line) begin with `agent [review]:` and state the reason. They remain on the review list until the human's next `reviewed` line.
- **An ID's current status** is its latest status event; it must match the directory its file sits in.
- **Read in full, the ledger is the campaign's trajectory.** An agent starting work reads it before opening individual experiment files.

---

## 5. Lifecycle

| Move | Who | Command (`orkestrate campaign ...`) | Records |
|---|---|---|---|
| Init campaign | Human or agent | `init <campaign>` | scaffolds `campaign.md`, `ledger.md`, and status dirs |
| Propose | Agent (P1–P3) or human (any priority) | `new CAT "title" --objective ... --context ... --thesis T1 [--priority] [--depends]` | file in `backlog/`; ledger `proposed` |
| Approve: backlog → active | Human (any); **agent (P1–P3)** | `approve ID [--by agent --lane gpu]` | moves to `active/`; ledger `approved` |
| Complete: active → completed | Agent, once work is carried out | `complete ID "summary"` | requires non-empty Outcome and no live jobs; ledger `completed` |
| Reprioritise | Human (any); **agent (within P1–P3)** | `reprio ID P1 [--by agent --note "why"]` | front matter; ledger line (`[review]` if agent) |
| Icebox | Human (anything); **agent (its own proposals)** | `icebox ID [--by agent --note "why; revisit trigger"]` | sets P9, moves to `backlog/`; ledger line (`[review]` if agent) |
| Adopt a reference | Human; **agent (when meeting adoption rule)** | `decision "text" [--by agent]` | ledger `decision` (`[review]` if agent) |
| Reopen | Human | `reopen ID [--note]` | moves to `backlog/`; ledger `reopened` |
| Close a direction | Human | `decision "text"` | ledger `decision` |
| Mark rulings reviewed | Human | `reviewed [--note]` | ledger `reviewed` |

- **Keep compute lanes loaded.** Agents approve P1–P3 work to keep compute lanes productive according to information gained per compute hour (section 7), without waiting for lanes to stall.
- **Human only:** P0 pinning, P9 iceboxing of non-agent proposals, reopening, closing a direction, modifying theses, evaluating on the locked holdout, and pushing to remotes.
- **Agent rulings are reviewed.** `review` lists every agent ruling since the human's last `reviewed` entry; every status report to the human ends with this list, and the human can reverse any ruling.
- **Completed means the experiment was carried out, not that the direction is closed.** Only the human closes a direction.
- **Follow-ups are new backlog files** linked to their parent; completed files never move back to `active/`.
- Two helpers update experiment sections safely: `log ID "headline" [--body TEXT|@file]` appends to the Execution Log, and `steer ID "quote"` records verbatim human steering.

---

## 6. Jobs and the host-wide global queue

An active experiment can spawn any number of jobs; only active experiments in non-suspended, non-draft campaigns can queue jobs.

**Global job store.** All campaigns across all repositories on a workstation share a single host-wide queue under `$ORKESTRATE_QUEUE_DIR` (default `$XDG_STATE_HOME/orkestrate` or `~/.local/state/orkestrate`; runtime state, never committed):
- `config.json`: host resource budget (`gpu`, `cpu`, `mem_gb`, `io` — auto-detected on first init and editable live), live safety guards (`min_free_mem_gb`, `check_nvidia_smi`), anti-starvation reservation threshold, and per-campaign priority tiers/pauses.
- `repos.json`: registry of repositories interacting with this host queue (updated automatically on submission/registration).
- `jobs/<repo>__<campaign>__<job>.json`: experiment ID (`<campaign>:<CAT>.<NNN>`), repo, campaign, git worktree `workdir`, `campaign_root`, `profile`, `resources`, assigned `gpu_ids`, `cmd`, `after`, `rank`, `state` (`queued`, `running`, `done`, `failed`, `held`, `cancelled`), `mode` (`orchestrated` or `standalone`), timestamps, exit code, log path, and git commit at queue time.
- `events.jsonl`: structured append-only event stream.
- `orchestrator.lock` & `orchestrator.json`: live lease proving an Orchestrator agent session is actively driving the queue.

**Clean-code guard:** `queue` and `exec` refuse while the git working tree has uncommitted changes outside the campaign docs directory (`git status --porcelain -- . ':(exclude)<docs_dir>'`, plus any `dirty_exclude` paths in `.orkestrate.toml`), ensuring every experimental result traces back to an exact git commit. Pass `--allow-dirty` only for explicitly temporary debugging probes.

**Resource profiles.** Each job declares a `--profile` and optional overrides (`--gpu`, `--cpus`, `--mem`, `--io`):

| Profile | `gpu` | `cpu` | `mem_gb` | `io` | Intended workload |
|---|---:|---:|---:|---:|---|
| `gpu` | 1 | 8 | 32 | 0 | Training, inference, or GPU benchmarks + dataloader workers |
| `cpu-heavy` | 0 | 24 | 64 | 0 | Large parallel builds, multi-worker preprocessing, heavy CPU sweeps |
| `cpu` *(default)* | 0 | 8 | 24 | 0 | Standard evaluation, analysis, medium benchmarks |
| `cpu-light` | 0 | 2 | 8 | 0 | Fast diagnostic checks, plotting, summary scripts |
| `download` *(alias `io`)* | 0 | 2 | 4 | 1 | Dataset downloads, remote fetches, artifact syncs |

*Note:* On smaller machines where a preset profile exceeds the auto-detected host budget, override with `--cpus` / `--mem` (or adjust `orkestrate queue budget`).

**Hardware isolation & multi-GPU pinning:**
- Every job receives `ORKESTRATE_CPUS=<allocated_cpus>` in its environment.
- For `gpu > 0` jobs, the scheduler selects idle GPU indices (checking both already-allocated running jobs and live `nvidia-smi` compute processes) and pins `CUDA_VISIBLE_DEVICES="<idx,...>"` automatically, supporting single-GPU and multi-GPU (`--gpu 2`, etc.) jobs on multi-GPU hosts.
- For `gpu == 0` jobs, `CUDA_VISIBLE_DEVICES=""` is injected automatically so CPU jobs never touch GPUs.
- Live free-RAM guard prevents OOM collisions.

**Global run order & anti-starvation:** `P0` always runs first globally; below `P0`, jobs order by `(campaign_tier, experiment_priority, rank, queued_time)`, skipping held, blocked, or paused jobs. Higher-priority CPU/RAM jobs waiting past `reservation_wait_min` (default 15 min) reserve capacity against competing lower-priority CPU jobs while orthogonal `download` and `gpu` jobs continue to backfill.

**Orchestrator requirement (fail-fast).** There is no `systemd` service or detached background daemon; the global queue is driven directly by an Orchestrator agent session running `orkestrate queue watch` (see [`orchestrator_protocol.md`](orchestrator_protocol.md)). When no Orchestrator is active, normal `orkestrate campaign queue` **refuses immediately (exit code 2, `ORCHESTRATOR_NOT_RUNNING`)**. Campaign agents must **never** start the Orchestrator themselves or silently fall back to standalone mode — surface the error immediately to the human.

**Standalone single-experiment mode.** When no Orchestrator is running and the human wants to execute a **single experiment** directly without orchestration:
- Single job in foreground: `orkestrate campaign exec <EXP_ID> --job NAME --profile ... --cmd "…"`
- Multi-job local chain for one experiment: `orkestrate campaign queue <EXP_ID> … --standalone` followed by `orkestrate campaign run --experiment <EXP_ID>`

Standalone commands refuse (`ORCHESTRATOR_IS_RUNNING`) whenever an Orchestrator is active so standalone runs never bypass orchestration, and write `mode: "standalone"` records to the global queue so an Orchestrator started mid-run accounts for their live CPU/RAM/GPU/IO usage.

| Command (`orkestrate campaign ...`) | Effect |
|---|---|
| `queue ID --job NAME --profile gpu\|cpu-heavy\|cpu\|cpu-light\|download --cmd "…" [--after JOB…] [--rank N] [--gpu N] [--cpus N] [--mem GB] [--io N]` | add an orchestrated job (requires live Orchestrator); logs it in the Execution Log |
| `exec ID --job NAME --profile … --cmd "…"` | run a single standalone job in the foreground (requires no active Orchestrator) |
| `queue ID … --standalone` + `run --experiment ID` | run a standalone multi-job chain for one experiment in the foreground |
| `jobs [--track] [--state]` | this campaign's jobs in run order |
| `rank JOB N` / `first JOB` | reorder within a band |
| `hold JOB` / `release JOB` | pause or resume a queued job |
| `cancel JOB` | drop a queued job, or stop a running one with SIGTERM (never SIGKILL) |
| `retry JOB` | re-queue a failed or cancelled job |

**Failures and restarts.** A failed job never blocks unrelated jobs; dependents stay queued and are flagged. In-flight jobs run in their own process group (`start_new_session=True`), so closing or restarting the Orchestrator never kills active runs; on restart `orkestrate queue` reconciles finished `.exit` files and marks dead processes interrupted.

**Results.** When a job finishes, `orkestrate` appends to the experiment's Execution Log (in the job's originating worktree): job name, wall time, exit code, log path, and last JSON summary line. Design experiment scripts to end with a single-line JSON summary of their headline metrics.

---

## 7. Keeping the lanes loaded

Priority bands come from experiment priorities, and `P0` always runs first. Beyond that, ordering is the agent's judgement:
- **Unblocking:** jobs that unblock dependent experiments or finish an active experiment go first.
- **Information per compute hour:** cheap diagnostic probes, smoke tests, and discriminating ablations beat long runs whose outcome would not change a decision.
- **Finishing what is started:** completing one experiment beats leaving three halfway done.
- **Open decisions:** hold jobs whose configuration depends on a pending human choice.

**Heartbeat.** An open question to the human is never a reason to stall unrelated work. While a campaign is active, call `orkestrate campaign --campaign <name> heartbeat` periodically. `heartbeat` checks local campaign health (whether the global Orchestrator is active, whether any job failed, whether an active experiment has no live jobs / Outcome due, and whether this unpaused campaign has at least `--depth` pending jobs) and prints `HEARTBEAT: ACT` or `HEARTBEAT: OK`. While `campaign.md` is `draft`, `suspended`, `stubbed`, `closed`, or `concluded`, `heartbeat` reports status but never emits `ACT`.

---

## 8. Agent work

When to write code, tests, and analyses is the agent's judgement, aimed at keeping experiments progressing cleanly. Short commands (unit tests, quick checks of a few minutes) run directly; longer compute jobs go through the queue.

---

## 9. Views

| Command (`orkestrate campaign ...`) | Shows |
|---|---|
| `board [--thesis T] [--category C]` | experiments by status, then priority; each lane's running and queued jobs; flags |
| `deps ID` / `deps --all` | upstream and downstream dependency graph |
| `theses` | per thesis: active, backlog, and completed IDs, and date of last activity |
| `status --brief` | compact host CPU/RAM/GPU usage, orchestrator status, lanes, and flags |
| `review` | agent rulings awaiting human review (closing list of every status report) |
| `heartbeat [--depth N]` | periodic wake-up check (`HEARTBEAT: ACT` or `HEARTBEAT: OK`) |

---

## 10. Validation (`check`)

`orkestrate campaign --campaign <name> check` verifies:
- `campaign.md`: a `## Categories` section, every category explained, and no front matter `categories`.
- Front matter: required fields present with valid values; `id` matches `<campaign>:<filename_stem>`; IDs unique across status directories; valid category and thesis labels from `campaign.md`.
- Links: every `depends` entry and every ID mentioned in prose (outside fenced code blocks and `Human Steering`) is campaign-qualified (`<campaign>:<CAT>.<NNN>`) and exists; no dependency cycles.
- Ledger and directories agree: each ID's latest status matches its directory; every active/completed ID has an `approved` line; agent approvals are P1–P3 only; agent reprioritisations stay within P1–P3; agent rulings carry `[review]`; only the human writes `reviewed` lines.
- Completed experiments have a non-empty Outcome.
- Append-only: `ledger.md` and every Execution Log only gained lines at the end compared with `HEAD`.
- Queued jobs belong to active experiments.

---

## 11. Commits

`orkestrate campaign --campaign <name> commit "summary"` validates, stages the campaign's files only, and commits:
- `campaign(human): …` (with `--human`) for human approvals, priorities, decisions, and recorded steering;
- `campaign(agent): …` for proposals, agent approvals, log entries, and completions.

Code is committed separately before queueing jobs. Pushing to remotes always requires explicit human approval.
