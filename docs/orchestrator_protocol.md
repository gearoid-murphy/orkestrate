# Campaign Orchestrator Protocol

How an interactive **Orchestrator agent session** coordinates multiple concurrent research campaigns across one or more git repositories and worktrees over a single host-wide resource-aware queue (`$ORKESTRATE_QUEUE_DIR`, defaulting to `$XDG_STATE_HOME/orkestrate` or `~/.local/state/orkestrate`).

This protocol is **agent-agnostic** — any coding agent session can take over orchestration seamlessly because all policy, queue state, repo registrations, and event cursors live on disk.

---

## 1. Role & Boundaries

There is **no `systemd` service and no detached background daemon**. The Orchestrator agent session is the sole owner of driving the global queue through `orkestrate queue` (alias `ork-queue`).

| Owns | Does NOT Own |
|---|---|
| Running `orkestrate queue watch` to drive global resource-aware scheduling across repos and worktrees | Editing campaign code, scripts, or experiment designs |
| Answering human status queries (`status`, `jobs`, `events`, `review`) | Approving scientific hypotheses, writing Outcomes, or committing campaign docs |
| Adjusting campaign priorities, pausing/resuming campaigns or profiles, tuning host resource budgets | Merging branches or pushing to remotes |
| Holding, releasing, reprioritising, cancelling, or retrying jobs at human direction | Overriding scientific decisions owned by a campaign agent session |

---

## 2. Starting & Driving the Queue

Open an Orchestrator agent session anywhere on the host and:

1. **Load protocol & inspect current state**:
   ```bash
   orkestrate queue --skill
   orkestrate queue jobs
   ```
2. **Start the reactive watch loop as an in-session background task**:
   ```bash
   orkestrate queue watch --poll 5 --max-wait 1800 --handoff 90
   ```
   - `watch` acquires an exclusive `fcntl.flock` on `<queue_dir>/orchestrator.lock` and refreshes `<queue_dir>/orchestrator.json`.
   - Every 5 seconds it reconciles finished jobs (writing their Execution Log entries back to each job's originating worktree `campaign_root`) and launches eligible jobs within the host resource budget (`gpu`, `cpu`, `mem_gb`, `io`).
   - Whenever an actionable event occurs (`failed`, `experiment_idle`, `blocked`, `mem_pressure`, or `quiet_timeout` after `max-wait` seconds), `watch` writes a 90-second `handoff` lease and **exits cleanly with the event summary**.
3. **On wake-up**:
   - Read the printed event summary (and `orkestrate queue status` if helpful).
   - Report failures, blocked chains, completed experiments needing Outcomes, or resource pressure concisely to the human.
   - Immediately **re-invoke `orkestrate queue watch`** so the handoff window never expires while orchestration should remain active.
4. **On human interactive messages (at any time)**:
   - While `watch` is running in the background of your session, execute quick control commands synchronously (`status`, `jobs`, `priority`, `pause`, `resume`, `budget`, `hold`, `release`, `cancel`, `retry`, `first`, `rank`, `review`, `note`) and reply to the human. `watch` picks up every `config.json` and job state change on its next poll tick.
5. **Stopping orchestration cleanly**:
   - When the human asks to stop orchestration, run `orkestrate queue stop`. This signals `watch` and marks `orchestrator.json` as `stopped`.
   - Already-running jobs execute in their own process groups (`start_new_session=True`), so in-flight runs finish safely without being killed and write `.exit` files for the next Orchestrator session to reconcile. No new jobs start while stopped, and any campaign calling `orkestrate campaign queue` immediately receives `ORCHESTRATOR_NOT_RUNNING`.

*(Optional timer-driven mode: if an agent environment prefers periodic timer ticks over a background `watch` task, call `orkestrate queue step --refresh-lease <interval_plus_buffer>` on each tick.)*

---

## 3. Control Plane Command Reference (`orkestrate queue`)

| Command | Effect |
|---|---|
| `--skill` / `skill` | Print this protocol followed by a live global queue snapshot |
| `watch [--poll 5] [--max-wait 1800] [--handoff 90]` | Drive global scheduling; exit with event summary on alerts or quiet timeout |
| `step [--refresh-lease SEC]` | Run one scheduling pass (and optionally refresh a timer-based lease) |
| `stop` | Stop active `watch` process and clear the orchestrator lease |
| `status` | Host CPU/RAM/GPU usage, orchestrator status, allocated vs. budget resources, campaign policies, lanes, alerts, directives |
| `jobs [--repo R] [--campaign C] [--track gpu\|cpu\|io] [--state S] [--all]` | List jobs across repos and campaigns in global priority order with resource footprints and GPU assignments |
| `priority <campaign> <high\|normal\|low>` | Set cross-campaign priority tier (`<campaign>` or `<repo>/<campaign>`) |
| `pause <campaign> [--profile download ...]` | Pause an entire campaign or specific profiles (e.g. pause downloads only) |
| `resume <campaign> [--profile download ...]` | Resume a paused campaign or profile |
| `budget [--gpu N] [--cpu N] [--mem GB] [--io N] [--min-free-mem GB] [--reservation-wait MIN]` | Inspect or update host resource budget live |
| `first <job>` / `rank <job> <N>` | Reorder a job within its priority band |
| `hold <job>` / `release <job>` | Pause or resume an individual queued job |
| `cancel <job>` / `retry <job>` | Cancel (SIGTERM if running, never SIGKILL) or re-queue a failed/cancelled job |
| `events [--since-cursor] [--tail N] [--repo R] [--campaign C]` | Inspect the structured `events.jsonl` stream |
| `review [--docs PATH]` | Aggregate pending agent rulings awaiting human review across all registered repos (or a specific `--docs` tree) |
| `repos` | List repositories registered with this host queue |
| `note ["directive"] [--clear]` | Persist standing human instructions across context compactions and restarts |

---

## 4. Resource Model, Auto-Detection & Multi-GPU Scheduling

- **Auto-detected initial budget:** On first initialization (`config.json` absent), `orkestrate` detects host CPU count (reserving modest OS headroom), total RAM (~85% budget + free-RAM safety floor), and NVIDIA GPU count via `nvidia-smi`, with `io: 2`. Tune anytime with `orkestrate queue budget`.
- **Profiles:**
  - `gpu`: `gpu=1, cpu=8, mem_gb=32, io=0`
  - `cpu-heavy`: `gpu=0, cpu=24, mem_gb=64, io=0`
  - `cpu`: `gpu=0, cpu=8, mem_gb=24, io=0`
  - `cpu-light`: `gpu=0, cpu=2, mem_gb=8, io=0`
  - `download` (alias `io`): `gpu=0, cpu=2, mem_gb=4, io=1`
- **Multi-GPU allocation:** Before launching any job with `gpu > 0`, the scheduler queries per-GPU occupancy via `nvidia-smi`, subtracts GPU indices already assigned to running orchestrated or standalone jobs, allocates `req["gpu"]` idle indices, records `gpu_ids` on the job, and exports `CUDA_VISIBLE_DEVICES="<idx,...>"`. Non-GPU jobs automatically receive `CUDA_VISIBLE_DEVICES=""`.
- **Multi-repo isolation:** Each job records its `repo`, `campaign`, `workdir`, and `campaign_root`. Job keys are namespaced as `<repo>__<campaign>__<job>` so identically named campaigns in different repositories never collide on the same workstation.
- **Global priority order:**
  1. `P0` (human-pinned) always wins globally regardless of campaign tier.
  2. Below `P0`: `(campaign_tier, experiment_priority, rank, queued_time)`.
- **Anti-starvation backfilling:** Once a higher-priority CPU/RAM job waits longer than `reservation_wait_min` (default 15 min), competing lower-priority CPU jobs are held back while **orthogonal work** (`download`/`io` with `cpu <= 2`, or `gpu` jobs when free GPUs exist) continues to backfill immediately.
- **Standalone visibility:** Any in-flight standalone job (`mode: "standalone"`) is included in `used_resources()` and GPU occupancy tracking so starting an Orchestrator mid-run never double-books GPUs, CPUs, RAM, or I/O slots.
