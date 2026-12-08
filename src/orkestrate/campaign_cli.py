"""
Campaign management CLI (`orkestrate campaign` / `ork-campaign`): scaffolding, experiment files, ledger,
validation, views, job submission, and standalone single-experiment runs.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from orkestrate.config import load_repo_config, read_bundled_doc
from orkestrate.queue import PROFILES, RESOURCE_KEYS, TRACKS, OrchestratorError, Queue, usage
from orkestrate.store import (
    AGENT_APPROVABLE,
    AGENT_PRIORITIES,
    NO_ID,
    PRIORITIES,
    REVIEW_TAG,
    STATUSES,
    Campaign,
    find_campaigns,
    git,
    normalize_campaign_name,
    repo_root,
    short_id,
    split_id,
    today,
)


def resolve_docs_dir(docs_override: str | None = None, cwd: Path | None = None) -> tuple[Path, Path]:
    """Return `(repo_dir, docs_dir)` resolved from `docs_override`, repo config, or `cwd`'s git root."""
    here = (cwd or Path.cwd()).resolve()
    if docs_override:
        docs = Path(docs_override).expanduser().resolve()
        try:
            rdir = repo_root(docs if docs.exists() else here)
        except Exception:  # noqa: BLE001
            rdir = here
        return rdir, docs
    try:
        rdir = repo_root(here)
    except Exception:  # noqa: BLE001
        rdir = here
    cfg = load_repo_config(rdir)
    docs = (rdir / cfg.docs_dir).resolve()
    return rdir, docs


def emit_skill(campaign_name: str | None = None, docs_override: str | None = None) -> None:
    """Print the consolidated agent briefing: experimental philosophy + protocol (+ optional campaign context)."""
    parts = [
        read_bundled_doc("experimental_philosophy.md").rstrip(),
        read_bundled_doc("experiment_protocol.md").rstrip(),
    ]
    print("\n\n---\n\n".join(parts))
    if campaign_name:
        _, docs = resolve_docs_dir(docs_override)
        c = pick(campaign_name, docs=docs)
        q = Queue(c)
        print(f"\n\n---\n\n# Active Campaign Context (`{c.name}`)\n")
        print((c.root / "campaign.md").read_text(encoding="utf-8").rstrip())
        print("\n## Current Board\n")
        cmd_board(c, q, argparse.Namespace(thesis=None, category=None, all=False, n=8))


def pick(name: str | None, *, docs: Path, inferred_from_id: str | None = None) -> Campaign:
    target = name
    if not target and inferred_from_id and ":" in inferred_from_id:
        target = split_id(inferred_from_id)[0]
    roots = find_campaigns(docs)
    if target:
        norm = normalize_campaign_name(target)
        roots = [r for r in roots if r.name == norm]
    if len(roots) != 1:
        avail = [r.name for r in find_campaigns(docs)]
        sys.exit(
            f"pick one campaign with --campaign (or a qualified <campaign>:<ID>) under {docs}: {avail}"
        )
    return Campaign.load(roots[0])


def text_arg(v: str | None) -> str:
    """A literal, or `@path` to read from a file (`@-` for stdin)."""
    if v is None:
        return ""
    if v.startswith("@"):
        return sys.stdin.read() if v == "@-" else Path(v[1:]).read_text(encoding="utf-8")
    return v


def fmt_age(t0: str) -> str:
    if not t0:
        return ""
    s = time.time() - time.mktime(time.strptime(t0, "%Y-%m-%d %H:%M:%S"))
    return f"{int(s // 3600)}h{int(s % 3600 // 60):02d}m"


def job_map(q: Queue) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for j in q.load().values():
        if j.state in ("queued", "running", "held"):
            out.setdefault(j.id, []).append(j.job)
            out.setdefault(short_id(j.id), []).append(j.job)
    return out


# ---------------------------------------------------------------------------------------------------------------- views


def orchestrator_line(q: Queue) -> str:
    alive, reason, lease = q.g.orchestrator_status()
    if alive:
        pid = lease.get("pid") if lease else "?"
        return f"orchestrator: ACTIVE ({reason}, pid={pid})"
    return f"orchestrator: NOT RUNNING ({reason})"


def budget_line(q: Queue) -> str:
    cfg = q.g.load_config()
    used = q.g.used_resources()
    bud = cfg["budget"]
    parts = [f"{k} {used[k]}/{bud[k]}" for k in RESOURCE_KEYS]
    return "allocated: " + "  ".join(parts)


def lanes(c: Campaign, q: Queue, n_next: int = 4) -> list[str]:
    jobs = q.load()
    out = []
    for track in TRACKS:
        order = q.ordered(jobs, track)
        run = [
            f"{j.job} [{j.id}]"
            + (f" gpus={j.gpu_ids}" if j.gpu_ids else "")
            + f" {fmt_age(j.started)}"
            for j in order
            if j.state == "running"
        ]
        nxt = [
            j.job + (f" ({b})" if (b := q.blocked(j, jobs)) else "")
            for j in order
            if j.state in ("queued", "held")
        ]
        out.append(f"  {track:3}: running {', '.join(run) or '-'}")
        out.append(
            f"       next {', '.join(nxt[:n_next]) or '-'}"
            + (f" … +{len(nxt) - n_next}" if len(nxt) > n_next else "")
        )
    return out


def flags(c: Campaign, q: Queue) -> list[str]:
    jobs = q.load()
    out = []
    alive, reason, _ = q.g.orchestrator_status()
    if not alive:
        out.append(f"  ORCHESTRATOR NOT RUNNING ({reason})")
    exps = c.experiments()
    live = job_map(q)
    for eid, e in exps.items():
        if e.status == "active" and eid not in live and e.short_id not in live:
            done = [j for j in jobs.values() if short_id(j.id) == e.short_id]
            out.append(f"  {eid}: active with no queued or running jobs" + (" (Outcome due?)" if done else ""))
    for j in jobs.values():
        if j.state == "failed":
            out.append(f"  job {j.job} [{j.id}] failed (exit {j.exit}) {j.note}".rstrip())
        if (
            j.state == "queued"
            and (b := q.blocked(j, jobs))
            and ("failed" in b or "not active" in b or "missing" in b or "exceeds host budget" in b)
        ):
            out.append(f"  job {j.job} blocked: {b}")
    if n := len(c.pending_review()):
        out.append(f"  {n} agent rulings awaiting review (`review`)")
    return out


def cmd_board(c: Campaign, q: Queue, a) -> None:
    exps = c.experiments()
    live = job_map(q)
    done_on = {ev.id: ev.date for ev in c.events() if ev.event == "completed"}
    id_w = max((len(eid) for eid in exps), default=12)
    print(f"CAMPAIGN {c.name}" + (f" ({c.campaign_status})" if c.campaign_status else ""))
    print(f"  {orchestrator_line(q)}  |  {budget_line(q)}")
    for st in STATUSES:
        rows = [
            e
            for e in exps.values()
            if e.status == st
            and (not a.thesis or a.thesis in (e.meta.get("thesis") or []))
            and (not a.category or e.short_id.startswith(a.category + "."))
        ]
        rows.sort(key=lambda e: (PRIORITIES.index(e.meta["priority"]), e.id))
        if st == "completed":
            rows.sort(key=lambda e: (done_on.get(e.id, ""), e.id))
        print(f"{st.upper()} ({len(rows)})")
        if st == "completed" and not a.all:
            rows = rows[-a.n :] if len(rows) > a.n else rows
            if len(rows) == a.n:
                print(f"  (showing {len(rows)}; --all for every one)")
        for e in rows:
            th = ",".join(str(x) for x in (e.meta.get("thesis") or []))
            n_live = len(live.get(e.id, live.get(e.short_id, [])))
            js = f"  jobs {n_live}" if n_live else ""
            print(f"  {e.meta['priority']} {e.id:{id_w}} {e.meta['title'][:66]:66} [{th}]{js}")
    print("LANES")
    print("\n".join(lanes(c, q)))
    fl = flags(c, q)
    if fl:
        print("FLAGS")
        print("\n".join(fl))


def cmd_status(c: Campaign, q: Queue, a) -> None:
    u = usage()
    print(f"{u['time']}  cpu {u['cpu']}  gpu {u['gpu']}")
    print(f"  {orchestrator_line(q)}  |  {budget_line(q)}")
    print("\n".join(lanes(c, q, n_next=3)))
    print("\n".join(flags(c, q)) or "  no flags")


def cmd_heartbeat(c: Campaign, q: Queue, a) -> None:
    """Periodic wake-up check (protocol section 7): ACT with reasons, or OK."""
    acts = q.heartbeat(a.depth)
    print(f"{c.name} heartbeat {time.strftime('%Y-%m-%d %H:%M')}")
    if c.is_draft:
        print("  campaign is a draft: theses await the human, so approve nothing; prepare code and analyses only")
    elif c.is_suspended:
        print("  campaign is suspended: do not approve experiments or queue jobs until the human lifts suspension")
    elif c.is_inactive:
        print(f"  campaign status is {c.campaign_status!r}: no autonomous approvals")
    print("\n".join("  " + s for s in acts) or "  nothing due")
    if n := len(c.pending_review()):
        print(f"  {n} agent rulings awaiting review (`review`)")
    print("HEARTBEAT: " + ("ACT" if acts and not c.is_inactive else "OK"))


def cmd_deps(c: Campaign, q: Queue, a) -> None:
    exps = c.experiments()
    down: dict[str, list[str]] = {}
    for eid, e in exps.items():
        for d in e.meta.get("depends") or []:
            down.setdefault(d, []).append(eid)

    def label(eid: str) -> str:
        e = exps.get(eid)
        return (
            f"{eid} ({e.status}, {e.meta['priority']}) {e.meta['title'][:60]}"
            if e
            else f"{eid} (external/missing)"
        )

    def up(eid: str, depth: int, seen: set[str]) -> None:
        for d in (exps[eid].meta.get("depends") or []) if eid in exps else []:
            print("  " * depth + "<- " + label(d))
            if d not in seen:
                up(d, depth + 1, seen | {d})

    ids = sorted(exps) if a.all else [c.qualify(a.id)]
    for eid in ids:
        if a.all and not (exps[eid].meta.get("depends") or down.get(eid)):
            continue
        print(label(eid))
        up(eid, 1, {eid})
        for d in sorted(down.get(eid, [])):
            print("  -> " + label(d))


def cmd_theses(c: Campaign, q: Queue, a) -> None:
    exps = c.experiments()
    last: dict[str, str] = {}
    for ev in c.events():
        last[ev.id] = ev.date
    for t, title in c.theses.items():
        mine = [e for e in exps.values() if t in (e.meta.get("thesis") or [])]
        print(f"{t} {title[:90]}")
        for st in STATUSES:
            ids = sorted(e.id for e in mine if e.status == st)
            print(f"  {st:9} {len(ids):2}  {' '.join(ids)}")
        print(f"  last activity {max((last.get(e.id, '') for e in mine), default='') or '-'}")


def cmd_check(c: Campaign, q: Queue, a) -> None:
    live = {j.id: [j.job] for j in q.load().values() if j.state in ("queued", "running", "held")}
    errs = c.check(None if a.no_git else "HEAD", live)
    print("\n".join(errs) or "ok")
    sys.exit(1 if errs else 0)


# ---------------------------------------------------------------------------------------------------------------- moves


def cmd_new(c: Campaign, q: Queue, a) -> None:
    cost = {"gpu": a.gpu, "cpu": a.cpu}
    e = c.new(a.category, a.title, text_arg(a.objective), text_arg(a.context), a.priority, a.thesis, a.depends, cost)
    try:
        rel = e.path.resolve().relative_to(repo_root(c.root).resolve())
    except Exception:  # noqa: BLE001
        rel = e.path
    print(f"{e.id} ({rel})")


def cmd_approve(c: Campaign, q: Queue, a) -> None:
    e = c.get(a.id)
    assert e.status == "backlog", f"{e.id} is {e.status}"
    assert not c.is_suspended, f"campaign {c.name!r} is suspended; lift suspension before approving experiments"
    pr = e.meta["priority"]
    if a.by == "agent":
        assert pr in AGENT_APPROVABLE, f"the agent may approve only {AGENT_APPROVABLE}; {e.id} is {pr}"
        txt = f"agent ({a.lane}, {pr})" if a.lane else f"agent ({pr})"
    else:
        txt = "human"
    if a.note:
        txt += f": {a.note}"
    c.move(e, "active")
    c.append_ledger(e.id, "approved", txt)
    print(f"{e.id} -> active ({txt})")


def cmd_complete(c: Campaign, q: Queue, a) -> None:
    e = c.get(a.id)
    assert e.status == "active", f"{e.id} is {e.status}"
    assert e.sections.get("Outcome", "").strip(), f"write the Outcome of {e.id} first"
    live = [
        j.job
        for j in q.load().values()
        if short_id(j.id) == e.short_id and j.state in ("queued", "running", "held")
    ]
    assert not live, f"{e.id} still has jobs: {live}"
    c.move(e, "completed")
    c.append_ledger(e.id, "completed", a.summary)
    print(f"{e.id} -> completed")


def agent_text(a, text: str) -> str:
    """Agent rulings carry the review tag so they surface in `review` and status summaries."""
    if a.by != "agent":
        return text
    assert a.note, "an agent ruling needs --note with the reason (and, for an icebox, the trigger to revisit)"
    return f"agent {REVIEW_TAG}: {text}"


def cmd_reprio(c: Campaign, q: Queue, a) -> None:
    assert a.priority in PRIORITIES
    e = c.get(a.id)
    old = e.meta["priority"]
    if a.by == "agent":
        assert {old, a.priority} <= set(AGENT_PRIORITIES), (
            f"the agent reprioritises only within {AGENT_PRIORITIES}; {e.id} {old} -> {a.priority}"
        )
    e.meta["priority"] = a.priority
    e.save()
    c.append_ledger(e.id, "reprioritised", agent_text(a, f"{old} -> {a.priority}" + (f": {a.note}" if a.note else "")))


def cmd_icebox(c: Campaign, q: Queue, a) -> None:
    e = c.get(a.id)
    assert e.status != "completed", f"{e.id} is completed; reopen it first"
    text = agent_text(a, a.note or "P9")
    e.meta["priority"] = "P9"
    e.save()
    if e.status == "active":
        c.move(e, "backlog")
    c.append_ledger(e.id, "iceboxed", text)


def cmd_reopen(c: Campaign, q: Queue, a) -> None:
    e = c.get(a.id)
    assert e.status == "completed", f"{e.id} is {e.status}"
    c.move(e, "backlog")
    c.append_ledger(e.id, "reopened", a.note or "human")


def cmd_decision(c: Campaign, q: Queue, a) -> None:
    """Human rulings, or agent adoptions under a rule the campaign states in advance (marked for review)."""
    a.note = a.note or (a.text if a.by == "agent" else None)
    c.append_ledger(NO_ID, "decision", agent_text(a, a.text))


def cmd_review(c: Campaign, q: Queue, a) -> None:
    rows = c.pending_review()
    print("\n".join(f"  {ev.date} | {ev.id} | {ev.event} | {ev.text}" for ev in rows) or "  nothing awaiting review")


def cmd_reviewed(c: Campaign, q: Queue, a) -> None:
    n = len(c.pending_review())
    c.append_ledger(NO_ID, "reviewed", f"human: {n} agent rulings" + (f": {a.note}" if a.note else ""))
    print(f"marked {n} reviewed")


def cmd_log(c: Campaign, q: Queue, a) -> None:
    c.get(a.id).append_log(a.headline, text_arg(a.body))


def cmd_steer(c: Campaign, q: Queue, a) -> None:
    e = c.get(a.id)
    i = e.body.index("\n## Agent Execution Log")
    quote = text_arg(a.quote).strip().replace("\n", "\n> ")
    e.body = e.body[:i].rstrip("\n") + f"\n\n**{a.date or today()}:**\n> {quote}\n" + e.body[i:]
    e.save()


def cmd_commit(c: Campaign, q: Queue, a) -> None:
    live = {j.id: [j.job] for j in q.load().values() if j.state in ("queued", "running", "held")}
    errs = c.check("HEAD", live)
    if errs:
        sys.exit("check failed, nothing committed:\n" + "\n".join(errs))
    repo = repo_root(c.root)
    git(repo, "add", "-A", "--", str(c.root))
    msg = f"campaign({'human' if a.human else 'agent'}): {a.summary}"
    if a.trailer:
        msg += f"\n\n{a.trailer}"
    r = git(repo, "commit", "-m", msg, "--", str(c.root), check=False)
    print(r.stdout.strip() or r.stderr.strip())
    sys.exit(r.returncode)


# ---------------------------------------------------------------------------------------------------------------- queue


def cmd_queue(c: Campaign, q: Queue, a) -> None:
    j = q.add(
        a.id,
        a.job,
        track=a.track or "cpu",
        cmd=a.cmd,
        after=a.after,
        rank=a.rank,
        allow_dirty=a.allow_dirty,
        profile=a.profile,
        gpu=a.gpu,
        cpu=a.cpus,
        mem_gb=a.mem,
        io=a.io,
        standalone=a.standalone,
        force=a.force,
    )
    res = j.resources
    mode = " [standalone]" if j.mode == "standalone" else ""
    res_txt = f"gpu={res['gpu']} cpu={res['cpu']} mem={res['mem_gb']}G io={res['io']}"
    print(f"queued {j.key} [{j.id}] ({j.profile}: {res_txt}){mode} at commit {j.commit}")


def cmd_exec(c: Campaign, q: Queue, a) -> None:
    """Standalone single-job foreground execution (without the global Orchestrator)."""
    j = q.exec_standalone(
        a.id,
        a.job,
        a.cmd,
        profile=a.profile,
        track=a.track,
        allow_dirty=a.allow_dirty,
        gpu=a.gpu,
        cpu=a.cpus,
        mem_gb=a.mem,
        io=a.io,
        force=a.force,
        poll=a.poll,
    )
    print(f"{j.key} [{j.id}] {j.state} (exit {j.exit}) log={q.g.log_path(j)}")
    sys.exit(0 if j.state == "done" else (j.exit if isinstance(j.exit, int) and j.exit != 0 else 1))


def cmd_jobs(c: Campaign, q: Queue, a) -> None:
    jobs = q.load()
    rows = (
        q.ordered(jobs, a.track)
        if not a.state
        else [j for j in jobs.values() if j.state == a.state and (not a.track or j.track == a.track)]
    )
    for j in rows:
        b = q.blocked(j, jobs) if j.state == "queued" else ""
        t = fmt_age(j.started) if j.state == "running" else (j.finished or j.queued)
        g = f" gpus={j.gpu_ids}" if j.gpu_ids else ""
        m = " [standalone]" if j.mode == "standalone" else ""
        print(f"{j.profile:9} {j.state:9} {j.rank:4} {j.job:34} [{j.id}]{g} {t}{m} {b}".rstrip())


def cmd_rank(c: Campaign, q: Queue, a) -> None:
    j = q.get(a.job)
    j.rank = a.rank
    q.save(j)


def cmd_first(c: Campaign, q: Queue, a) -> None:
    j = q.get(a.job)
    same = [x.rank for x in q.load().values() if x.track == j.track and x.state == "queued" and x.key != j.key]
    j.rank = min(same, default=j.rank) - 1
    q.save(j)


def cmd_hold(c: Campaign, q: Queue, a) -> None:
    q.set_state(a.job, "held", ("queued",))


def cmd_release(c: Campaign, q: Queue, a) -> None:
    q.set_state(a.job, "queued", ("held",))


def cmd_cancel(c: Campaign, q: Queue, a) -> None:
    print(q.cancel(a.job).state)


def cmd_retry(c: Campaign, q: Queue, a) -> None:
    q.retry(a.job)


def cmd_run(c: Campaign, q: Queue, a) -> None:
    done = q.run_experiment(a.experiment, poll=a.poll, force=a.force)
    for j in done:
        print(f"{j.key} [{j.id}] {j.state} (exit {j.exit})")
    if any(j.state == "failed" for j in done):
        sys.exit(1)


def build_parser(prog: str | None = None) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog=prog,
        description="Manage research campaigns, experiment files, ledgers, validation, and job submissions.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument("--campaign", help="Target campaign name (inferred automatically from qualified `<campaign>:<ID>`)")
    ap.add_argument("--docs", help="Override campaign docs directory (default: `<repo>/docs/experiments`)")
    ap.add_argument(
        "--skill",
        action="store_true",
        help="Print the experimental philosophy + protocol briefing (and campaign context if --campaign is given)",
    )
    sp = ap.add_subparsers(dest="command")

    sp.add_parser("skill", help="Print the experimental philosophy + protocol briefing")

    p = sp.add_parser("init", help="Scaffold a new campaign directory")
    p.add_argument("name", help="Campaign directory name (normalized to snake_case)")
    p.add_argument("--title", help="Human-readable campaign title")

    p = sp.add_parser("board")
    p.add_argument("--thesis")
    p.add_argument("--category")
    p.add_argument("--all", action="store_true")
    p.add_argument("-n", type=int, default=12)

    sp.add_parser("status").add_argument("--brief", action="store_true")
    sp.add_parser("heartbeat").add_argument("--depth", type=int, default=1)
    p = sp.add_parser("deps")
    p.add_argument("id", nargs="?")
    p.add_argument("--all", action="store_true")
    sp.add_parser("theses")
    sp.add_parser("check").add_argument("--no-git", action="store_true")

    p = sp.add_parser("new")
    p.add_argument("category")
    p.add_argument("title")
    p.add_argument("--objective", required=True)
    p.add_argument("--context", required=True)
    p.add_argument("--priority", default="P2", choices=PRIORITIES)
    p.add_argument("--thesis", nargs="+", required=True)
    p.add_argument("--depends", nargs="*", default=[])
    p.add_argument("--gpu", default="0 h")
    p.add_argument("--cpu", default="0 h")

    p = sp.add_parser("approve")
    p.add_argument("id")
    p.add_argument("--by", choices=("human", "agent"), default="human")
    p.add_argument("--lane", choices=("gpu", "cpu", "io"))
    p.add_argument("--note")

    p = sp.add_parser("complete")
    p.add_argument("id")
    p.add_argument("summary")

    for n in ("reprio", "icebox"):
        p = sp.add_parser(n)
        p.add_argument("id")
        if n == "reprio":
            p.add_argument("priority")
        p.add_argument("--note")
        p.add_argument("--by", choices=("human", "agent"), default="human")

    p = sp.add_parser("reopen")
    p.add_argument("id")
    p.add_argument("--note")

    p = sp.add_parser("decision")
    p.add_argument("text")
    p.add_argument("--by", choices=("human", "agent"), default="human")
    p.add_argument("--note")

    sp.add_parser("review")
    sp.add_parser("reviewed").add_argument("--note")

    p = sp.add_parser("log")
    p.add_argument("id")
    p.add_argument("headline")
    p.add_argument("--body")

    p = sp.add_parser("steer")
    p.add_argument("id")
    p.add_argument("quote")
    p.add_argument("--date")

    p = sp.add_parser("commit")
    p.add_argument("summary")
    p.add_argument("--human", action="store_true")
    p.add_argument("--trailer")

    for cmd_name in ("queue", "exec"):
        p = sp.add_parser(cmd_name)
        p.add_argument("id")
        p.add_argument("--job", required=True)
        p.add_argument("--profile", choices=tuple(PROFILES))
        p.add_argument("--track", choices=TRACKS)
        p.add_argument("--gpu", type=int)
        p.add_argument("--cpus", type=int)
        p.add_argument("--mem", type=int)
        p.add_argument("--io", type=int)
        p.add_argument("--cmd", required=True)
        p.add_argument("--allow-dirty", action="store_true")
        p.add_argument("--force", action="store_true")
        if cmd_name == "queue":
            p.add_argument("--after", nargs="*", default=[])
            p.add_argument("--rank", type=int, default=100)
            p.add_argument("--standalone", action="store_true")
        else:
            p.add_argument("--poll", type=float, default=1.0)

    p = sp.add_parser("jobs")
    p.add_argument("--track", choices=TRACKS)
    p.add_argument("--state")

    p = sp.add_parser("rank")
    p.add_argument("job")
    p.add_argument("rank", type=int)
    for n in ("first", "hold", "release", "cancel", "retry"):
        sp.add_parser(n).add_argument("job")

    p = sp.add_parser("run")
    p.add_argument("--experiment", required=True, help="Drain standalone jobs for this single experiment in foreground")
    p.add_argument("--poll", type=float, default=2.0)
    p.add_argument("--force", action="store_true")

    return ap


def main(argv: list[str] | None = None, *, prog: str | None = None) -> None:
    ap = build_parser(prog=prog)
    a = ap.parse_args(argv)
    if a.skill or a.command == "skill":
        emit_skill(a.campaign, a.docs)
        return
    if not a.command:
        ap.error("a command (or --skill) is required")

    _, docs = resolve_docs_dir(a.docs)
    if a.command == "init":
        name = normalize_campaign_name(a.name)
        try:
            c = Campaign.init(docs / name, title=a.title)
        except AssertionError as ex:
            sys.exit(f"refused: {ex}")
        print(f"initialized campaign `{c.name}` at {c.root}")
        return

    inferred = getattr(a, "id", None) or getattr(a, "experiment", None)
    c = pick(a.campaign, docs=docs, inferred_from_id=inferred)
    q = Queue(c)
    try:
        globals()["cmd_" + a.command](c, q, a)
    except OrchestratorError as ex:
        print(str(ex), file=sys.stderr)
        sys.exit(2)
    except (AssertionError, KeyError) as ex:
        sys.exit(f"refused: {ex}")


if __name__ == "__main__":
    main()
