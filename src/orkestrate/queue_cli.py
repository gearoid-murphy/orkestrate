"""
Host-wide global queue control plane CLI (`orkestrate queue` / `ork-queue`) driven by the Orchestrator
agent session (docs/orchestrator_protocol.md).
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

from orkestrate.campaign_cli import resolve_docs_dir
from orkestrate.config import normalize_name, read_bundled_doc
from orkestrate.queue import (
    CAMPAIGN_TIERS,
    PROFILES,
    RESOURCE_KEYS,
    TRACKS,
    GlobalQueue,
    OrchestratorError,
    usage,
)
from orkestrate.store import Campaign, find_campaigns, normalize_campaign_name


def emit_skill(gq: GlobalQueue) -> None:
    """Print the Orchestrator protocol briefing followed by a live global queue snapshot."""
    print(read_bundled_doc("orchestrator_protocol.md").rstrip())
    print("\n\n---\n\n## Live Queue Snapshot\n")
    cmd_status(gq, argparse.Namespace())


def fmt_age(t0: str) -> str:
    if not t0:
        return ""
    s = time.time() - time.mktime(time.strptime(t0, "%Y-%m-%d %H:%M:%S"))
    return f"{int(s // 3600)}h{int(s % 3600 // 60):02d}m"


def cmd_watch(gq: GlobalQueue, a) -> None:
    res = gq.watch(
        poll=a.poll,
        max_wait=a.max_wait,
        handoff_seconds=a.handoff,
        session_id=a.session_id or os.environ.get("AGENT_SESSION_ID", ""),
        wake_on_idle=a.wake_on_idle,
    )
    print(f"WATCH WAKE ({res.reason}, elapsed {res.elapsed_s:.1f}s, {len(res.events)} events)")
    for ev in res.events[-30:]:
        scope = "/".join(p for p in (ev.get("repo"), ev.get("campaign")) if p)
        tag = f"[{scope}] " if scope else ""
        print(f"  {ev.get('ts', '')} {ev.get('kind', ''):16} {tag}{ev.get('detail', '')}")


def cmd_step(gq: GlobalQueue, a) -> None:
    if a.refresh_lease:
        gq.write_lease(
            {
                "state": "handoff",
                "pid": os.getpid(),
                "session_id": a.session_id or "",
                "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "heartbeat_at": time.time(),
                "handoff_until": time.time() + a.refresh_lease,
                "poll_seconds": 0,
            }
        )
    launched = gq.step()
    if launched:
        print(
            "launched: "
            + ", ".join(
                f"{j.key} [{j.id}] ({j.profile}" + (f" gpus={j.gpu_ids}" if j.gpu_ids else "") + ")"
                for j in launched
            )
        )
    else:
        print("step: nothing launched")


def cmd_stop(gq: GlobalQueue, a) -> None:
    print(gq.stop_orchestrator())


def cmd_status(gq: GlobalQueue, a) -> None:
    u = usage()
    alive, reason, lease = gq.orchestrator_status()
    cfg = gq.load_config()
    jobs = gq.load()
    used = gq.used_resources(jobs)
    bud = cfg["budget"]

    print(f"{u['time']}  cpu {u['cpu']}  gpu {u['gpu']}")
    orch_txt = f"ACTIVE ({reason}, pid={lease.get('pid') if lease else '?'})" if alive else f"NOT RUNNING ({reason})"
    print(f"ORCHESTRATOR: {orch_txt}  (queue={gq.root})")
    print(
        "BUDGET: "
        + "  ".join(f"{k} {used[k]}/{bud[k]}" for k in RESOURCE_KEYS)
        + f"  (min_free_mem={cfg['safety']['min_free_mem_gb']}G)"
    )

    if cfg.get("campaigns"):
        print("CAMPAIGN POLICIES")
        for camp, pol in sorted(cfg["campaigns"].items()):
            fl = [f"tier={pol.get('tier', 'normal')}"]
            if pol.get("paused"):
                fl.append("PAUSED")
            if pol.get("paused_profiles"):
                fl.append("paused_profiles=" + ",".join(pol["paused_profiles"]))
            print(f"  {camp:28} {' '.join(fl)}")

    print("LANES")
    for track in TRACKS:
        order = gq.ordered(jobs, track=track, cfg=cfg)
        run = [
            f"{j.key} [{j.id}] ({j.profile}"
            + (f" gpus={j.gpu_ids}" if j.gpu_ids else "")
            + f") {fmt_age(j.started)}"
            for j in order
            if j.state == "running"
        ]
        nxt = [
            f"{j.key} [{j.id}]" + (f" ({b})" if (b := gq.blocked(j, jobs, cfg)) else "")
            for j in order
            if j.state in ("queued", "held")
        ]
        print(f"  {track:3}: running {', '.join(run) or '-'}")
        print(f"       next {', '.join(nxt[:4]) or '-'}" + (f" … +{len(nxt) - 4}" if len(nxt) > 4 else ""))

    alerts: list[str] = []
    for j in jobs.values():
        if j.state == "failed":
            alerts.append(f"  FAILED {j.key} [{j.id}] (exit {j.exit}) {j.note}".rstrip())
        elif (
            j.state == "queued"
            and (b := gq.blocked(j, jobs, cfg))
            and ("failed" in b or "missing" in b or "not active" in b or "exceeds host budget" in b)
        ):
            alerts.append(f"  BLOCKED {j.key} [{j.id}]: {b}")
    if alerts:
        print("ALERTS")
        print("\n".join(alerts))

    st = gq.load_orch_state()
    if st.get("notes"):
        print("DIRECTIVES")
        for n in st["notes"][-5:]:
            print(f"  - {n}")


def cmd_jobs(gq: GlobalQueue, a) -> None:
    cfg = gq.load_config()
    jobs = gq.load(campaign=a.campaign, repo=a.repo)
    if a.all:
        rows = sorted(jobs.values(), key=lambda j: (j.queued, j.key))
        if a.track:
            rows = [j for j in rows if j.track == a.track]
        if a.state:
            rows = [j for j in rows if j.state == a.state]
    elif a.state:
        rows = [j for j in jobs.values() if j.state == a.state and (not a.track or j.track == a.track)]
    else:
        rows = gq.ordered(jobs, track=a.track, campaign=a.campaign, repo=a.repo, cfg=cfg)

    for j in rows:
        b = gq.blocked(j, jobs, cfg) if j.state == "queued" else ""
        t = fmt_age(j.started) if j.state == "running" else (j.finished or j.queued)
        r = j.resources
        res_s = f"g{r['gpu']} c{r['cpu']} m{r['mem_gb']} io{r['io']}"
        g = f" gpus={j.gpu_ids}" if j.gpu_ids else ""
        m = " [standalone]" if j.mode == "standalone" else ""
        print(f"{j.profile:9} {j.state:9} {j.rank:4} {j.key:42} [{j.id}] ({res_s}){g} {t}{m} {b}".rstrip())


def cmd_events(gq: GlobalQueue, a) -> None:
    st = gq.load_orch_state()
    offset = int(st.get("events_offset", 0)) if a.since_cursor else 0
    evs, new_off = gq.read_events(offset)
    if a.repo:
        norm_r = normalize_name(a.repo)
        evs = [e for e in evs if e.get("repo") == norm_r]
    if a.campaign:
        norm_c = normalize_campaign_name(a.campaign)
        evs = [e for e in evs if e.get("campaign") == norm_c]
    if not a.since_cursor and a.tail:
        evs = evs[-a.tail :]
    for ev in evs:
        scope = "/".join(p for p in (ev.get("repo"), ev.get("campaign")) if p)
        tag = f"[{scope}] " if scope else ""
        print(f"{ev.get('ts', '')} {ev.get('kind', ''):16} {tag}{ev.get('detail', '')}")
    if a.advance_cursor:
        st["events_offset"] = new_off
        gq.save_orch_state(st)


def cmd_priority(gq: GlobalQueue, a) -> None:
    pol = gq.set_campaign_policy(a.campaign, tier=a.tier)
    print(f"{gq._normalize_policy_key(a.campaign)}: {pol}")


def cmd_pause(gq: GlobalQueue, a) -> None:
    if a.profile:
        pol = gq.set_campaign_policy(a.campaign, pause_profiles=a.profile)
    else:
        pol = gq.set_campaign_policy(a.campaign, paused=True)
    print(f"{gq._normalize_policy_key(a.campaign)}: {pol}")


def cmd_resume(gq: GlobalQueue, a) -> None:
    if a.profile:
        pol = gq.set_campaign_policy(a.campaign, resume_profiles=a.profile)
    else:
        pol = gq.set_campaign_policy(a.campaign, paused=False)
    print(f"{gq._normalize_policy_key(a.campaign)}: {pol}")


def cmd_budget(gq: GlobalQueue, a) -> None:
    if any(v is not None for v in (a.gpu, a.cpu, a.mem, a.io, a.min_free_mem, a.reservation_wait)):
        cfg = gq.set_budget(
            gpu=a.gpu,
            cpu=a.cpu,
            mem_gb=a.mem,
            io=a.io,
            min_free_mem_gb=a.min_free_mem,
            reservation_wait_min=a.reservation_wait,
        )
    else:
        cfg = gq.load_config()
    print(f"budget={cfg['budget']} safety={cfg['safety']} reservation_wait_min={cfg['reservation_wait_min']}")


def cmd_rank(gq: GlobalQueue, a) -> None:
    j = gq.get(a.job)
    j.rank = a.rank
    gq.save(j)
    print(f"{j.key}: rank={j.rank}")


def cmd_first(gq: GlobalQueue, a) -> None:
    j = gq.get(a.job)
    same = [x.rank for x in gq.load().values() if x.track == j.track and x.state == "queued" and x.key != j.key]
    j.rank = min(same, default=j.rank) - 1
    gq.save(j)
    print(f"{j.key}: rank={j.rank}")


def cmd_hold(gq: GlobalQueue, a) -> None:
    j = gq.set_state(a.job, "held", ("queued",))
    print(f"{j.key}: {j.state}")


def cmd_release(gq: GlobalQueue, a) -> None:
    j = gq.set_state(a.job, "queued", ("held",))
    print(f"{j.key}: {j.state}")


def cmd_cancel(gq: GlobalQueue, a) -> None:
    j = gq.cancel(a.job)
    print(f"{j.key}: {j.state}")


def cmd_retry(gq: GlobalQueue, a) -> None:
    j = gq.retry(a.job)
    print(f"{j.key}: {j.state}")


def cmd_repos(gq: GlobalQueue, a) -> None:
    repos = gq.load_repos()
    if not repos:
        print("no repositories registered yet")
        return
    for name, info in sorted(repos.items()):
        print(f"  {name:24} docs={info.get('docs_dir', '')}  last_seen={info.get('last_seen', '')}")


def cmd_review(gq: GlobalQueue, a) -> None:
    targets: list[tuple[str, Path]] = []
    if a.docs:
        targets.append(("", Path(a.docs).expanduser().resolve()))
    else:
        seen_paths: set[Path] = set()
        for rname, info in sorted(gq.load_repos().items()):
            d = Path(info["docs_dir"]).resolve()
            if d.is_dir() and d not in seen_paths:
                seen_paths.add(d)
                targets.append((rname, d))
        _, cwd_docs = resolve_docs_dir()
        if cwd_docs.is_dir() and cwd_docs not in seen_paths:
            targets.append(("", cwd_docs))

    total = 0
    for rname, docs in targets:
        for root in find_campaigns(docs):
            c = Campaign.load(root)
            rows = c.pending_review()
            if rows:
                header = f"{rname}/{c.name}" if rname else c.name
                print(f"{header} ({len(rows)}):")
                for ev in rows:
                    print(f"  {ev.date} | {ev.id} | {ev.event} | {ev.text}")
                total += len(rows)
    if total == 0:
        print("nothing awaiting review across registered repositories")


def cmd_note(gq: GlobalQueue, a) -> None:
    st = gq.load_orch_state()
    if a.clear:
        st["notes"] = []
        gq.save_orch_state(st)
        print("cleared directives")
        return
    if a.text:
        st.setdefault("notes", []).append(f"{time.strftime('%Y-%m-%d %H:%M')} {a.text}")
        gq.save_orch_state(st)
    for n in st.get("notes", []):
        print(f"  - {n}")


def build_parser(prog: str | None = None) -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog=prog,
        description="Host-wide multi-repo, multi-GPU job queue control plane driven by the Orchestrator session.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    ap.add_argument(
        "--skill",
        action="store_true",
        help="Print the Orchestrator protocol briefing + live global queue snapshot",
    )
    sp = ap.add_subparsers(dest="command")

    sp.add_parser("skill", help="Print the Orchestrator protocol briefing + live global queue snapshot")

    p = sp.add_parser("watch")
    p.add_argument("--poll", type=float, default=5.0)
    p.add_argument("--max-wait", type=float, default=1800.0)
    p.add_argument("--handoff", type=float, default=90.0)
    p.add_argument("--session-id", default="")
    p.add_argument("--wake-on-idle", action="store_true")

    p = sp.add_parser("step")
    p.add_argument(
        "--refresh-lease",
        type=float,
        default=0.0,
        help="Write a handoff lease valid for N seconds (for timer-ticked orchestration)",
    )
    p.add_argument("--session-id", default="")

    sp.add_parser("stop")
    sp.add_parser("status")
    sp.add_parser("repos")

    p = sp.add_parser("jobs")
    p.add_argument("--repo")
    p.add_argument("--campaign")
    p.add_argument("--track", choices=TRACKS)
    p.add_argument("--state")
    p.add_argument("--all", action="store_true")

    p = sp.add_parser("events")
    p.add_argument("--since-cursor", action="store_true")
    p.add_argument("--advance-cursor", action="store_true")
    p.add_argument("--tail", type=int, default=25)
    p.add_argument("--repo")
    p.add_argument("--campaign")

    p = sp.add_parser("priority")
    p.add_argument("campaign", help="`<campaign>` or `<repo>/<campaign>`")
    p.add_argument("tier", choices=CAMPAIGN_TIERS)

    for n in ("pause", "resume"):
        p = sp.add_parser(n)
        p.add_argument("campaign", help="`<campaign>` or `<repo>/<campaign>`")
        p.add_argument("--profile", nargs="*", choices=tuple(PROFILES))

    p = sp.add_parser("budget")
    p.add_argument("--gpu", type=int)
    p.add_argument("--cpu", type=int)
    p.add_argument("--mem", type=int)
    p.add_argument("--io", type=int)
    p.add_argument("--min-free-mem", type=int)
    p.add_argument("--reservation-wait", type=float)

    p = sp.add_parser("rank")
    p.add_argument("job")
    p.add_argument("rank", type=int)
    for n in ("first", "hold", "release", "cancel", "retry"):
        sp.add_parser(n).add_argument("job")

    p = sp.add_parser("review")
    p.add_argument("--docs")

    p = sp.add_parser("note")
    p.add_argument("text", nargs="?")
    p.add_argument("--clear", action="store_true")

    return ap


def main(argv: list[str] | None = None, *, prog: str | None = None) -> None:
    ap = build_parser(prog=prog)
    a = ap.parse_args(argv)
    gq = GlobalQueue()
    if a.skill or a.command == "skill":
        emit_skill(gq)
        return
    if not a.command:
        ap.error("a command (or --skill) is required")
    try:
        globals()["cmd_" + a.command](gq, a)
    except OrchestratorError as ex:
        print(str(ex), file=sys.stderr)
        sys.exit(2)
    except (AssertionError, KeyError) as ex:
        sys.exit(f"refused: {ex}")


if __name__ == "__main__":
    main()
