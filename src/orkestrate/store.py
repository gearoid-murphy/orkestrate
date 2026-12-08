"""
Campaign files (docs/experiment_protocol.md sections 1-5, 10): the campaign, its experiment files and the ledger,
parsing, validation, and lifecycle moves.

A campaign is a directory holding `campaign.md` (a `## Categories` section of `- **CODE**: explanation` items and
thesis headings `T1 ...`) and `ledger.md`, with experiment files in `backlog/`, `active/`, and `completed/`. Each
experiment file is YAML front matter followed by the ordered sections in `SECTIONS`; the directory it sits in is its
status.

Experiment IDs always use the campaign-qualified format `<campaign>:<CAT>.<NNN>` (e.g. `sparse_attn:ARCH.001`), while
filenames remain `<status>/<CAT>.<NNN>.md`.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import os
import re
import subprocess
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from orkestrate.config import default_queue_dir, normalize_name

STATUSES: tuple[str, ...] = ("backlog", "active", "completed")
PRIORITIES: tuple[str, ...] = ("P0", "P1", "P2", "P3", "P9")
AGENT_APPROVABLE: tuple[str, ...] = ("P1", "P2", "P3")
AGENT_PRIORITIES: tuple[str, ...] = ("P1", "P2", "P3")
REVIEW_TAG = "[review]"
REVIEW_EVENTS: tuple[str, ...] = ("reprioritised", "iceboxed", "decision")
REPRIO_RE = re.compile(r"\b(P\d) -> (P\d)\b")
LOG_SECTION = "Agent Execution Log (Append-Only)"
SECTIONS: tuple[str, ...] = ("Objective", "Context", "Human Steering", LOG_SECTION, "Outcome")
REQUIRED_SECTIONS: tuple[str, ...] = SECTIONS[:4]
META_KEYS: tuple[str, ...] = ("id", "title", "priority", "thesis", "depends", "cost", "created")
EVENT_STATUS: dict[str, str | None] = {
    "proposed": "backlog",
    "approved": "active",
    "completed": "completed",
    "reopened": "backlog",
    "iceboxed": "backlog",
    "reprioritised": None,
    "decision": None,
    "reviewed": None,
}
NO_ID_EVENTS: tuple[str, ...] = ("decision", "reviewed")
NO_ID = "-"
LEDGER_RE = re.compile(r"^- (\d{4}-\d{2}-\d{2}) \| (\S+) \| (\w+) \|\s?(.*)$")
THESIS_RE = re.compile(r"^#{2,4}\s+(T\d+)\b(.*)$", re.M)
CATEGORIES_RE = re.compile(r"^## Categories[ \t]*\n(.*?)(?=^## |\Z)", re.M | re.S)
CATEGORY_ITEM_RE = re.compile(r"^- \*\*([A-Z]+)\*\*\s*[:—-]?\s*(.*)$", re.M)
CAMPAIGN_STATUS_RE = re.compile(r"^Status:\s*\*\*([^*]+)\*\*", re.M)
INACTIVE_STATUS_PREFIXES: tuple[str, ...] = ("draft", "suspended", "stubbed", "closed", "concluded")

SHORT_ID_RE = re.compile(r"^([A-Z]+)\.(\d{3})$")
QUALIFIED_ID_RE = re.compile(r"^([a-z][a-z0-9_]*):([A-Z]+\.\d{3})$")
ANY_QUALIFIED_ID_RE = re.compile(r"(?<![A-Za-z0-9_/])([a-z][a-z0-9_]*):([A-Z]+\.\d{3})(?![A-Za-z0-9_]|\.[A-Za-z0-9_])")
FENCE_RE = re.compile(r"```.*?```", re.S)

LEDGER_HEADER = """# Ledger

Append-only: one line per event, newest last (experiment protocol section 4). An ID's current status is its latest
status event.

"""

CAMPAIGN_TEMPLATE = """# {title}

Status: **draft**, {date}.

## Categories

- **DATA**: datasets, preprocessing, synthetic controls, and splits.
- **ARCH**: model architecture, algorithms, and representations.
- **EVAL**: evaluation harnesses, ablations, nulls, slices, and the holdout.
- **PERF**: profiling, systems bottlenecks, memory layout, and throughput.

## Theses

### T1 Primary research thesis

State the hypothesis, what evidence would support or falsify it, and the key slices to measure.

## Adoption Rules

Define the criteria agreed with the human under which a result becomes the new reference default.
"""


def today() -> str:
    return dt.date.today().isoformat()


def now() -> str:
    return dt.datetime.now().strftime("%Y-%m-%d %H:%M")


def git(root: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], cwd=root, capture_output=True, text=True, check=check)


def repo_root(path: Path) -> Path:
    return Path(git(path, "rev-parse", "--show-toplevel").stdout.strip())


def normalize_campaign_name(name: str) -> str:
    """Normalize worktree-style kebab-case to canonical snake_case campaign directory name."""
    return normalize_name(name)


def split_id(eid: str) -> tuple[str | None, str]:
    """Split `<campaign>:<CAT>.<NNN>` -> `(campaign, CAT.NNN)`, or bare `<CAT>.<NNN>` -> `(None, CAT.NNN)`."""
    if ":" in eid:
        camp, sid = eid.split(":", 1)
        return normalize_campaign_name(camp), sid
    return None, eid


def short_id(eid: str) -> str:
    """Return `<CAT>.<NNN>` from either a qualified or bare experiment ID."""
    return split_id(eid)[1]


def qualify_id(campaign: str, eid: str) -> str:
    """Return `<campaign>:<CAT>.<NNN>`, normalizing any existing campaign prefix."""
    camp, sid = split_id(eid)
    return f"{camp or normalize_campaign_name(campaign)}:{sid}"


def strip_non_prose(body: str) -> str:
    """Remove fenced code blocks and the verbatim Human Steering section before prose ID checks."""
    secs = split_sections(body)
    if not secs:
        return FENCE_RE.sub("", body)
    kept = [text for name, text in secs.items() if name != "Human Steering"]
    return FENCE_RE.sub("", "\n".join(kept))


def _lock_dir() -> Path:
    base = default_queue_dir() / "locks"
    try:
        base.mkdir(parents=True, exist_ok=True)
        return base
    except OSError:
        fallback = Path(tempfile.gettempdir()) / "orkestrate-locks"
        fallback.mkdir(parents=True, exist_ok=True)
        return fallback


@contextlib.contextmanager
def _file_lock(target: Path) -> Iterator[None]:
    """Advisory cross-process lock kept outside the git tree so concurrent writers never tear experiment files."""
    digest = hashlib.sha256(str(target.resolve()).encode()).hexdigest()[:24]
    lock_path = _lock_dir() / f"{digest}.lock"
    with open(lock_path, "a+") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
        os.replace(tmp_name, path)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


# ---------------------------------------------------------------------------------------------------------------- files


def split_front_matter(text: str) -> tuple[dict, str]:
    if not text.startswith("---\n"):
        raise ValueError("no front matter")
    end = text.index("\n---\n", 4)
    meta = yaml.safe_load(text[4:end]) or {}
    return meta, text[end + 5 :]


def _flow(v) -> str:
    if isinstance(v, (list, tuple)):
        return "[" + ", ".join(str(x) for x in v) + "]"
    if isinstance(v, dict):
        return "{" + ", ".join(f"{k}: {x}" for k, x in v.items()) + "}"
    return str(v)


def dump_front_matter(meta: dict) -> str:
    lines = ["---"]
    for k in META_KEYS:
        v = meta.get(k)
        lines.append(f"{k}: {json.dumps(v) if k == 'title' else _flow(v)}")
    for k, v in meta.items():
        if k not in META_KEYS:
            lines.append(f"{k}: {_flow(v)}")
    return "\n".join(lines) + "\n---\n"


def split_sections(body: str) -> dict[str, str]:
    """Body text of each '## ' section (the '### ' entries of a log stay inside it)."""
    out: dict[str, str] = {}
    cur = None
    buf: list[str] = []
    for line in body.splitlines(keepends=True):
        if line.startswith("## "):
            if cur is not None:
                out[cur] = "".join(buf)
            cur, buf = line[3:].strip(), []
        elif cur is not None:
            buf.append(line)
    if cur is not None:
        out[cur] = "".join(buf)
    return out


@dataclass
class Experiment:
    path: Path
    status: str
    meta: dict
    body: str

    @property
    def short_id(self) -> str:
        return self.path.stem

    @property
    def campaign(self) -> str:
        return self.path.parents[1].name

    @property
    def id(self) -> str:
        raw = self.meta.get("id")
        return str(raw) if raw else f"{self.campaign}:{self.short_id}"

    @property
    def sections(self) -> dict[str, str]:
        return split_sections(self.body)

    @property
    def text(self) -> str:
        return dump_front_matter(self.meta) + self.body

    def save(self) -> None:
        with _file_lock(self.path):
            _atomic_write(self.path, self.text)

    def append_log(self, headline: str, body: str = "", when: str | None = None) -> None:
        """Append a dated entry to the Execution Log (before Outcome when one exists)."""
        entry = f"\n### {when or now()} · {headline}\n" + (f"\n{body.rstrip()}\n" if body.strip() else "")
        marker = "\n## Outcome"
        with _file_lock(self.path):
            if self.path.exists():
                self.meta, self.body = split_front_matter(self.path.read_text(encoding="utf-8"))
            if marker in self.body:
                i = self.body.index(marker)
                self.body = self.body[:i].rstrip("\n") + "\n" + entry + "\n" + self.body[i + 1 :]
            else:
                self.body = self.body.rstrip("\n") + "\n" + entry
            _atomic_write(self.path, self.text)


def load_experiment(path: Path) -> Experiment:
    meta, body = split_front_matter(path.read_text(encoding="utf-8"))
    return Experiment(path, path.parent.name, meta, body)


def render_experiment(
    meta: dict,
    objective: str,
    context: str,
    steering: str = "",
    log: str = "",
    outcome: str = "",
) -> str:
    parts = [
        dump_front_matter(meta),
        f"# {meta['id']} — {meta['title']}\n",
        f"\n## Objective\n\n{objective.strip()}\n",
        f"\n## Context\n\n{context.strip()}\n",
        "\n## Human Steering\n" + (f"\n{steering.strip()}\n" if steering.strip() else ""),
        f"\n## {LOG_SECTION}\n" + (f"\n{log.strip()}\n" if log.strip() else ""),
    ]
    if outcome.strip():
        parts.append(f"\n## Outcome\n\n{outcome.strip()}\n")
    return "".join(parts)


# --------------------------------------------------------------------------------------------------------------- ledger


@dataclass
class Event:
    date: str
    id: str
    event: str
    text: str
    line: int


def parse_ledger(text: str) -> tuple[list[Event], list[str]]:
    events, errors = [], []
    for i, line in enumerate(text.splitlines(), 1):
        if not line.startswith("- "):
            continue
        m = LEDGER_RE.match(line)
        if not m:
            errors.append(f"ledger.md:{i}: malformed line")
            continue
        d, eid, ev, txt = m.groups()
        if ev not in EVENT_STATUS:
            errors.append(f"ledger.md:{i}: unknown event {ev!r}")
        events.append(Event(d, eid, ev, txt, i))
    return events, errors


# ------------------------------------------------------------------------------------------------------------- campaign


@dataclass
class Campaign:
    root: Path
    meta: dict = field(default_factory=dict)
    theses: dict[str, str] = field(default_factory=dict)
    category_notes: dict[str, str] = field(default_factory=dict)
    campaign_status: str = ""

    @classmethod
    def init(cls, root: Path, title: str | None = None) -> Campaign:
        """Scaffold a new campaign directory with starter `campaign.md`, `ledger.md`, and status folders."""
        assert not (root / "campaign.md").exists(), f"{root / 'campaign.md'} already exists"
        root.mkdir(parents=True, exist_ok=True)
        for st in STATUSES:
            (root / st).mkdir(exist_ok=True)
        heading = title or root.name.replace("_", " ").title()
        _atomic_write(root / "campaign.md", CAMPAIGN_TEMPLATE.format(title=heading, date=today()))
        if not (root / "ledger.md").exists():
            _atomic_write(root / "ledger.md", LEDGER_HEADER)
        return cls.load(root)

    @classmethod
    def load(cls, root: Path) -> Campaign:
        text = (root / "campaign.md").read_text(encoding="utf-8")
        meta, body = split_front_matter(text) if text.startswith("---\n") else ({}, text)
        theses = {m.group(1): m.group(2).strip(" —-:") for m in THESIS_RE.finditer(body)}
        sm = CAMPAIGN_STATUS_RE.search(body)
        status = sm.group(1).strip().lower() if sm else ""
        return cls(root, meta, theses, parse_categories(body), status)

    @property
    def name(self) -> str:
        return self.root.name

    @property
    def is_draft(self) -> bool:
        return self.campaign_status.startswith("draft")

    @property
    def is_suspended(self) -> bool:
        return self.campaign_status.startswith("suspended")

    @property
    def is_inactive(self) -> bool:
        return any(self.campaign_status.startswith(p) for p in INACTIVE_STATUS_PREFIXES)

    @property
    def categories(self) -> list[str]:
        return list(self.category_notes)

    @property
    def ledger_path(self) -> Path:
        return self.root / "ledger.md"

    @property
    def bare_id_re(self) -> re.Pattern:
        if not self.categories:
            return re.compile(r"(?!)")
        return re.compile(
            r"(?<![A-Za-z0-9_:/])("
            + "|".join(map(re.escape, self.categories))
            + r")\.(\d{3})(?![A-Za-z0-9_]|\.[A-Za-z0-9_])"
        )

    def qualify(self, eid: str) -> str:
        """Normalize an experiment ID for this campaign (accepts bare `EVAL.001` or `camp:EVAL.001`)."""
        camp, sid = split_id(eid)
        if camp is not None:
            assert camp == self.name, f"{eid} belongs to campaign {camp!r}, not {self.name!r}"
        return f"{self.name}:{sid}"

    def experiments(self) -> dict[str, Experiment]:
        out: dict[str, Experiment] = {}
        for st in STATUSES:
            d = self.root / st
            if d.is_dir():
                for p in sorted(d.glob("*.md")):
                    e = load_experiment(p)
                    out.setdefault(e.id, e)
        return out

    def files(self) -> list[Path]:
        return [p for st in STATUSES if (self.root / st).is_dir() for p in sorted((self.root / st).glob("*.md"))]

    def get(self, eid: str) -> Experiment:
        camp, sid = split_id(eid)
        if camp is not None and camp != self.name:
            raise KeyError(f"{eid} belongs to campaign {camp!r}, not {self.name!r}")
        for st in STATUSES:
            p = self.root / st / f"{sid}.md"
            if p.exists():
                return load_experiment(p)
        raise KeyError(f"no experiment {eid}")

    def events(self) -> list[Event]:
        if not self.ledger_path.exists():
            return []
        return parse_ledger(self.ledger_path.read_text(encoding="utf-8"))[0]

    def append_ledger(self, eid: str, event: str, text: str, date: str | None = None) -> None:
        assert event in EVENT_STATUS, event
        if eid != NO_ID:
            eid = self.qualify(eid)
        with _file_lock(self.ledger_path):
            if not self.ledger_path.exists():
                self.ledger_path.write_text(LEDGER_HEADER, encoding="utf-8")
            line = f"- {date or today()} | {eid} | {event} | {' '.join(text.split())}\n"
            with open(self.ledger_path, "a", encoding="utf-8") as f:
                f.write(line)

    def pending_review(self) -> list[Event]:
        """Agent rulings marked for review since the human's latest `reviewed` line."""
        events = self.events()
        last = max(
            (i for i, ev in enumerate(events) if ev.event == "reviewed" and ev.text.startswith("human")),
            default=-1,
        )
        return [ev for ev in events[last + 1 :] if ev.event in REVIEW_EVENTS and REVIEW_TAG in ev.text]

    def next_id(self, cat: str) -> str:
        assert cat in self.categories, f"unknown category {cat}; campaign.md has {self.categories}"
        used = [int(p.stem.split(".")[1]) for p in self.files() if p.stem.startswith(cat + ".")]
        for ev in self.events():
            if ev.id == NO_ID:
                continue
            sid = short_id(ev.id)
            if sid.startswith(cat + ".") and SHORT_ID_RE.fullmatch(sid):
                used.append(int(sid.split(".")[1]))
        sid = f"{cat}.{(max(used) + 1 if used else 1):03d}"
        return f"{self.name}:{sid}"

    def status_of(self) -> dict[str, str]:
        st: dict[str, str] = {}
        for e in self.events():
            s = EVENT_STATUS.get(e.event)
            if s is not None:
                st[e.id] = s
        return st

    def _sibling_experiment_exists(self, camp: str, sid: str) -> bool | None:
        """True/False if sibling campaign `camp` exists locally under the same experiments directory, else None."""
        other = self.root.parent / camp
        if not (other / "campaign.md").exists():
            return None
        return any((other / st / f"{sid}.md").exists() for st in STATUSES)

    # ------------------------------------------------------------------------------------------------------ check

    def check(
        self,
        base: str | None = "HEAD",
        active_jobs: dict[str, list[str]] | None = None,
    ) -> list[str]:
        """Every protocol violation as a message; empty when the campaign is valid (protocol section 10)."""
        errs: list[str] = []
        cats = self.categories
        if not cats:
            errs.append("campaign.md: no '## Categories' section with '- **CODE**: explanation' items")
        if "categories" in self.meta:
            errs.append("campaign.md: categories belong in the '## Categories' section, not the front matter")
        errs += [f"campaign.md: category {c} has no explanation" for c, note in self.category_notes.items() if not note]

        seen: dict[str, Path] = {}
        exps: dict[str, Experiment] = {}
        by_short: dict[str, Experiment] = {}
        for p in self.files():
            rel = p.relative_to(self.root)
            if p.stem in seen:
                errs.append(f"{rel}: duplicate of {seen[p.stem].relative_to(self.root)}")
                continue
            seen[p.stem] = p
            try:
                e = load_experiment(p)
            except Exception as ex:  # noqa: BLE001
                errs.append(f"{rel}: unreadable front matter ({ex})")
                continue
            expected_id = f"{self.name}:{p.stem}"
            exps[expected_id] = e
            by_short[p.stem] = e
            m = e.meta
            for k in META_KEYS:
                if k not in m:
                    errs.append(f"{rel}: front matter lacks {k}")
            if str(m.get("id")) != expected_id:
                errs.append(f"{rel}: id {m.get('id')!r} does not match expected {expected_id!r}")
            if not SHORT_ID_RE.fullmatch(p.stem) or p.stem.split(".")[0] not in cats:
                errs.append(f"{rel}: filename is not <CATEGORY>.<NNN>.md with a category from campaign.md")
            if m.get("priority") not in PRIORITIES:
                errs.append(f"{rel}: priority {m.get('priority')!r} not in {PRIORITIES}")
            raw_thesis = m.get("thesis")
            if not raw_thesis:
                errs.append(f"{rel}: no thesis")
            elif not isinstance(raw_thesis, list):
                errs.append(f"{rel}: thesis {raw_thesis!r} must be a list of labels")
            else:
                for t in raw_thesis:
                    if not isinstance(t, str):
                        errs.append(
                            f"{rel}: thesis entry {t!r} must be a label string (e.g. T1), not {type(t).__name__}"
                        )
                    elif t not in self.theses:
                        errs.append(f"{rel}: thesis {t} not in campaign.md")
            secs = e.sections
            for s in REQUIRED_SECTIONS:
                if s not in secs:
                    errs.append(f"{rel}: missing section '## {s}'")
            order = [s for s in secs if s in SECTIONS]
            if order != [s for s in SECTIONS if s in secs]:
                errs.append(f"{rel}: sections out of order")
            if extra := [s for s in secs if s not in SECTIONS]:
                errs.append(f"{rel}: unexpected sections {extra}")
            if e.status == "completed" and not secs.get("Outcome", "").strip():
                errs.append(f"{rel}: completed without an Outcome")

        bare_re = self.bare_id_re
        local_graph: dict[str, list[str]] = {}
        for eid, e in exps.items():
            rel = e.path.relative_to(self.root)
            local_deps: list[str] = []
            for d in e.meta.get("depends") or []:
                if not isinstance(d, str):
                    errs.append(f"{rel}: depends entry {d!r} must be a string")
                    continue
                dcamp, dsid = split_id(d)
                if dcamp is not None:
                    if dcamp == self.name:
                        target = f"{self.name}:{dsid}"
                        if target not in exps:
                            errs.append(f"{rel}: depends on unknown {d}")
                        else:
                            local_deps.append(target)
                    else:
                        exists = self._sibling_experiment_exists(dcamp, dsid)
                        if exists is None:
                            errs.append(f"{rel}: depends on unknown campaign {dcamp!r} ({d})")
                        elif not exists:
                            errs.append(f"{rel}: depends on unknown cross-campaign {d}")
                else:
                    errs.append(f"{rel}: depends entry {d!r} must be qualified as <campaign>:{d}")
            local_graph[eid] = local_deps

            prose = strip_non_prose(e.body)
            for mcamp, msid in set(ANY_QUALIFIED_ID_RE.findall(prose)):
                if mcamp == self.name:
                    if msid not in by_short:
                        errs.append(f"{rel}: mentions unknown {mcamp}:{msid}")
                else:
                    exists = self._sibling_experiment_exists(mcamp, msid)
                    if exists is False:
                        errs.append(f"{rel}: mentions unknown cross-campaign {mcamp}:{msid}")
            for c, n in set(bare_re.findall(prose)):
                sid = f"{c}.{n}"
                errs.append(f"{rel}: mentions unprefixed {sid} (qualify as <campaign>:{sid})")

        errs += [f"dependency cycle: {' -> '.join(c)}" for c in find_cycles(local_graph)]

        if not self.ledger_path.exists():
            errs.append("ledger.md missing")
            events: list[Event] = []
        else:
            events, lerrs = parse_ledger(self.ledger_path.read_text(encoding="utf-8"))
            errs += lerrs
        status: dict[str, str] = {}
        approved: set[str] = set()
        for ev in events:
            by_agent = ev.text.startswith("agent")
            if ev.event in REVIEW_EVENTS and by_agent and REVIEW_TAG not in ev.text:
                errs.append(f"ledger.md:{ev.line}: agent {ev.event} line must be marked {REVIEW_TAG}")
            if ev.event == "reviewed" and not ev.text.startswith("human"):
                errs.append(f"ledger.md:{ev.line}: only the human marks agent rulings reviewed")
            if ev.event == "reprioritised" and by_agent:
                m = REPRIO_RE.search(ev.text)
                if not m or not set(m.groups()) <= set(AGENT_PRIORITIES):
                    errs.append(f"ledger.md:{ev.line}: agent reprioritisation must stay within {AGENT_PRIORITIES}")
            if ev.id == NO_ID:
                if ev.event not in NO_ID_EVENTS:
                    errs.append(f"ledger.md:{ev.line}: only {NO_ID_EVENTS} lines may have no ID")
                continue
            if ev.id not in exps:
                errs.append(f"ledger.md:{ev.line}: unknown experiment {ev.id}")
            s = EVENT_STATUS.get(ev.event)
            if s is not None:
                status[ev.id] = s
            if ev.event == "approved":
                approved.add(ev.id)
                if ev.text.startswith("agent"):
                    m = re.search(r"\b(P\d)\b", ev.text)
                    if not m or m.group(1) not in AGENT_APPROVABLE:
                        errs.append(f"ledger.md:{ev.line}: agent approval must record a priority in {AGENT_APPROVABLE}")
        for eid, e in exps.items():
            rel = e.path.relative_to(self.root)
            if eid not in status:
                errs.append(f"{rel}: no status event in the ledger")
            elif status[eid] != e.status:
                errs.append(f"{rel}: in {e.status}/ but the ledger says {status[eid]}")
            if e.status in ("active", "completed") and eid not in approved:
                errs.append(f"{rel}: {e.status} without an approved line in the ledger")

        if base:
            errs += self.check_append_only(base, exps)
        for job_eid, jobs in (active_jobs or {}).items():
            sid = short_id(job_eid)
            exp = by_short.get(sid)
            if exp is None or exp.status != "active":
                errs.append(f"queue: jobs {jobs} belong to {job_eid}, which is not active")
        return errs

    def check_append_only(self, base: str, exps: dict[str, Experiment]) -> list[str]:
        repo = repo_root(self.root)
        rel_root = self.root.resolve().relative_to(repo.resolve())

        def old(rel: str) -> str | None:
            r = git(repo, "show", f"{base}:{rel_root / rel}", check=False)
            return r.stdout if r.returncode == 0 else None

        errs = []
        prev = old("ledger.md")
        if prev is not None and not self.ledger_path.read_text(encoding="utf-8").startswith(prev.rstrip("\n")):
            errs.append("ledger.md: existing lines were changed (append-only)")
        for e in exps.values():
            for st in STATUSES:
                t = old(f"{st}/{e.short_id}.md")
                if t is None:
                    continue
                try:
                    before = split_sections(split_front_matter(t)[1]).get(LOG_SECTION, "")
                except ValueError:
                    break
                after = e.sections.get(LOG_SECTION, "")
                if not after.startswith(before.rstrip("\n")):
                    errs.append(f"{e.path.relative_to(self.root)}: Execution Log entries were changed (append-only)")
                break
        return errs

    # ------------------------------------------------------------------------------------------------------ moves

    def move(self, e: Experiment, status: str) -> Experiment:
        dst = self.root / status / e.path.name
        dst.parent.mkdir(exist_ok=True)
        repo = repo_root(self.root)
        tracked = git(repo, "ls-files", "--error-unmatch", str(e.path), check=False).returncode == 0
        if tracked:
            git(repo, "mv", str(e.path), str(dst))
        else:
            os.replace(e.path, dst)
        return load_experiment(dst)

    def new(
        self,
        cat: str,
        title: str,
        objective: str,
        context: str,
        priority: str = "P2",
        thesis: list[str] | None = None,
        depends: list[str] | None = None,
        cost: dict | None = None,
        steering: str = "",
        log: str = "",
        outcome: str = "",
        status: str = "backlog",
        eid: str | None = None,
        created: str | None = None,
        ledger: str | None = "",
    ) -> Experiment:
        eid = self.qualify(eid) if eid else self.next_id(cat)
        norm_deps: list[str] = []
        for d in depends or []:
            dcamp, dsid = split_id(d)
            if dcamp is not None:
                norm_deps.append(f"{dcamp}:{dsid}")
            else:
                norm_deps.append(f"{self.name}:{dsid}")
        meta = {
            "id": eid,
            "title": title,
            "priority": priority,
            "thesis": thesis or [],
            "depends": norm_deps,
            "cost": cost or {"gpu": "0 h", "cpu": "0 h"},
            "created": created or today(),
        }
        p = self.root / status / f"{short_id(eid)}.md"
        assert not p.exists(), f"{p} exists"
        p.parent.mkdir(exist_ok=True)
        _atomic_write(p, render_experiment(meta, objective, context, steering, log, outcome))
        if ledger is not None:
            self.append_ledger(eid, "proposed", ledger or title, created)
        return load_experiment(p)


def find_cycles(graph: dict[str, list[str]]) -> list[list[str]]:
    cycles, state, stack = [], {}, []

    def visit(n: str) -> None:
        state[n] = 1
        stack.append(n)
        for m in graph.get(n, []):
            if state.get(m) == 1:
                cycles.append(stack[stack.index(m) :] + [m])
            elif m not in state:
                visit(m)
        stack.pop()
        state[n] = 2

    for n in graph:
        if n not in state:
            visit(n)
    return cycles


def parse_categories(body: str) -> dict[str, str]:
    """`{code: explanation}` from the `## Categories` section of `campaign.md`, in order."""
    m = CATEGORIES_RE.search(body)
    if not m:
        return {}
    return {c.group(1): c.group(2).strip() for c in CATEGORY_ITEM_RE.finditer(m.group(1))}


def find_campaigns(docs: Path) -> list[Path]:
    """Directories whose `campaign.md` has a `## Categories` section."""
    if not docs.is_dir():
        return []
    return [p.parent for p in sorted(docs.glob("*/campaign.md")) if parse_categories(p.read_text(encoding="utf-8"))]
