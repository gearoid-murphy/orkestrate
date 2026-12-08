import subprocess
from pathlib import Path

import pytest

from orkestrate.store import LOG_SECTION, Campaign, find_cycles, load_experiment

CAMPAIGN_MD = """# Test campaign

## Categories

- **ARCH**: architecture and representation.
- **DATA**: datasets and synthetic controls.

## Theses

## T1 Sparse routing matches dense quality at lower compute

## T2 Gains survive controlled ablations
"""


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


@pytest.fixture
def camp(tmp_path: Path) -> Campaign:
    return make_repo_campaign(tmp_path, "demo")


def test_init_scaffolds_valid_campaign(tmp_path: Path) -> None:
    sh(tmp_path, "git", "init", "-q")
    c = Campaign.init(tmp_path / "docs" / "experiments" / "sparse_attn", title="Sparse Attention")
    assert c.name == "sparse_attn"
    assert c.is_draft and c.is_inactive
    assert "ARCH" in c.categories and "T1" in c.theses
    assert c.check(base=None) == []


def test_new_and_check_qualified_ids(camp: Campaign) -> None:
    e = camp.new("DATA", "Synthetic probe", "Does pipeline recover signal?", "Planted signal test.", thesis=["T1"])
    assert e.id == "demo:DATA.001"
    assert e.short_id == "DATA.001"
    assert e.path.name == "DATA.001.md"
    assert e.status == "backlog"
    assert camp.next_id("DATA") == "demo:DATA.002"
    assert camp.check(base=None) == []
    assert camp.events()[-1].event == "proposed"
    assert camp.events()[-1].id == "demo:DATA.001"
    assert camp.get("demo:DATA.001").id == "demo:DATA.001"
    assert camp.get("DATA.001").id == "demo:DATA.001"


def test_categories_from_markdown_section(camp: Campaign) -> None:
    assert camp.category_notes == {
        "ARCH": "architecture and representation.",
        "DATA": "datasets and synthetic controls.",
    }
    md = camp.root / "campaign.md"
    bad_md = "---\ncategories: [ARCH]\n---\n" + CAMPAIGN_MD.replace(
        "- **DATA**: datasets and synthetic controls.", "- **DATA**"
    )
    md.write_text(bad_md, encoding="utf-8")
    errs = "\n".join(Campaign.load(camp.root).check(base=None))
    assert "not the front matter" in errs and "DATA has no explanation" in errs
    md.write_text("# No categories\n\n## T1 x\n", encoding="utf-8")
    assert "no '## Categories' section" in "\n".join(Campaign.load(camp.root).check(base=None))


def test_check_finds_violations_and_cross_refs(tmp_path: Path) -> None:
    other = make_repo_campaign(tmp_path, "upstream")
    up = other.new("DATA", "Up", "o", "c", thesis=["T1"])
    assert up.id == "upstream:DATA.001"

    camp = make_repo_campaign(tmp_path, "demo")
    a = camp.new(
        "ARCH",
        "A",
        "o",
        "builds on upstream:DATA.001",
        thesis=["T9"],
        depends=["demo:ARCH.002", "upstream:DATA.001"],
    )
    b = camp.new(
        "ARCH",
        "B",
        "o",
        "mentions DATA.007 and upstream:DATA.999",
        thesis=["T1"],
        depends=["demo:ARCH.001"],
    )
    errs = "\n".join(camp.check(base=None))
    assert "thesis T9" in errs
    assert "mentions unprefixed DATA.007" in errs
    assert "mentions unknown cross-campaign upstream:DATA.999" in errs
    assert "dependency cycle" in errs
    assert "upstream:DATA.001" not in errs

    camp.move(b, "active")
    errs = "\n".join(camp.check(base=None))
    assert "without an approved line" in errs and "ledger says backlog" in errs
    assert a.id == "demo:ARCH.001"


def test_check_hardens_malformed_thesis_dict(camp: Campaign) -> None:
    e = camp.new("DATA", "Bad thesis", "o", "c", thesis=["T1"])
    text = e.path.read_text(encoding="utf-8").replace("thesis: [T1]", "thesis: [T1: full prose sentence with colon]")
    e.path.write_text(text, encoding="utf-8")
    errs = "\n".join(camp.check(base=None))
    assert "must be a label string" in errs


def test_check_skips_code_blocks_and_human_steering(camp: Campaign) -> None:
    e = camp.new(
        "DATA",
        "Code and steering",
        "Check demo:DATA.001",
        "```bash\npython run.py --id DATA.999\n```\n",
        thesis=["T1"],
        steering="Verbatim quote mentioning DATA.888 stays untouched.",
    )
    assert camp.check(base=None) == []
    assert load_experiment(e.path).id == "demo:DATA.001"


def test_completed_needs_outcome_and_agent_priority(camp: Campaign) -> None:
    e = camp.new("DATA", "X", "o", "c", thesis=["T1"], priority="P9")
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "agent (gpu, P9)")
    assert any("agent approval" in x for x in camp.check(base=None))
    e = camp.move(camp.get(e.id), "completed")
    camp.append_ledger(e.id, "completed", "done")
    assert any("without an Outcome" in x for x in camp.check(base=None))


def test_agent_rulings_marked_for_review(camp: Campaign) -> None:
    e = camp.new("DATA", "X", "o", "c", thesis=["T1"], priority="P3")
    camp.move(e, "active")
    camp.append_ledger(e.id, "approved", "agent (P3)")
    assert camp.check(base=None) == []
    camp.append_ledger(e.id, "reprioritised", "agent [review]: P3 -> P1: leading result")
    camp.append_ledger("-", "decision", "agent [review]: adopt X under the campaign rule")
    assert camp.check(base=None) == []
    assert [ev.event for ev in camp.pending_review()] == ["reprioritised", "decision"]
    camp.append_ledger("-", "reviewed", "human: 2 agent rulings")
    assert camp.pending_review() == []
    camp.append_ledger(e.id, "reprioritised", "agent: P1 -> P2: unmarked")
    camp.append_ledger(e.id, "reprioritised", "agent [review]: P1 -> P0: out of range")
    camp.append_ledger("-", "reviewed", "agent: self-review")
    errs = "\n".join(camp.check(base=None))
    assert "must be marked [review]" in errs and "within" in errs and "only the human" in errs
    assert len(camp.pending_review()) == 1


def test_append_log_and_append_only(camp: Campaign) -> None:
    e = camp.new("DATA", "X", "o", "c", thesis=["T1"])
    e.append_log("first", "body one")
    commit(camp)
    assert camp.check() == []
    e = camp.get(e.id)
    e.append_log("second")
    assert camp.check() == []
    e = camp.get(e.id)
    e.body = e.body.replace("body one", "body edited")
    e.save()
    assert any("append-only" in x for x in camp.check())
    e.body = e.body.replace("body edited", "body one")
    e.save()
    camp.move(camp.get(e.id), "active")
    camp.append_ledger(e.id, "approved", "human")
    assert camp.check() == []
    e = camp.get(e.id)
    e.body += "\n## Outcome\n\nIt worked.\n"
    e.save()
    e.append_log("third")
    log = camp.get(e.id).sections[LOG_SECTION]
    assert "third" in log and "It worked" not in log
    led = camp.ledger_path.read_text(encoding="utf-8")
    camp.ledger_path.write_text(led.replace("proposed", "proposd"), encoding="utf-8")
    assert any("ledger.md" in x for x in camp.check())


def test_cycles() -> None:
    assert find_cycles({"a": ["b"], "b": ["a"]})
    assert not find_cycles({"a": ["b"], "b": []})
