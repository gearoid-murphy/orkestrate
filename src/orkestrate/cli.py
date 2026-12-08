"""Unified `orkestrate` CLI dispatching `orkestrate campaign ...` and `orkestrate queue ...`."""

from __future__ import annotations

import sys

from orkestrate import campaign_cli, queue_cli

USAGE = """usage: orkestrate <command> [args...]

Commands:
  campaign   Manage research campaigns, experiment files, ledgers, validation, and job submissions
  queue      Drive and inspect the host-wide multi-repo, multi-GPU job queue (Orchestrator control plane)

Quick briefings:
  orkestrate campaign --skill [--campaign <name>]
  orkestrate queue --skill
"""


def main(argv: list[str] | None = None) -> None:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in ("-h", "--help"):
        print(USAGE.rstrip())
        return
    sub, rest = args[0], args[1:]
    if sub == "campaign":
        campaign_cli.main(rest, prog="orkestrate campaign")
    elif sub == "queue":
        queue_cli.main(rest, prog="orkestrate queue")
    else:
        print(f"orkestrate: unknown command {sub!r}\n\n{USAGE.rstrip()}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
