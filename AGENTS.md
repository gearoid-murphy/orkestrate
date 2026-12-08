# Agent Guidelines (`orkestrate`)

Guidelines for AI agents contributing to the `orkestrate` repository itself.

## Overview

`orkestrate` is a lightweight, agent-agnostic Python package providing:
- Campaign management (`src/orkestrate/store.py`, `src/orkestrate/campaign_cli.py`)
- Host-wide multi-repo, multi-GPU resource-aware job scheduling (`src/orkestrate/queue.py`, `src/orkestrate/queue_cli.py`)
- Unified CLI entry point (`src/orkestrate/cli.py`)
- Bundled canonical philosophy and protocol documentation (`docs/`)

## Coding & Style Standards

- Target **Python 3.10+**.
- Use PEP 604 union syntax (`X | None`, `A | B`); never import `Optional` or `Union` from `typing`.
- Keep runtime dependencies minimal (`pyyaml`, `psutil`, and `tomli` on Python < 3.11).
- Keep all code, documentation, and error messages strictly **agent-agnostic** and **domain-agnostic** (no references to specific LLM vendors or downstream private repositories).
- Never use `SIGKILL` (`kill -9`) on managed experiment jobs; always terminate via `SIGTERM`.

## Testing & Verification

Run tests and linting via `uv`:

```bash
uv run pytest -v
uv run ruff check src tests
```

## Git Policy

- Do not commit or push changes unless explicitly instructed by the human.
