# Contributing to somanex

Thanks for your interest in contributing! somanex is a local-first health &
exercise data analysis tool, and good contributions make it more useful for
everyone.

## Read the domain language first

All code, docs, issues, and PRs use a shared vocabulary defined in
[`CONTEXT.md`](CONTEXT.md). Please read it before contributing — it's short,
and it keeps everyone mean the same thing by the same word. Architectural
decisions and their rationale live in [`docs/adr/`](docs/adr).

## Getting set up

```bash
git clone https://github.com/chuckiefan/somanex.git
cd somanex
uv sync --extra dev          # install runtime + dev dependencies
uv run pytest                # tests should pass
uv run ruff check .          # lint
uv run mypy                  # type check
```

somanex targets Python 3.11+.

## Before opening a PR

- [ ] `uv run ruff check .` and `uv run ruff format --check .` pass.
- [ ] `uv run mypy` passes.
- [ ] `uv run pytest` passes, and you've added tests for new behavior.
- [ ] If you introduced a new domain term or changed an existing one, update
      [`CONTEXT.md`](CONTEXT.md).
- [ ] If you made a hard-to-reverse architectural decision, open an ADR under
      `docs/adr/` (see the [ADR format](docs/adr) for guidance — most changes
      do *not* need one).

## Health data and privacy

**Never commit real health data.** Workspaces (the `somanex.db` file,
`sources/`, `logs/`, `somanex.toml`) are gitignored. Test fixtures must be
small, sanitized, synthetic samples under `tests/fixtures/`.

## Reporting issues

Bug reports and feature requests are welcome via [GitHub Issues](https://github.com/chuckiefan/somanex/issues).
For data-source parser bugs, please include a *sanitized* sample that
reproduces the issue.

## License

By contributing, you agree that your contributions are licensed under the
Apache License 2.0.
