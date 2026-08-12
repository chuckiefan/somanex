# sample_datas/ — dev-only drop zone for real health data exports

## Purpose

This directory holds **real personal health data exports** during ingest
development, so the format of each Source type can be analyzed before writing
the parser (`ingest/<name>.py`) and migration.

Subdirectories map 1:1 to the Source types defined in `CONTEXT.md`:

| Directory  | Source type        | Expected file shapes                         |
| ---------- | ------------------ | -------------------------------------------- |
| `fit/`     | Activity           | `.fit` files (Garmin FIT SDK)                |
| `heart/`   | Heart Rate Sample  | HeartWatch CSV / JSON exports                |
| `sleep/`   | Sleep Session      | AutoSleep JSON / CSV exports                 |
| `cpap/`    | CPAP Session       | ResMed AirSense 10 exports (SD card / MyAir) |
| `body/`    | Body Measurement   | Boohee (薄荷健康) screenshot images          |

## Privacy — critical

**Never commit real health data to git.** `AGENTS.md` states this as a hard
rule, and `.gitignore` is configured to ignore everything under
`sample_datas/<subdir>/` except `.gitkeep` files and this README.

Before adding any new file:

1. Double-check `.gitignore` still covers its extension.
2. Run `git status` and confirm the new file does **not** appear as a change
   staged for commit.
3. Never paste raw file contents into commits, PRs, docs, or ADRs. When
   describing a format in writing, quote only the structure (headers, field
   names) — not real timestamps or measurement values.

## What belongs here vs. `tests/fixtures/`

- `sample_datas/` → **real** exports, used for dev-time format analysis.
  Gitignored.
- `tests/fixtures/` → **small, sanitized, synthetic** samples used by the test
  suite. Committed. See `AGENTS.md`.
