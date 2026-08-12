# 0007 — Source File archive layout

## Status

Accepted

## Context

ADR-0001 requires Source Files (`.fit`, `.json`, `.csv`, images) to be archived
verbatim on disk, with `source_files.path` storing a path relative to the
workspace. The original migration (`0001_init.sql`) left the on-disk layout
unspecified — only the `source_files` registry columns were defined.

Real exports raise concrete layout questions:

- A single HeartWatch batch yields dozens of CSVs; over a few years a user
  accumulates hundreds to thousands of files across all sources. A flat
  `sources/*.csv` directory becomes unmanageable.
- HeartWatch re-exports the same date range into a same-named file with
  different content (e.g. `HeartWatch-细节-20260409-to-20260409.csv` exported
  twice, slightly different data). The archive must hold both without
  overwriting, since Source Files are never mutated (ADR-0001).
- Filenames are non-ASCII (Chinese). They should be preserved verbatim so users
  can recognize their exports on disk.

## Decision

Source Files are archived under:

```
<workspace>/sources/<source_type>/<YYYY>/<original_filename>
```

Where:

- `<source_type>` matches the `source_type` column in `source_files`
  (`fit` / `heart` / `sleep` / `cpap` / `body` / ...).
- `<YYYY>` is the four-digit year of the file's earliest data timestamp (parsed
  at ingest time), not the export date. This groups files by the data they
  describe rather than when the user happened to export them.
- `<original_filename>` is preserved verbatim, including non-ASCII characters.
- On name collision (a file with the same name already exists in that path),
  the new file is stored as `<original_filename>_<sha256[:8]>.<ext>`. The first
  file keeps the clean name; collisions get the hash suffix. Both versions
  remain in the archive — content differs (otherwise SHA256 dedup would have
  short-circuited the ingest), so neither is discarded.

Example:

```
sources/
└── heart/
    └── 2026/
        ├── HeartWatch-细节-20260407-to-20260407.csv
        ├── HeartWatch-细节-20260407-to-20260408.csv
        └── HeartWatch-细节-20260409-to-20260409_3f786850.csv   ← name collision
```

`source_files.path` stores the path relative to the workspace root, e.g.
`sources/heart/2026/HeartWatch-细节-20260407-to-20260407.csv`.

## Considered Options

- **SHA256-hash directory tree** (`sources/sha/ab/abcd1234....csv`, Git-LFS
  style). Maximally dedup-friendly but human-unreadable — users cannot browse
  their own archive. Rejected: the archive must serve human inspection too.
- **Mirror the user's original directory structure**. Closest to user habit but
  impossible to normalize — different sources have wildly different layouts,
  and `source_files.path` becomes non-uniform. Rejected for predictability.
- **`<workspace>/sources/<YYYY-MM-DD>/<source_type>/`** (by date then type).
  Groups cross-source data for the same day, which is attractive for analysis.
  Rejected: the date used for the path would have to come from *parsing* the
  file (which may fail or be ambiguous pre-parse), and a single file often
  spans many days (e.g. HeartWatch multi-month export), forcing an arbitrary
  choice. The `<source_type>/<YYYY>/` layout only needs the earliest timestamp,
  which every source's parser can supply.

## Consequences

- `sources/` is browsable by source type and year, matching how the
  `source_files.source_type` column is queried.
- Year subdirectories cap any single directory's file count at roughly one
  year's exports (~100s of files), well within filesystem-comfortable limits.
- Collisions are resolved deterministically by content hash, so re-ingesting a
  re-exported file produces the same archive path on every run (idempotent at
  the archive level too, not just at the registry level).
- Adding a new source type requires no layout change — it just gets a new
  `<source_type>/` subdirectory.
- The ingest layer must parse enough of each source to extract the earliest
  timestamp before choosing the archive path. This is a minor coupling between
  parsing and archiving, acceptable since both live in `ingest/<name>.py`.
