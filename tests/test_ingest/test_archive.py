"""Tests for shared source-file archiving helpers (ADR-0007, ADR-0001)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from somanex.ingest._archive import archive_source_file, register_source_file, sha256_of
from somanex.store.db import apply_migrations, connect


def test_sha256_of_matches_known_value(tmp_path: Path) -> None:
    p = tmp_path / "f.csv"
    p.write_bytes(b"hello")
    # Known SHA256 of "hello".
    assert sha256_of(p) == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"


def test_archive_uses_year_subfolder(tmp_path: Path) -> None:
    src = tmp_path / "HeartWatch-x.csv"
    src.write_bytes(b"hello")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    archived = archive_source_file(
        src, workspace, "heart", datetime(2026, 8, 11, 22, 0, tzinfo=UTC)
    )
    assert archived == Path("sources/heart/2026/HeartWatch-x.csv")
    assert (workspace / archived).read_bytes() == b"hello"


def test_archive_preserves_non_ascii_filename(tmp_path: Path) -> None:
    # AutoSleep filenames are Chinese; ADR-0007 requires verbatim preservation.
    src = tmp_path / "AutoSleep-导出-20260811.csv"
    src.write_bytes(b"x")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    archived = archive_source_file(src, workspace, "sleep", datetime(2026, 8, 11, tzinfo=UTC))
    assert archived.name == "AutoSleep-导出-20260811.csv"
    assert (workspace / archived).exists()


def test_archive_handles_name_collision_with_sha_suffix(tmp_path: Path) -> None:
    workspace = tmp_path / "ws"
    (workspace / "sources" / "heart" / "2026").mkdir(parents=True)
    (workspace / "sources" / "heart" / "2026" / "x.csv").write_bytes(b"old")

    src = tmp_path / "x.csv"
    src.write_bytes(b"different content")  # different SHA256
    archived = archive_source_file(src, workspace, "heart", datetime(2026, 8, 11, tzinfo=UTC))
    assert archived.name.startswith("x_")
    assert archived.name.endswith(".csv")
    assert archived.parent == Path("sources/heart/2026")
    # Both the original and the colliding file survive on disk.
    assert (workspace / "sources" / "heart" / "2026" / "x.csv").read_bytes() == b"old"
    assert (workspace / archived).read_bytes() == b"different content"


def test_archive_same_content_is_idempotent_path(tmp_path: Path) -> None:
    src = tmp_path / "x.csv"
    src.write_bytes(b"same")
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    a1 = archive_source_file(src, workspace, "heart", datetime(2026, 1, 1, tzinfo=UTC))
    a2 = archive_source_file(src, workspace, "heart", datetime(2026, 1, 1, tzinfo=UTC))
    assert a1 == a2 == Path("sources/heart/2026/x.csv")


def test_register_source_file_inserts_and_returns_id(tmp_path: Path) -> None:
    conn = connect(tmp_path)
    apply_migrations(conn)
    sf_id, was_new = register_source_file(
        conn, "heart", Path("sources/heart/2026/x.csv"), "deadbeef"
    )
    conn.commit()
    assert was_new is True
    assert sf_id == 1
    sf_id2, was_new2 = register_source_file(conn, "heart", Path("other.csv"), "deadbeef")
    assert sf_id2 == 1
    assert was_new2 is False
