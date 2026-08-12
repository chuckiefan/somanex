"""End-to-end integration test for FIT ingest via a hand-crafted FIT binary.

This is the ONE test that drives ``fitdecode.FitReader`` against a file on
disk. All parsing logic is otherwise covered by the in-memory-frame unit tests
in ``test_fit.py``; this test exists only to catch regressions in the
``fitdecode`` integration (e.g. a version bump that changes frame iteration).
If the hand-crafted FIT writer breaks on a platform, mark this test ``xfail``
— the unit tests remain authoritative for logic coverage (ADR-0009).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from somanex.ingest.fit import ingest_file
from somanex.store.db import apply_migrations, connect
from tests.test_ingest.conftest import write_minimal_fit_file


@pytest.mark.integration
def test_ingest_real_fit_file_writes_activity_and_streams(tmp_path: Path) -> None:
    """ingest_file on a real (synthetic) FIT file writes the full Store graph.

    Exercises ``_read_fit_messages`` → ``_parse_records`` → ``build_streams`` →
    ``_assemble_activity`` → ``_write_activity`` end-to-end through a file on
    disk, then asserts the activities / streams / stream_summaries / source_files
    rows all landed. A return value of 0 means fitdecode rejected the
    hand-crafted bytes — that is a real regression to surface, not a skip.
    """
    workspace = tmp_path / "ws"
    (workspace / "sources").mkdir(parents=True)
    conn = connect(workspace)
    apply_migrations(conn)

    fit = tmp_path / "ride.fit"
    write_minimal_fit_file(
        fit,
        records=[
            {
                "heart_rate": 140,
                "position_lat": 39.90,
                "position_long": 116.40,
                "enhanced_speed": 5.0,
            },
            {
                "heart_rate": 145,
                "position_lat": 39.901,
                "position_long": 116.401,
                "enhanced_speed": 5.5,
            },
            {
                "heart_rate": 150,
                "position_lat": 39.902,
                "position_long": 116.402,
                "enhanced_speed": 6.0,
            },
        ],
    )

    aid = ingest_file(fit, conn, workspace)
    conn.commit()

    if aid == 0:
        pytest.fail("ingest_file returned 0 — the hand-crafted FIT was not parsed")

    # activities row: started_at falls back to the first record's timestamp
    # (no session message in this minimal file).
    arow = conn.execute("SELECT * FROM activities WHERE id = ?", (aid,)).fetchone()
    assert arow is not None
    assert arow["started_at"] == "2026-08-12T10:00:00.000Z"

    # At least heart_rate + gps streams should be present.
    fields = {
        r["field"]
        for r in conn.execute("SELECT field FROM streams WHERE activity_id = ?", (aid,)).fetchall()
    }
    assert "heart_rate" in fields
    assert "gps" in fields

    # Every stream has exactly one summary row.
    n_streams = conn.execute(
        "SELECT COUNT(*) AS n FROM streams WHERE activity_id = ?", (aid,)
    ).fetchone()["n"]
    n_sums = conn.execute(
        "SELECT COUNT(*) AS n FROM stream_summaries sm "
        "JOIN streams s ON sm.stream_id = s.id WHERE s.activity_id = ?",
        (aid,),
    ).fetchone()["n"]
    assert n_streams == n_sums

    # source_files registered.
    assert (
        conn.execute("SELECT COUNT(*) AS n FROM source_files WHERE source_type = 'fit'").fetchone()[
            "n"
        ]
        == 1
    )
