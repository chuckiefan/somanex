"""``somanex`` command-line entry point.

A single executable with subcommands (ADR-0002 / Q7):

    somanex init          # create a workspace in the current directory
    somanex init-db       # apply pending migrations to the Store
    somanex ingest PATH   # archive + parse Source Files into the Store
    somanex ocr PATH      # run OCR on an archived Body Measurement image
    somanex mcp           # start the MCP server (for LLM clients)

The MCP client config points here with ``args: ["mcp"]``.
"""

from __future__ import annotations

import typer

app = typer.Typer(
    name="somanex",
    help="Local-first personal health and exercise data analysis.",
    no_args_is_help=True,
)


@app.command()
def init() -> None:
    """Create a workspace in the current directory (ADR-0003).

    Generates ``somanex.toml``, ``sources/``, and an empty Store, then
    applies migrations.
    """
    raise NotImplementedError


@app.command(name="init-db")
def init_db() -> None:
    """Apply all pending Store migrations (ADR-0004)."""
    raise NotImplementedError


@app.command()
def ingest(
    path: str = typer.Argument(..., help="Source File or directory to ingest."),
) -> None:
    """Archive and parse a Source File into the Store (idempotent via SHA256).

    See ADR-0001. Re-ingesting the same file is a no-op (SHA256 dedup).
    """
    from pathlib import Path
    from zoneinfo import ZoneInfo

    from somanex.ingest.dispatch import dispatch
    from somanex.store.db import apply_migrations, connect

    workspace = Path.cwd()
    conn = connect(workspace)
    apply_migrations(conn)
    # Workspace timezone: read from somanex.toml if present; default UTC.
    # (TODO: parse somanex.toml once `init` is implemented; for now UTC.)
    local_tz = ZoneInfo("UTC")
    n = dispatch(Path(path), conn, workspace, local_tz)
    conn.commit()
    conn.close()
    typer.echo(f"Ingested {n} session(s).")


@app.command()
def ocr(
    path: str = typer.Argument(..., help="Archived Body Measurement image."),
) -> None:
    """Run OCR on an archived Body Measurement image (Q18).

    OCR is a separate step from ingest: ``ingest`` only archives the image;
    this command performs recognition, allows re-runs and human review,
    and writes the verified structured result into the Store.
    """
    raise NotImplementedError


@app.command()
def mcp() -> None:
    """Start the somanex MCP server (stdio transport).

    Intended to be invoked by an MCP client (ZCode, Codex, Claude Desktop).
    The current directory is the workspace (ADR-0003).
    """
    # Import lazily so that `somanex --help` stays fast and the MCP SDK is
    # only required when actually serving.
    from somanex.mcp.server import run

    run()


if __name__ == "__main__":
    app()
