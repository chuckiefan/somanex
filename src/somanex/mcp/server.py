"""MCP server entry point.

Started via ``somanex mcp`` (stdio transport). The current directory is the
workspace (ADR-0003). Tools are registered in :mod:`somanex.mcp.tools`,
resources in :mod:`somanex.mcp.resources`.
"""

from __future__ import annotations


def run() -> None:
    """Start the MCP server on stdio.

    TODO: instantiate ``mcp``'s Server, register tools/resources from the
    sibling modules, and serve. Kept as a stub so the CLI wires up cleanly
    before the SDK integration is implemented.
    """
    raise NotImplementedError
