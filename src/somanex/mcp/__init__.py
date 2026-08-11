"""MCP layer: the protocol boundary between somanex and LLM clients (ADR-0002).

This is the *thick* server's outward face. It wraps the query and analyze
layers as MCP tools, exposes a workspace overview resource (Q14), and
optionally an ingest tool. No business logic lives here — handlers are
thin delegations.
"""
