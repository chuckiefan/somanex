"""Query layer: read access to the Store, one module per Source domain.

These are thin, composable helpers over the Store. The MCP layer's *query
tools* (Q13) wrap these — fine-grained, returning raw or lightly-processed
data. Interpreted insight lives in :mod:`somanex.analyze`, not here.
"""
