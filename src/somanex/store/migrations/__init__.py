"""SQL migration files (ADR-0004).

This package exists only so ``importlib.resources`` can locate the bundled
``.sql`` files. Do not import migration contents directly — the runner in
:mod:`somanex.store.db` discovers them by filename.
"""
