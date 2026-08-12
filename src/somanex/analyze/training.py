"""Analysis: integrated training-load / exercise performance.

Combines Activity data with Heart Rate and Sleep signals to assess load,
recovery, and trends. Deterministic rules + statistics only (ADR-0005);
the LLM narrates the returned structure.
"""

from __future__ import annotations

from somanex.analyze import DISCLAIMER  # noqa: F401  (re-exported for back-compat)


def analyze_training_load(*, period_days: int = 28) -> dict[str, object]:
    """Compute integrated training load over the given window.

    TODO: implement. Inputs: Activities (volume, intensity), Heart Rate
    (resting / HRV as recovery proxy), Sleep (recovery proxy). Returns a
    structured dict + :data:`DISCLAIMER` for the MCP layer to surface.
    """
    raise NotImplementedError
