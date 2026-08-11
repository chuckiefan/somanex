# 0005 — Analysis is deterministic; the LLM narrates, it does not decide

## Status

Accepted

## Context

somanex produces health-related analysis — most concretely CPAP (ResMed
AirSense 10) tuning recommendations, and later training-load insights.
These touch medical / physiological territory where unreliable advice has
real cost: a user might adjust their CPAP pressure based on what the
system says.

The system has two reasoning layers: deterministic Python code in
`analyze/`, and an arbitrary LLM reached through the MCP Server. We had to
decide where the actual *reasoning* about health data happens.

## Decision

**All health reasoning is deterministic and lives in `analyze/`.** The LLM's
role is to *narrate* deterministic results in natural language, not to
perform medical judgment on raw data.

Concretely:

- `analyze/` modules compute indicators and recommendations from rules +
  statistics on the user's own history. Inputs include the relevant Source
  domains — for CPAP tuning this is CPAP Session data *plus* Sleep and
  Heart Rate data as corroborating signals (e.g. sleep fragmentation and
  morning resting heart rate reflect CPAP efficacy).
- Rule sources are documented medical-common-sense heuristics (AHI
  thresholds, leak volume, usage duration, pressure trends). Statistical
  layers compare against the user's own baseline (e.g. "AHI is 2× your
  30-day median").
- The MCP analyze *tools* return structured results + a fixed disclaimer:
  **"This is not medical advice. Consult a clinician before changing
  therapy settings."** The LLM is instructed to preserve this disclaimer.
- The LLM is never handed raw measurements with an open-ended "what should
  I do?" Tools return already-reasoned conclusions; the LLM formats and
  explains them.

## Considered Options

- **LLM-driven analysis** — hand raw data to the LLM and let it reason with
  its general medical knowledge. Most flexible, but unbounded: it can
  hallucinate pressure recommendations, and the user cannot tell which
  conclusions are rule-backed vs invented. Unacceptable for health advice.

## Consequences

- Analysis behavior is reproducible and auditable — same data in, same
  recommendation out, reviewable in code.
- Adding a new analysis means writing deterministic rules in `analyze/`,
  not editing a prompt. This is a feature, not a limitation: it keeps the
  medical logic where contributors can review it.
- The disclaimer is non-negotiable and must survive in every analyze-tool
  response, regardless of LLM.
- This principle generalizes beyond CPAP: any future health/physiology
  analysis (training load, recovery, etc.) follows the same rule —
  deterministic core, LLM narration.
