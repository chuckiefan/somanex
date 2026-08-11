# somanex

[English](README.md) | [简体中文](README.zh-CN.md)

> **Local-first personal health & exercise data analysis, exposed to LLMs via MCP.**

somanex ingests your personal health and fitness data — cycling/running
`.fit` files, sleep (AutoSleep), heart rate (HeartWatch), CPAP (ResMed
AirSense 10), and body measurements — into a local store, then exposes it
to large language models through the [Model Context Protocol](https://modelcontextprotocol.io).
Ask questions in plain language; get answers grounded in your own data.

- **Local-first.** Your data never leaves your machine. No cloud, no
  account, no telemetry.
- **LLM-agnostic.** Works with any MCP client — [ZCode](https://z.ai) today;
  Codex, Claude Desktop, and others planned.
- **Cross-source analysis.** The headline goal: combine sleep, heart rate,
  CPAP, body, and training data into one picture of your health and
  performance.
- **Open source.** Apache 2.0.

## Status

🚧 **Pre-alpha.** The architecture and decisions are recorded (see
[`CONTEXT.md`](CONTEXT.md) and [`docs/adr/`](docs/adr)); data-source ingest
and analysis are under active development.

| Data source | Status |
| --- | --- |
| `.fit` (bike computer / Strava) | planned |
| AutoSleep (sleep) | planned |
| HeartWatch (heart rate) | planned |
| ResMed AirSense 10 (CPAP) | planned |
| 薄荷健康 / Boohee (body, via OCR) | planned |

## Quick start

somanex is a single command, `somanex`, with subcommands. The directory you
run it in **is** the workspace — all data lives there.

```bash
# Install (once uv is available)
uv tool install somanex

# Create a workspace in the current directory
mkdir my-health && cd my-health
somanex init

# Ingest a .fit file
somanex ingest ~/Downloads/ride.fit
```

### Connecting an MCP client

Point your MCP client at the `somanex mcp` command. For ZCode:

```jsonc
{
  "mcpServers": {
    "somanex": {
      "command": "somanex",
      "args": ["mcp"],
      "cwd": "/absolute/path/to/my-health"
    }
  }
}
```

Then ask: *"How did my sleep affect last week's rides?"* or *"Should I
adjust my CPAP pressure?"*

## How it works

```
LLM client  ──MCP──▶  somanex server (Python)
                          │
            ┌─────────────┼─────────────┐
            ▼             ▼             ▼
          analyze       query         ingest
            │             │             │
            └─────────────┴─────────────┘
                          ▼
                    Store (SQLite + on-disk Source Files)
```

Analysis is **deterministic** — rules and statistics coded in Python — and
the LLM's job is to narrate the results, not to reason about raw
measurements. See [ADR-0005](docs/adr/0005-analysis-is-deterministic-llm-narrates.md).

For the full design and the reasoning behind each decision, see
[`CONTEXT.md`](CONTEXT.md) (domain glossary) and [`docs/adr/`](docs/adr).

## Privacy

somanex is local-first by design. Your health data stays on your machine;
nothing is uploaded. The only network traffic is between your MCP client and
the model provider you choose (which receives only what you ask it to
analyze, not your whole database).

## Contributing

Contributions are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md). The
domain language all code and docs use is defined in
[`CONTEXT.md`](CONTEXT.md) — please read it before opening a PR.

## License

Apache License 2.0. See [LICENSE](LICENSE).
