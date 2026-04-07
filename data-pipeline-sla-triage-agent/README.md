# Data Pipeline SLA Triage Agent

A Streaming Agents PoC demonstrating the pattern:
**Flink owns facts, time, state, and safety. LLM owns interpretation, prioritization, and recommendation.**

## Architecture

```
Simulator ─► [pipeline_events] ─► Flink Context Builder ─► [pipeline_context]
                                                                  │
                                                         LLM Agent (LLM4S)
                                                                  │
                                                       [agent_decisions_raw]
                                                                  │
                                                       Flink Policy Gate
                                                            │          │
                                                    [final_actions]  [operator_alerts]
                                                            │          │
                                                        Console Viewer
```

**Stack:** Flink 2.2.0, flink-scala-api 2.2.1, LLM4S (from source), Redpanda, Ollama + Mistral, Scala 3.7.1, Python 3.12

## Prerequisites

- Docker & Docker Compose
- JDK 21
- sbt 1.10+
- LLM4S published locally (`cd llm4s-source && sbt "core/publishLocal"`)

## Quick Start

```bash
# 1. Build everything
make build

# 2. Start infrastructure + deploy
make demo

# 3. In separate terminals:
make simulate   # start producing events
make view       # open live dashboard
```

## Components

| Component | Location | Description |
|-----------|----------|-------------|
| Flink Context Builder | `flink-jobs/` | Consumes events, maintains per-pipeline state, emits enriched context |
| Flink Policy Gate | `flink-jobs/` | Enforces cooldowns, dedupe, priority caps, escalation guards |
| LLM Agent | `agent-llm4s/` | Consumes context, calls Ollama/Mistral via LLM4S, produces triage decisions |
| Simulator | `simulator/` | Generates synthetic pipeline events (6 scenarios: A-F) |
| Console Viewer | `ui/` | Live Rich terminal dashboard |

## Scenarios

| Scenario | Description | Expected Behavior |
|----------|-------------|-------------------|
| A | Normal healthy run | Mostly NO_ACTION |
| B | SLA breach risk | Warning or escalation |
| C | Retry loop | Warning + restart suggestion |
| D | Upstream delay | Upstream-oriented recommendation |
| E | Post-deploy regression | Warning + rollback suggestion |
| F | Noisy fluctuations | No alert spam |

## Switching LLM Provider

The agent reads `LLM_MODEL` environment variable (LLM4S convention):

```bash
# Ollama (default)
LLM_MODEL=ollama/mistral

# OpenAI
LLM_MODEL=openai/gpt-4o
OPENAI_API_KEY=sk-...

# Anthropic
LLM_MODEL=anthropic/claude-sonnet-4-5-latest
ANTHROPIC_API_KEY=sk-ant-...
```

Set these in `docker-compose.yml` under the `agent` service environment.

## Useful Commands

```bash
make up              # start infrastructure
make down            # stop everything
make down-clean      # stop + remove volumes
make build-flink     # rebuild Flink JAR only
make build-agent     # rebuild agent JAR only
make submit-jobs     # submit Flink jobs to cluster
make pull-model      # pull Mistral model into Ollama
```

## Ports

| Service | Port | URL |
|---------|------|-----|
| Redpanda (Kafka API) | 19092 | `localhost:19092` |
| Redpanda Console | 8080 | http://localhost:8080 |
| Flink Dashboard | 8081 | http://localhost:8081 |
| Ollama | 11434 | http://localhost:11434 |
