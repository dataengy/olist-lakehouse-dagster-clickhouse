**EN** | [RU](README.ru.md)

# Olist Lakehouse: dagster-clickhouse

Standalone Dagster deployment with Redpanda Kafka API, Spark/Iceberg, ClickHouse, and semantic model evaluation.

This is a standalone setup repository: it must run when cloned alone, with its own `make run`
entry point and a generated `scripts/run/index.html`. It is also attached to the parent project
[olist-lakehouse](https://github.com/dataengy/olist-lakehouse) as the git submodule `setups/dagster-clickhouse`.

**Status:** foundation. The repository holds a draft specification, an architecture page and a
deployment runbook stub; nothing is deployable yet. Everything marked *planned* describes the target.

## Stack

From the first paragraph above; "open" where it is silent and a specification has to decide.

| Capability | Technology |
|---|---|
| Orchestration | Dagster |
| Broker | Redpanda (Kafka API) |
| Processing and tables | Spark with Iceberg |
| Serving | ClickHouse |
| Semantic layer | semantic model evaluation; the tool is open |
| Transformation | open: the README is silent |
| BI | open: the README is silent |
| Deployment target | open: the README says only "standalone" |

## Documents

| File | What it is |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Data path, C4 containers and deployment view |
| [docs/runbooks/deploy.md](docs/runbooks/deploy.md) | Deployment procedure: a stub, not verified |
| [specs/001-dagster-clickhouse-deployment/spec.md](specs/001-dagster-clickhouse-deployment/spec.md) | Draft specification of this setup |

## How work proceeds

Spec-Driven Development by the rules of the parent project: `specs/README.md`,
`specs/constitution.md` and `.ai/AGENTS.md` in [olist-lakehouse](https://github.com/dataengy/olist-lakehouse). The owner approves a
specification before any code or infrastructure is written. Documents are written in English
with a Russian twin `<name>.ru.md`.

## Relation to the parent

| Repository | Owner | Link type | Connected as | Local sibling clone |
|---|---|---|---|---|
| [olist-lakehouse](https://github.com/dataengy/olist-lakehouse) | dataengy | parent of this submodule | `setups/dagster-clickhouse` in the parent | `../olist-lakehouse` |

How this setup receives the stack-independent core of the project is open: question 1 in the
parent's `docs/OPEN-QUESTIONS.md`.

**EN** | [RU](README.ru.md)
