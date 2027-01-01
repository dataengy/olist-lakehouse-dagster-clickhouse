**EN** | [RU](README.ru.md)

# Olist Lakehouse: dagster-clickhouse

Standalone Dagster deployment with Redpanda Kafka API, Spark/Iceberg, ClickHouse, and semantic model evaluation.

This is a standalone setup repository: it runs when cloned alone, with its own `make run`
entry point and a generated `scripts/run/index.html`. It is also attached to the parent project
[olist-lakehouse](https://github.com/dataengy/olist-lakehouse) as the git submodule `setups/dagster-clickhouse`.

**Status:** the batch path runs on one machine: the CSV files are loaded into ClickHouse, and dbt builds the
models of the [shared core](https://github.com/dataengy/olist-lakehouse-core) under Dagster. Redpanda, Spark with
Iceberg, the semantic model evaluation and BI are *planned*.

## Quick start

You need Docker with Compose, `make`, [`just`](https://just.systems), [`uv`](https://docs.astral.sh/uv/) and the
nine CSV files of the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) in a folder outside the repository.

```bash
git clone --recurse-submodules https://github.com/dataengy/olist-lakehouse-dagster-clickhouse.git
cd olist-lakehouse-dagster-clickhouse
make init     # creates .env, gets the core and the dependencies
# fill OLIST_DATA_DIR and CLICKHOUSE_PASSWORD in .env
make doctor   # says what is missing
make run      # ClickHouse, the page with links, the Dagster UI
```

`make materialize` runs the whole pipeline without the UI, `make stop` stops ClickHouse and keeps its data.
Details, checks and removal: [deployment runbook](docs/runbooks/deploy.md).

## Stack

| Capability | Target | Today |
|---|---|---|
| Orchestration | Dagster | Dagster 1.13, started by `dg dev` |
| Broker | Redpanda (Kafka API) | — |
| Raw tables | Iceberg, written by Spark | ClickHouse tables, loaded from the CSV files |
| Transformation | dbt package of the shared core | the same, through dbt-clickhouse |
| Serving | ClickHouse | ClickHouse 25.8 |
| Semantic layer | semantic model evaluation; the tool is open | — |
| BI | open: the first paragraph is silent | — |
| Deployment target | one machine with Docker Compose: the default until the owner approves spec 001 | the same |

## Documents

| File | What it is |
|---|---|
| [docs/architecture.md](docs/architecture.md) | What runs today and the target: data path, C4 containers, deployment view |
| [docs/runbooks/deploy.md](docs/runbooks/deploy.md) | Start, check, stop and remove; common problems |
| [specs/001-dagster-clickhouse-deployment/spec.md](specs/001-dagster-clickhouse-deployment/spec.md) | Draft specification of this setup |
| [specs/002-ingest-batch-cdc/spec.md](specs/002-ingest-batch-cdc/spec.md) | Draft specification of the ingest: Postgres as the source, batch load and change data capture |

## Code

| Path | What it is |
|---|---|
| `core/` | The shared core as a git submodule: contract, CSV check, dbt package |
| `olist_dagster/definitions.py` | One Dagster asset per raw table, and the dbt models as assets |
| `config/config.yaml` | Map from the logical types of the contract to ClickHouse types |
| `dbt/` | dbt project of the setup: ClickHouse profile, sort keys, the core as a package |
| `docker-compose.yml` | ClickHouse, open only on `127.0.0.1` |
| `tests/` | Table definitions from the contract; links between the raw assets and the models |

## How work proceeds

Spec-Driven Development by the rules of the parent project: `specs/README.md`,
`specs/constitution.md` and `.ai/AGENTS.md` in [olist-lakehouse](https://github.com/dataengy/olist-lakehouse). The owner approves a
specification before any code or infrastructure is written. The first code of this repository came
before its specification; new work starts from one. Documents are written in English with a Russian
twin `<name>.ru.md`.

## Repositories and links

```mermaid
flowchart LR
    parent["olist-lakehouse"] -->|"submodule setups/dagster-clickhouse"| dc["olist-lakehouse-dagster-clickhouse"]
    dc -->|"submodule core"| core["olist-lakehouse-core"]
    parent -->|"submodule core"| core
```

| Repository | Owner | Link type | Connected as | Local sibling clone |
|---|---|---|---|---|
| [olist-lakehouse](https://github.com/dataengy/olist-lakehouse) | dataengy | parent of this submodule | `setups/dagster-clickhouse` in the parent | `../olist-lakehouse` |
| [olist-lakehouse-core](https://github.com/dataengy/olist-lakehouse-core) | dataengy | submodule | `core/` | `../olist-lakehouse-core` |

This setup needs only the core, not the parent. Why: ADR-0009 in the parent's `docs/adr/`.

**EN** | [RU](README.ru.md)
