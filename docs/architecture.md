**EN** | [RU](architecture.ru.md)

# Architecture: dagster-clickhouse

This page shows what runs today and then the target, as far as the README states it. The target is *planned*.
What the README does not name is shown as open and is decided by [spec 001](../specs/001-dagster-clickhouse-deployment/spec.md).
The system context and the other setups: `docs/architecture/c4/README.md` in the parent project
[olist-lakehouse](https://github.com/dataengy/olist-lakehouse).

## What runs today

```mermaid
flowchart LR
    src[/"Olist CSV files<br/>OLIST_DATA_DIR"/] --> chk{"header matches<br/>the contract?"}
    chk -->|no| stop["the load stops<br/>with an error"]
    chk -->|yes| raw[("ClickHouse, raw<br/>nine tables")]
    raw --> core["core_* views"]
    core --> marts[("fct_* and dim_* tables")]
    dg["Dagster assets"] -.-> raw
    dg -.->|"dbt build"| core
    dg -.->|"dbt build"| marts
```

- One Dagster asset per table of the contract. A run replaces the table completely, so it can be repeated.
- The column types come from the contract and `config/config.yaml`; optional columns are `Nullable`. The sort key
  is the primary key of the contract.
- `dbt build` runs the package of the core through dbt-clickhouse. The setting `join_use_nulls = 1` makes a left join
  return `NULL` for a missing row, as the core expects.
- The asset keys of the raw tables equal the dbt sources, so Dagster shows one lineage from raw table to mart.

```mermaid
C4Container
    title dagster-clickhouse — containers that exist
    Person(eng, "Engineer")
    System_Ext(src, "Olist CSV files", "Folder named by OLIST_DATA_DIR")
    System_Boundary(s, "One machine") {
        Container(dg, "Dagster", "Python process, dg dev", "Raw assets, dbt assets, UI")
        Container(core, "Shared core", "submodule core/", "Contract, CSV check, dbt package")
        ContainerDb(ch, "ClickHouse", "container, Docker Compose", "Raw database and model database")
    }
    Rel(eng, dg, "Operates", "browser")
    Rel(dg, core, "Reads the contract, runs the models")
    Rel(dg, src, "Reads files")
    Rel(dg, ch, "Loads raw tables, builds models", "HTTP")
```

The raw tables are ClickHouse tables, not Iceberg. This differs from the parent's ADR-0003; spec 001 decides
whether Spark with Iceberg is added or the difference is recorded.

## Next: ingest from a source database

*Planned*, [spec 002](../specs/002-ingest-batch-cdc/spec.md). The files first go into Postgres, which plays the
operational database; ClickHouse is filled from it in two ways.

```mermaid
flowchart LR
    kg[/"Kaggle<br/>Olist dataset"/] --> csv[/"CSV files<br/>OLIST_DATA_DIR"/]
    csv -->|"insert or update by key"| pg[("Postgres<br/>source database")]
    pg -->|batch| raw[("ClickHouse<br/>raw tables")]
    pg -->|"change log"| cdc["Change data capture<br/>transport open"]
    cdc --> cur[("ClickHouse<br/>current state from changes")]
    raw --> models["dbt models<br/>of the shared core"]
    raw -.-|"counts must agree"| cur
```

## Target: data path

```mermaid
flowchart LR
    src[/"Olist dataset"/] --> rp[["Redpanda<br/>Kafka API"]]
    src --> sp["Spark"]
    rp --> sp
    sp --> ice[("Iceberg tables")]
    ice --> ch[("ClickHouse")]
    ch --> sem["Semantic model<br/>evaluation"]
    dg["Dagster"] -.-> sp
    dg -.-> ch
```

## Target: C4 level 2 — containers

```mermaid
C4Container
    title dagster-clickhouse — containers (planned)
    Person(eng, "Engineer")
    System_Ext(src, "Olist dataset")
    System_Boundary(s, "dagster-clickhouse setup") {
        Container(dg, "Orchestrator", "Dagster", "Schedules and observes loads and builds")
        ContainerQueue(rp, "Broker", "Redpanda, Kafka API", "Topics with order events")
        Container(sp, "Processing", "Spark", "Loads files and topics into tables")
        ContainerDb(ice, "Lakehouse tables", "Iceberg", "Catalog and storage open")
        ContainerDb(ch, "Serving store", "ClickHouse", "Marts")
        Container(sem, "Semantic model evaluation", "tool open", "Metrics over the marts")
    }
    Rel(eng, dg, "Operates")
    Rel(dg, sp, "Triggers loads")
    Rel(sp, src, "Reads source files")
    Rel(sp, rp, "Consumes events")
    Rel(sp, ice, "Writes tables")
    Rel(dg, ch, "Triggers mart builds")
    Rel(ch, ice, "Marts are built from")
    Rel(sem, ch, "Queries marts")
```

## Target: deployment

Today the setup runs on one machine: ClickHouse in Docker Compose, Dagster as a process. The view below shows the
logical nodes with every planned part; one machine stays the default until spec 001 is approved.

```mermaid
C4Deployment
    title dagster-clickhouse — deployment (planned, target open)
    Deployment_Node(host, "Deployment host", "type open: one machine with a Compose runtime, or a cluster") {
        Deployment_Node(orc, "Orchestration", "Dagster") {
            Container(web, "Dagster webserver", "Dagster", "UI and API")
            Container(dmn, "Dagster daemon", "Dagster", "Schedules and sensors")
            Container(code, "Code location", "Python", "Assets and jobs of the setup")
        }
        Deployment_Node(data, "Data services", "containers") {
            Container(rp, "Redpanda", "Kafka API", "Broker")
            Container(sp, "Spark", "Spark", "Processing")
            ContainerDb(ch, "ClickHouse", "ClickHouse", "Serving store")
        }
        Deployment_Node(st, "Storage", "type open") {
            ContainerDb(ice, "Iceberg tables", "Iceberg", "Catalog and files")
        }
    }
    Rel(dmn, code, "Launches runs")
    Rel(code, sp, "Submits jobs")
    Rel(sp, rp, "Consumes")
    Rel(sp, ice, "Writes")
    Rel(code, ch, "Builds marts")
```

## Differences from the local core

| Capability | Local core | This setup |
|---|---|---|
| Orchestration | Airflow with Cosmos or Dagster, as alternatives | Dagster only |
| Broker | Redpanda or Kafka | Redpanda |
| Semantic layer | MetricFlow and Cube | one evaluation; the tool is open |
| BI | Metabase | not stated |
| Start | Compose profiles, one group at a time | the whole setup as one deployment |

## Open points

- The deployment target. Default: one machine with Compose, as today.
- Whether the raw tables move to Iceberg written by Spark, or stay in ClickHouse; if they move, the Iceberg catalog
  and storage (parent question 7).
- Which tool evaluates the semantic model (parent question 9).
- BI: the README names no tool.

**EN** | [RU](architecture.ru.md)
