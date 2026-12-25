**EN** | [RU](architecture.ru.md)

# Architecture: dagster-clickhouse

*Planned.* This page shows the target of the setup as far as its README states it. What the
README does not name is shown as open and is decided by [spec 001](../specs/001-dagster-clickhouse-deployment/spec.md).
The system context and the other setups: `docs/architecture/c4/README.md` in the parent project
[olist-lakehouse](https://github.com/dataengy/olist-lakehouse).

## Data path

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

## C4 level 2 — containers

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

## Deployment

The README says "standalone deployment" and does not name the target: one machine with a Compose runtime, or a cluster. The view below shows the logical nodes; the host type is decided by the spec.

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

- How this setup receives the stack-independent core when cloned alone (parent question 1).
- The deployment target: one machine with Compose, or a cluster.
- Which tool evaluates the semantic model (parent question 9).
- Transformations and BI: the README names neither; dbt is expected to come with the shared core.
- Iceberg catalog and storage (parent question 7).

**EN** | [RU](architecture.ru.md)
