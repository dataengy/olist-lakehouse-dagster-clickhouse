[EN](architecture.md) | **RU**

# Архитектура: dagster-clickhouse

Страница показывает, что работает сейчас, а затем цель сетапа настолько, насколько она описана в его README.
Цель — *план*. То, чего README не называет, показано как открытое и решается
[спецификацией 001](../specs/001-dagster-clickhouse-deployment/spec.ru.md).
Контекст системы и остальные сетапы: `docs/architecture/c4/README.md` в родительском проекте
[olist-lakehouse](https://github.com/dataengy/olist-lakehouse). Подписи внутри схем оставлены английскими: это имена компонентов и команд.

## Что работает сейчас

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

- На каждую таблицу контракта — один ассет Dagster. Запуск полностью заменяет таблицу, поэтому его можно повторять.
- Типы колонок берутся из контракта и `config/config.yaml`; необязательные колонки — `Nullable`. Ключ сортировки —
  первичный ключ контракта.
- `dbt build` запускает пакет ядра через dbt-clickhouse. Настройка `join_use_nulls = 1` заставляет левое соединение
  возвращать `NULL` для отсутствующей строки, как и ожидает ядро.
- Ключи ассетов сырых таблиц совпадают с источниками dbt, поэтому Dagster показывает единую цепочку от сырой таблицы до витрины.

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

Сырые таблицы — это таблицы ClickHouse, а не Iceberg. Это расходится с ADR-0003 родителя; спецификация 001 решает,
добавить ли Spark с Iceberg или записать отличие.

## Дальше: загрузка из базы-источника

*План*, [спецификация 002](../specs/002-ingest-batch-cdc/spec.ru.md). Файлы сначала попадают в Postgres, который играет
роль операционной базы; ClickHouse наполняется из него двумя способами.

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

## Цель: путь данных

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

## Цель: C4, уровень 2 — контейнеры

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

## Цель: развёртывание

Сейчас сетап работает на одной машине: ClickHouse в Docker Compose, Dagster процессом. Ниже показаны логические
узлы со всеми планируемыми частями; одна машина остаётся значением по умолчанию, пока не утверждена спецификация 001.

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

## Отличия от локального ядра

| Возможность | Локальное ядро | Этот сетап |
|---|---|---|
| Оркестрация | Airflow с Cosmos или Dagster, альтернативно | только Dagster |
| Брокер | Redpanda или Kafka | Redpanda |
| Семантический слой | MetricFlow и Cube | одна оценка; инструмент не выбран |
| BI | Metabase | не указано |
| Запуск | профили Compose, по одной группе | весь сетап одним развёртыванием |

## Открытые пункты

- Цель развёртывания. По умолчанию: одна машина с Compose, как сейчас.
- Переходят ли сырые таблицы в Iceberg, который пишет Spark, или остаются в ClickHouse; если переходят — каталог
  Iceberg и хранилище (вопрос 7 родителя).
- Каким инструментом оценивается семантическая модель (вопрос 9 родителя).
- BI: README не называет инструмент.

[EN](architecture.md) | **RU**
