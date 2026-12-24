[EN](architecture.md) | **RU**

# Архитектура: dagster-clickhouse

*План.* Страница показывает цель сетапа настолько, насколько она описана в его README. То,
чего README не называет, показано как открытое и решается [спецификацией 001](../specs/001-dagster-clickhouse-deployment/spec.ru.md).
Контекст системы и остальные сетапы: `docs/architecture/c4/README.md` в родительском проекте
[olist-lakehouse](https://github.com/dataengy/olist-lakehouse). Подписи внутри схем оставлены английскими: это имена компонентов и команд.

## Путь данных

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

## C4, уровень 2 — контейнеры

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

## Развёртывание

В README сказано «самостоятельное развёртывание», но цель не названа: одна машина со средой Compose или кластер. Ниже показаны логические узлы; тип хоста определяет спецификация.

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

- Как этот сетап получает независимое от стека ядро, будучи склонированным отдельно (вопрос 1 родителя).
- Цель развёртывания: одна машина с Compose или кластер.
- Каким инструментом оценивается семантическая модель (вопрос 9 родителя).
- Трансформации и BI: README не называет ни того, ни другого; dbt, как ожидается, придёт вместе с общим ядром.
- Каталог Iceberg и хранилище (вопрос 7 родителя).

[EN](architecture.md) | **RU**
