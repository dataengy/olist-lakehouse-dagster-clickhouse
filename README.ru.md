[EN](README.md) | **RU**

# Olist Lakehouse: dagster-clickhouse

Самостоятельное развёртывание Dagster с Redpanda (Kafka API), Spark/Iceberg, ClickHouse и оценкой семантической модели.

Это самостоятельный репозиторий сетапа: он запускается, будучи склонированным отдельно,
со своей точкой входа `make run` и сгенерированным `scripts/run/index.html`. Он же подключён к
родительскому проекту [olist-lakehouse](https://github.com/dataengy/olist-lakehouse) как git-сабмодуль `setups/dagster-clickhouse`.

**Статус:** на одной машине работает пакетный путь: файлы CSV загружаются в ClickHouse, а dbt под управлением
Dagster строит модели [общего ядра](https://github.com/dataengy/olist-lakehouse-core). Redpanda, Spark с Iceberg,
оценка семантической модели и BI — *план*.

## Быстрый старт

Нужны Docker с Compose, `make`, [`just`](https://just.systems), [`uv`](https://docs.astral.sh/uv/) и девять
файлов CSV [датасета Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) в каталоге вне репозитория.

```bash
git clone --recurse-submodules https://github.com/dataengy/olist-lakehouse-dagster-clickhouse.git
cd olist-lakehouse-dagster-clickhouse
make init     # создаёт .env, получает ядро и зависимости
# заполните OLIST_DATA_DIR и CLICKHOUSE_PASSWORD в .env
make doctor   # говорит, чего не хватает
make run      # ClickHouse, страница со ссылками, интерфейс Dagster
```

`make materialize` прогоняет весь конвейер без интерфейса, `make stop` останавливает ClickHouse и сохраняет данные.
Подробности, проверки и удаление: [runbook развёртывания](docs/runbooks/deploy.ru.md).

## Стек

| Возможность | Цель | Сейчас |
|---|---|---|
| Оркестрация | Dagster | Dagster 1.13, запускается через `dg dev` |
| Брокер | Redpanda (Kafka API) | — |
| Сырые таблицы | Iceberg, пишет Spark | таблицы ClickHouse, загруженные из CSV |
| Трансформации | dbt-пакет общего ядра | то же, через dbt-clickhouse |
| Витрины | ClickHouse | ClickHouse 25.8 |
| Семантический слой | оценка семантической модели; инструмент не выбран | — |
| BI | открыто: первый абзац об этом молчит | — |
| Куда развёртывается | одна машина с Docker Compose: значение по умолчанию, пока владелец не утвердил спецификацию 001 | то же |

## Документы

| Файл | Что это |
|---|---|
| [docs/architecture.ru.md](docs/architecture.ru.md) | Что работает сейчас и цель: путь данных, контейнеры C4, схема развёртывания |
| [docs/runbooks/deploy.ru.md](docs/runbooks/deploy.ru.md) | Запуск, проверка, остановка и удаление; частые проблемы |
| [specs/001-dagster-clickhouse-deployment/spec.ru.md](specs/001-dagster-clickhouse-deployment/spec.ru.md) | Черновик спецификации этого сетапа |
| [specs/002-ingest-batch-cdc/spec.ru.md](specs/002-ingest-batch-cdc/spec.ru.md) | Черновик спецификации ingest: Postgres как источник, пакетная загрузка и захват изменений |

## Код

| Путь | Что это |
|---|---|
| `core/` | Общее ядро как git-сабмодуль: контракт, сверка CSV, dbt-пакет |
| `olist_dagster/definitions.py` | По ассету Dagster на сырую таблицу и модели dbt как ассеты |
| `config/config.yaml` | Соответствие логических типов контракта типам ClickHouse |
| `dbt/` | dbt-проект сетапа: профиль ClickHouse, ключи сортировки, ядро как пакет |
| `docker-compose.yml` | ClickHouse, открыт только на `127.0.0.1` |
| `tests/` | Определения таблиц по контракту; связи сырых ассетов с моделями |

## Как идёт работа

Spec-Driven Development по правилам родительского проекта: `specs/README.md`,
`specs/constitution.md` и `.ai/AGENTS.md` в [olist-lakehouse](https://github.com/dataengy/olist-lakehouse). Владелец утверждает
спецификацию до того, как пишется код или инфраструктура. Первый код этого репозитория появился
раньше спецификации; новая работа начинается с неё. Документы пишутся на английском с русским
двойником `<name>.ru.md`.

## Репозитории и связи

```mermaid
flowchart LR
    parent["olist-lakehouse"] -->|"submodule setups/dagster-clickhouse"| dc["olist-lakehouse-dagster-clickhouse"]
    dc -->|"submodule core"| core["olist-lakehouse-core"]
    parent -->|"submodule core"| core
```

| Репозиторий | Владелец | Тип связи | Как подключён | Локальный соседний клон |
|---|---|---|---|---|
| [olist-lakehouse](https://github.com/dataengy/olist-lakehouse) | dataengy | родитель этого сабмодуля | `setups/dagster-clickhouse` в родителе | `../olist-lakehouse` |
| [olist-lakehouse-core](https://github.com/dataengy/olist-lakehouse-core) | dataengy | сабмодуль | `core/` | `../olist-lakehouse-core` |

Этому сетапу нужно только ядро, родитель не нужен. Почему: ADR-0009 в `docs/adr/` родителя.

[EN](README.md) | **RU**
