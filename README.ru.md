[EN](README.md) | **RU**

# Olist Lakehouse: dagster-clickhouse

Самостоятельное развёртывание Dagster с Redpanda (Kafka API), Spark/Iceberg, ClickHouse и оценкой семантической модели.

Это самостоятельный репозиторий сетапа: он должен запускаться, будучи склонированным отдельно,
со своей точкой входа `make run` и сгенерированным `scripts/run/index.html`. Он же подключён к
родительскому проекту [olist-lakehouse](https://github.com/dataengy/olist-lakehouse) как git-сабмодуль `setups/dagster-clickhouse`.

**Статус:** фундамент. В репозитории лежат черновик спецификации, страница архитектуры и
заготовка runbook развёртывания; развёртывать пока нечего. Всё, что помечено *план*, описывает цель.

## Стек

По первому абзацу выше; «открыто» там, где он молчит и решать должна спецификация.

| Возможность | Технология |
|---|---|
| Оркестрация | Dagster |
| Брокер | Redpanda (Kafka API) |
| Обработка и таблицы | Spark с Iceberg |
| Витрины | ClickHouse |
| Семантический слой | оценка семантической модели; инструмент не выбран |
| Трансформации | открыто: README об этом молчит |
| BI | открыто: README об этом молчит |
| Куда развёртывается | открыто: в README сказано только «самостоятельное» |

## Документы

| Файл | Что это |
|---|---|
| [docs/architecture.ru.md](docs/architecture.ru.md) | Путь данных, контейнеры C4 и схема развёртывания |
| [docs/runbooks/deploy.ru.md](docs/runbooks/deploy.ru.md) | Процедура развёртывания: заготовка, не проверено |
| [specs/001-dagster-clickhouse-deployment/spec.ru.md](specs/001-dagster-clickhouse-deployment/spec.ru.md) | Черновик спецификации этого сетапа |

## Как идёт работа

Spec-Driven Development по правилам родительского проекта: `specs/README.md`,
`specs/constitution.md` и `.ai/AGENTS.md` в [olist-lakehouse](https://github.com/dataengy/olist-lakehouse). Владелец утверждает
спецификацию до того, как пишется код или инфраструктура. Документы пишутся на английском
с русским двойником `<name>.ru.md`.

## Связь с родителем

| Репозиторий | Владелец | Тип связи | Как подключён | Локальный соседний клон |
|---|---|---|---|---|
| [olist-lakehouse](https://github.com/dataengy/olist-lakehouse) | dataengy | родитель этого сабмодуля | `setups/dagster-clickhouse` в родителе | `../olist-lakehouse` |

Как этот сетап получает независимое от стека ядро проекта — открытый вопрос: вопрос 1 в
`docs/OPEN-QUESTIONS.md` родителя.

[EN](README.md) | **RU**
