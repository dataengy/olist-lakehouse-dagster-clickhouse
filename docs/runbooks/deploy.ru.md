[EN](deploy.md) | **RU**

# Runbook: развёртывание dagster-clickhouse

Развёртывание локальное: ClickHouse в Docker Compose и Dagster процессом на той же машине.
Картина: [архитектура](../architecture.ru.md). Требования: [спецификация 001](../../specs/001-dagster-clickhouse-deployment/spec.ru.md).

## Что проверено

| Шаг | Чем подтверждено |
|---|---|
| Зависимости, `dbt deps`, `dbt parse`, тесты | Запущено 2026-12-25 для этой страницы в чистой копии: проходят 2 теста |
| `make materialize` на полном датасете | Автор кода сообщил 2026-12-25: проходят 38 из 38 узлов dbt. Для этой страницы *не повторялось* |
| Удаление вместе с томом данных | *Не проверено* |

## Предусловия

- Docker с Compose, `git`, `make`, `just`, `uv`.
- Девять файлов CSV [датасета Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) в каталоге вне репозитория.
- Свободные порты для ClickHouse (`CLICKHOUSE_HTTP_PORT`) и Dagster (`DAGSTER_PORT`).

## Конфигурация

`make init` создаёт `.env` из `.env.template`, получает сабмодуль `core/` и ставит зависимости.
Каждый ключ обязателен; значений по умолчанию в коде нет. Два ключа в шаблоне пустые:

| Ключ | Что записать |
|---|---|
| `OLIST_DATA_DIR` | Каталог с файлами CSV; путь с пробелом пишется в двойных кавычках |
| `CLICKHOUSE_PASSWORD` | Любой непустой локальный пароль |

`.env` git не отслеживает. `make doctor` проверяет инструменты, сабмодуль, эти два ключа и заголовок
каждого файла CSV по контракту ядра.

## Запуск

```bash
make run
```

Команда поднимает ClickHouse, создаёт и открывает `scripts/run/index.html` со ссылками и держит интерфейс
Dagster на переднем плане. В интерфейсе выберите *Materialize all*. То же без интерфейса:

```bash
make materialize
```

Запуск полностью заменяет каждую сырую таблицу, поэтому его можно повторять.

## Проверка

В интерфейсе каждый сырой ассет показывает в метаданных число загруженных строк. Числа из полного запуска выше:

| Таблица | Строк |
|---|---|
| `orders` | 99 441 |
| `order_items` | 112 650 |
| `order_payments` | 103 886 |
| `order_reviews` | 99 224 |
| `customers` | 99 441 |
| `products` | 32 951 |
| `sellers` | 3 095 |
| `geolocation` | 1 000 163 |
| `product_category_name_translation` | 71 |

`make materialize` не сохраняет историю, которую мог бы показать интерфейс: `DAGSTER_HOME` не задан. После неё
считайте строки в ClickHouse (для этой страницы *не запускалось*; `olist_raw` — значение `OLIST_RAW_SCHEMA`):

```bash
docker compose exec clickhouse sh -c 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
  --param_db olist_raw --query "select name, total_rows from system.tables where database = {db:String} order by name"'
```

Ассеты dbt запускают тесты ядра на ключ каждой модели.

## Остановка и удаление

`Ctrl+C` останавливает Dagster. `make stop` останавливает ClickHouse и сохраняет данные в томе `clickhouse-data`.
Удалить и данные (*не проверено*; цели `make` для этого пока нет):

```bash
docker compose down --volumes
```

Файлы CSV лежат вне репозитория, их это не затрагивает.

## Статьи расходов

Никаких сверх самой машины: в облаке ничего не работает.

## Диагностика проблем

| Симптом | Причина и что делать |
|---|---|
| `make doctor` печатает `[MISS]` для ключа | Ключ пуст в `.env`; заполните его |
| `make doctor` печатает `[MISS]` для сабмодуля | Клон сделан без `--recurse-submodules`; запустите `make init` |
| `header … does not match contract …` | Файл CSV отличается от контракта: другая версия датасета или файл пересохранён табличным редактором. Возьмите опубликованный файл |
| Compose останавливается на отсутствующей переменной | Ключ из `docker-compose.yml` пуст в `.env`; сообщение его называет |
| Порт занят | Его держит другой сервис; измените `CLICKHOUSE_HTTP_PORT` или `DAGSTER_PORT` в `.env` |

[EN](deploy.md) | **RU**
